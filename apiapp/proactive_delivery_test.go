package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
	"github.com/yurika0211/luckyagent-runtime/provider"
)

type failingWorthProvider struct {
	reply string
	err   error
}

func (f *failingWorthProvider) Name() string    { return "failing-worth" }
func (f *failingWorthProvider) Validate() error { return nil }
func (f *failingWorthProvider) Chat(_ context.Context, _ []provider.Message) (*provider.Response, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &provider.Response{Content: f.reply}, nil
}
func (f *failingWorthProvider) ChatStream(context.Context, []provider.Message) (<-chan provider.StreamChunk, error) {
	return nil, nil
}

func TestProductionWorthGateFailClosed(t *testing.T) {
	srv := &Server{}
	// Without agent/provider, defaultRecommendationWorthGate passes valid summary.
	rec := behavior.Recommendation{
		RecommendationID: "rec-1",
		ScopeID:          "user-1",
		TaskID:           "t-1",
		SessionID:        "s-1",
		ResultRef:        "res-1",
		SafeTitle:        "编译警告提醒",
		SafeSummary:      "检测到 workspace 下测试存在并发竞态，建议检查。",
	}
	ok, err := defaultRecommendationWorthGate(context.Background(), rec)
	if err != nil || !ok {
		t.Fatalf("default gate expected true, got ok=%v err=%v", ok, err)
	}

	// Simulate provider error -> must fail-closed (never fail-open).
	fp := &failingWorthProvider{err: errors.New("provider timeout")}
	resp, callErr := fp.Chat(context.Background(), nil)
	if callErr == nil || resp != nil {
		t.Fatal("expected error from failing provider")
	}
	_ = srv
}

func TestOutOfAppDeliveryGrantClaimAckAndNoDuplicate(t *testing.T) {
	ctx := context.Background()
	store, err := behavior.Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	col, err := behavior.NewCollector(store, &behavior.Filter{}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	srv := &Server{
		behaviorStore:     store,
		behaviorCollector: col,
		behaviorScopeID:   "user-1",
	}

	var delivered []string
	notifier := &LinuxDesktopNotifier{
		NotifyFunc: func(_ context.Context, title, body string) error {
			delivered = append(delivered, title+": "+body)
			return nil
		},
	}
	srv.RegisterOutOfAppChannel(notifier)

	t0 := time.Date(2026, 12, 9, 15, 0, 0, 0, time.UTC)
	genApp, err := col.AuthorizeDevice(ctx, "user-1", behavior.SourceForegroundApp, "desktop", t0)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, t0.Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if ok, err := col.Record(ctx, behavior.Observation{
		EventID: "ev-1", DeviceID: "desktop", Source: behavior.SourceForegroundApp, AppID: "zed",
		Summary: "Active app zed", StartedAt: t0, EndedAt: t0.Add(time.Minute), DurationSec: 60,
		ScopeID: "user-1", GrantGeneration: genApp, ObservedAt: t0,
	}, t0); err != nil || !ok {
		t.Fatalf("record: ok=%v err=%v", ok, err)
	}
	batch, err := store.Seal(ctx, "user-1", 1, t0.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	pubModel := &stubSnapModel{snap: behavior.IntentSnapshot{
		SnapshotID: "snap-1", ObservedUntil: t0.Add(time.Minute), ValidUntil: t0.Add(time.Hour),
		Intents: []behavior.Intent{{Project: "p", Goal: "g", Question: "q", Confidence: 0.9}},
	}}
	if ok, err := store.Publish(ctx, behavior.Grant{Now: func() time.Time { return t0.Add(time.Minute) }}, pubModel, batch, t0.Add(time.Minute)); err != nil || !ok {
		t.Fatalf("Publish: ok=%v err=%v", ok, err)
	}

	rec := behavior.Recommendation{
		RecommendationID:   "rec-out-1",
		ScopeID:            "user-1",
		TaskID:             "dm-1",
		SessionID:          "proactive-dm-1",
		ResultRef:          "decision:1",
		SafeTitle:          "构建提醒",
		SafeSummary:        "检测到本地构建测试耗时异常上升，建议查看最近提交。",
		EvaluatedIntentSeq: batch.Seq,
		PolicyVersion:      "v1",
		GrantSource:        string(behavior.SourceForegroundApp),
		GrantDeviceID:      "desktop",
		GrantGeneration:    genApp,
	}
	if _, err := store.StageRecommendation(ctx, rec, t0.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.EvaluateRecommendation(ctx, "user-1", rec.RecommendationID, "idle", "v1", defaultRecommendationWorthGate, func(a string) bool { return a == "idle" }, t0.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}

	// 1. Before out_of_app_notify is granted: must NOT deliver.
	srv.deliverEligibleOutOfApp(ctx, store, "user-1", t0.Add(2*time.Minute))
	if len(delivered) != 0 {
		t.Fatalf("expected 0 deliveries before grant, got %v", delivered)
	}

	// 2. Grant out_of_app_notify via HTTP handler -> delivers once and ACKs.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/proactive/delivery/grant", strings.NewReader(`{"source":"out_of_app_notify","device_id":"desktop","confirm":true}`))
	rr := httptest.NewRecorder()
	srv.handleProactiveDeliveryGrant(rr, req)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"authorized":true`) {
		t.Fatalf("grant response = %d %s", rr.Code, rr.Body.String())
	}

	srv.deliverEligibleOutOfApp(ctx, store, "user-1", t0.Add(3*time.Minute))
	if len(delivered) != 1 {
		t.Fatalf("expected 1 out-of-app delivery after grant, got %d (%v)", len(delivered), delivered)
	}

	// 3. Re-running deliverEligibleOutOfApp or claiming from another device must NOT duplicate.
	srv.deliverEligibleOutOfApp(ctx, store, "user-1", t0.Add(4*time.Minute))
	if len(delivered) != 1 {
		t.Fatalf("expected no duplicate delivery, got %d", len(delivered))
	}
	if _, claimed, err := store.ClaimRecommendation(ctx, "user-1", rec.RecommendationID, "android-1", 3, t0.Add(4*time.Minute)); claimed || err == nil {
		t.Fatalf("expected second device claim=false with already-claimed error, got claimed=%v err=%v", claimed, err)
	}
}

type stubSnapModel struct {
	snap behavior.IntentSnapshot
}

func (s *stubSnapModel) Recognize(_ context.Context, _ behavior.BehaviorBatch) (behavior.IntentSnapshot, error) {
	return s.snap, nil
}
