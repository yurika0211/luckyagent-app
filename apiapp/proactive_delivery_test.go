package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-orchestrator/autonomy"
	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior/winhost"
	"github.com/yurika0211/luckyagent-runtime/provider"
	"github.com/yurika0211/luckyagent-runtime/session"
	"github.com/yurika0211/luckyagent-runtime/tool"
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

	if ok, err := srv.productionRecommendationWorthGate()(context.Background(), rec); ok || err == nil {
		t.Errorf("unconfigured server: got ok=%v err=%v", ok, err)
	}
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

func TestWorthGateFailClosedAllErrorCases(t *testing.T) {
	ctx := context.Background()
	t0 := time.Now().UTC()
	store := newProactiveSnapshot(t, t0)
	rec := behavior.Recommendation{
		RecommendationID: "rec-fg-1", ScopeID: "default", TaskID: "t1", SessionID: "s1", ResultRef: "r1",
		SafeTitle: "Build diagnosis", SafeSummary: "The local build failed due to a missing test module.",
		GrantSource: "own_focus", GrantDeviceID: "desk-1", GrantGeneration: 1,
	}
	if _, err := store.StageRecommendation(ctx, rec, t0); err != nil {
		t.Fatal(err)
	}
	q := autonomy.NewTaskQueue(16)

	mgr, err := config.NewManagerWithDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fp := &failingWorthProvider{}
	a, err := agent.NewWithInputs(agent.Options{}, &agent.Inputs{Config: mgr, Provider: fp, Sessions: &session.Manager{}, Tools: tool.NewRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	srv := &Server{agent: a}
	for _, tc := range []struct {
		name, reply string
		err         error
		want        string
	}{
		{"yes", " YES ", nil, behavior.RecStateEligible},
		{"provider_error", "", errors.New("timeout"), behavior.RecStateHeld},
		{"empty", "", nil, behavior.RecStateHeld},
		{"malformed", "YESTERDAY", nil, behavior.RecStateHeld},
		{"no", "NO", nil, behavior.RecStateHeld},
		{"recovered", "yes", nil, behavior.RecStateEligible},
	} {
		fp.reply, fp.err = tc.reply, tc.err
		// Simulate an earlier permissive policy. An error during revalidation
		// must actually demote it rather than merely returning a negative verdict.
		old, err := store.EvaluateRecommendation(ctx, "default", rec.RecommendationID, "idle", "v1", defaultRecommendationWorthGate, func(string) bool { return true }, t0)
		if err != nil || old.State != behavior.RecStateEligible {
			t.Fatalf("setup: %v %v", old.State, err)
		}
		opts := proactiveReconcileOptions{ActivityState: "idle", WorthFn: srv.productionRecommendationWorthGate()}
		if !reconcileProactiveTasksAndRecommendations(ctx, store, q, "default", t0.Add(time.Minute), opts) {
			t.Fatal("reconciliation failed")
		}
		list, lerr := store.ListRecommendations(ctx, "default", tc.want)
		if lerr != nil || len(list) != 1 {
			t.Errorf("%s: expected one %s, got %d err=%v", tc.name, tc.want, len(list), lerr)
		}
	}
	if !reconcileProactiveTasksAndRecommendations(ctx, store, q, "default", t0.Add(time.Minute), proactiveReconcileOptions{ActivityState: "unknown", WorthFn: srv.productionRecommendationWorthGate()}) {
		t.Fatal("unknown activity reconciliation failed")
	}
	if row, e := store.GetRecommendation(ctx, rec.RecommendationID); e != nil || row.State != behavior.RecStateHeld {
		t.Fatal("unknown activity was not held", e)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if reconcileProactiveTasksAndRecommendations(canceled, store, q, "default", t0, proactiveReconcileOptions{}) {
		t.Fatal("unavailable gate store must block delivery")
	}
}

func TestOutOfAppFailedDeliveryNotConsumedAndNoExecutionEvidenceBlocked(t *testing.T) {
	ctx := context.Background()
	store, err := behavior.Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	col, _ := behavior.NewCollector(store, &behavior.Filter{}, nil, time.Hour)
	t0 := time.Date(2026, 12, 9, 16, 10, 0, 0, time.UTC)
	gen, _ := col.AuthorizeDevice(ctx, "u2", behavior.SourceForegroundApp, "desktop", t0)
	_, _ = col.AuthorizeDevice(ctx, "u2", behavior.SourceKind(grantOutOfAppNotify), "desktop", t0)
	_ = store.SetUpload(ctx, "u2", true, t0.Format(time.RFC3339Nano))
	_, _ = col.Record(ctx, behavior.Observation{
		EventID: "e2", DeviceID: "desktop", Source: behavior.SourceForegroundApp, AppID: "zed",
		Summary: "Active app zed", ScopeID: "u2", GrantGeneration: gen, ObservedAt: t0,
	}, t0)
	batch, _ := store.Seal(ctx, "u2", 1, t0)
	_, _ = store.Publish(ctx, behavior.Grant{Now: func() time.Time { return t0 }}, &stubSnapModel{snap: behavior.IntentSnapshot{
		SnapshotID: "s2", ObservedUntil: t0, ValidUntil: t0.Add(time.Hour),
		Intents: []behavior.Intent{{Project: "p", Goal: "g", Question: "q", Confidence: 0.9}},
	}}, batch, t0)

	// 1. Failed out-of-app delivery must NOT mark recommendation consumed.
	rec := behavior.Recommendation{
		RecommendationID: "rec-fail-1", ScopeID: "u2", TaskID: "t-fail", SessionID: "s-fail", ResultRef: "r-fail",
		SafeTitle: "提醒", SafeSummary: "这是一条包含足够信息量的有效主动提醒。",
		EvaluatedIntentSeq: batch.Seq, PolicyVersion: "v1",
		GrantSource: string(behavior.SourceForegroundApp), GrantDeviceID: "desktop", GrantGeneration: gen,
	}
	_, _ = store.StageRecommendation(ctx, rec, t0)
	_, _ = store.EvaluateRecommendation(ctx, "u2", rec.RecommendationID, "idle", "v1", defaultRecommendationWorthGate, func(a string) bool { return a == "idle" }, t0)

	srv := &Server{behaviorStore: store, behaviorCollector: col, behaviorScopeID: "u2"}
	srv.RegisterOutOfAppChannel(&LinuxDesktopNotifier{
		NotifyFunc: func(_ context.Context, _, _ string) error {
			return errors.New("dbus session unavailable")
		},
	})
	srv.deliverEligibleOutOfApp(ctx, store, "u2", t0.Add(time.Minute))

	consumedRecs, err := store.ListRecommendations(ctx, "u2", behavior.RecStateConsumed)
	if err != nil {
		t.Fatal(err)
	}
	if len(consumedRecs) != 0 {
		t.Fatalf("failed delivery must NOT mark recommendation consumed, got %+v", consumedRecs)
	}
	if len(srv.outOfAppDeliveryLogs) != 1 || srv.outOfAppDeliveryLogs[0].Status != "failed" {
		t.Fatalf("expected failed delivery log entry, got %+v", srv.outOfAppDeliveryLogs)
	}

	claims, err := store.ListDeviceClaims(ctx, "u2", "desktop-os-notify")
	if err != nil || len(claims) != 1 || claims[0].State != behavior.ClaimStateUnknown {
		t.Errorf("unconfirmed notification should require reconciliation: %v %v", len(claims), err)
	}
	srv.deliverEligibleOutOfApp(ctx, store, "u2", t0.Add(time.Minute))
	if len(srv.outOfAppDeliveryLogs) != 1 {
		t.Fatal("unconfirmed delivery was retried")
	}
	if len(claims) != 1 {
		t.Fatal("missing claim")
	}
	if err := store.ReconcileUnknownDelivery(ctx, "u2", rec.RecommendationID, claims[0].DeviceID, claims[0].ClaimToken, behavior.ReconcileNeverSubmitted, t0.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	// No process can be started with an empty search path. No notification
	// reached a daemon, so the reservation must be available for reuse.
	t.Setenv("PATH", t.TempDir())
	t.Setenv("DISPLAY", ":test")
	offline := &Server{}
	offline.RegisterOutOfAppChannel(&LinuxDesktopNotifier{})
	offline.deliverEligibleOutOfApp(ctx, store, "u2", t0.Add(time.Minute))
	claims, err = store.ListDeviceClaims(ctx, "u2", "desktop-os-notify")
	if err != nil || len(claims) != 1 || claims[0].State != behavior.ClaimStateReleased {
		t.Errorf("failed launch retained its reservation: %v %v", len(claims), err)
	}
	// A callback can return success as its request is being cancelled.
	// Persist the ACK independently of the request lifetime.
	deliverCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var deliveries int
	retry := &Server{}
	retry.RegisterOutOfAppChannel(&LinuxDesktopNotifier{NotifyFunc: func(context.Context, string, string) error { deliveries++; cancel(); return nil }})
	retry.deliverEligibleOutOfApp(deliverCtx, store, "u2", t0.Add(time.Minute))
	retry.deliverEligibleOutOfApp(ctx, store, "u2", t0.Add(time.Minute))
	claims, err = store.ListDeviceClaims(ctx, "u2", "desktop-os-notify")
	if err != nil || len(claims) != 1 || claims[0].State != behavior.ClaimStateAcked || deliveries != 1 {
		t.Errorf("expected single confirmed notification, deliveries=%d err=%v", deliveries, err)
	}

	// 2. TaskDone with TokensUsed>0 but 0 completed tool operations must NOT stage a recommendation.
	q := autonomy.NewTaskQueue(4)
	task, _, err := q.SubmitProactiveWithOptions("prop-empty", "empty inv", "[MODE: investigate — READ-ONLY] check", int64(batch.Seq), autonomy.ProactiveTaskOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = store.BindProactiveTask(ctx, behavior.ProactiveTaskBinding{
		TaskID: task.ID, ScopeID: "u2", ProposalID: "prop-empty", SnapshotSeq: batch.Seq,
		GrantSource: string(behavior.SourceForegroundApp), GrantDeviceID: "desktop", GrantGeneration: gen,
		State: behavior.TaskBindingRunning,
	}, t0)
	_, _ = q.ClaimTask(task.ID, "w1")
	_ = q.AdmitProactiveCall(task.ID, 1, 100, t0)
	_ = q.FinishProactiveCall(task.ID, 1, 100, 90, time.Second)
	_ = q.Complete(task.ID, "guessed summary without tool calls")
	reconcileProactiveTasksAndRecommendations(ctx, store, q, "u2", t0.Add(2*time.Minute), proactiveReconcileOptions{
		ActivityState: "idle",
		WorthFn:       defaultRecommendationWorthGate,
	})
	for _, st := range []string{behavior.RecStateHeld, behavior.RecStateEligible, behavior.RecStateConsumed} {
		list, _ := store.ListRecommendations(ctx, "u2", st)
		for _, item := range list {
			if item.TaskID == task.ID {
				t.Fatalf("expected 0 recommendations for TaskDone with no tool/token evidence, got %+v", item)
			}
		}
	}

	// 3. TaskDone with only failed tool operations must NOT stage a recommendation.
	taskFailOp, _, err := q.SubmitProactiveWithOptions("prop-failop", "failop inv", "[MODE: investigate — READ-ONLY] check", int64(batch.Seq), autonomy.ProactiveTaskOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = store.BindProactiveTask(ctx, behavior.ProactiveTaskBinding{
		TaskID: taskFailOp.ID, ScopeID: "u2", ProposalID: "prop-failop", SnapshotSeq: batch.Seq,
		GrantSource: string(behavior.SourceForegroundApp), GrantDeviceID: "desktop", GrantGeneration: gen,
		State: behavior.TaskBindingRunning,
	}, t0)
	_, _ = q.ClaimTask(taskFailOp.ID, "w1")
	if qt, ok := q.Get(taskFailOp.ID); ok {
		qt.Operations = append(qt.Operations, autonomy.Operation{ID: "op-1", Name: "file_read", State: "completed", Failed: true})
	}
	_ = q.Complete(taskFailOp.ID, "summary despite failed op")
	reconcileProactiveTasksAndRecommendations(ctx, store, q, "u2", t0.Add(3*time.Minute), proactiveReconcileOptions{
		ActivityState: "idle",
		WorthFn:       defaultRecommendationWorthGate,
	})
	for _, st := range []string{behavior.RecStateHeld, behavior.RecStateEligible, behavior.RecStateConsumed} {
		list, _ := store.ListRecommendations(ctx, "u2", st)
		for _, item := range list {
			if item.TaskID == taskFailOp.ID {
				t.Fatalf("expected 0 recommendations when all operations failed, got %+v", item)
			}
		}
	}
}

func TestWindowsDesktopNotifierGrantClaimAckAndFailure(t *testing.T) {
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
		behaviorScopeID:   "win-user",
	}

	var calls int
	winNotifier := &WindowsDesktopNotifier{
		NotifyFunc: func(_ context.Context, title, body, appName string) (uint64, error) {
			calls++
			if title == "" || body == "" || appName != "LuckyAgent" {
				t.Fatalf("unexpected notification args: title=%q body=%q app=%q", title, body, appName)
			}
			return 88, nil
		},
	}
	srv.RegisterOutOfAppChannel(winNotifier)

	// Not authorized yet -> Authorized must return false.
	if winNotifier.Authorized(ctx, store, "win-user") {
		t.Fatal("expected WindowsDesktopNotifier to stay unauthorized by default")
	}

	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	gen, _ := col.AuthorizeDevice(ctx, "win-user", behavior.SourceForegroundApp, "desktop", t0)
	_, _ = col.AuthorizeDevice(ctx, "win-user", behavior.SourceKind(grantOutOfAppNotify), "desktop", t0)
	_ = store.SetUpload(ctx, "win-user", true, t0.Format(time.RFC3339Nano))
	_, _ = col.Record(ctx, behavior.Observation{
		EventID: "e-win-1", DeviceID: "desktop", Source: behavior.SourceForegroundApp, AppID: "zed",
		Summary: "Active app zed", ScopeID: "win-user", GrantGeneration: gen, ObservedAt: t0,
	}, t0)
	batch, _ := store.Seal(ctx, "win-user", 1, t0)
	_, _ = store.Publish(ctx, behavior.Grant{Now: func() time.Time { return t0 }}, &stubSnapModel{snap: behavior.IntentSnapshot{
		SnapshotID: "s-win-1", ObservedUntil: t0, ValidUntil: t0.Add(time.Hour),
		Intents: []behavior.Intent{{Project: "p", Goal: "g", Question: "q", Confidence: 0.9}},
	}}, batch, t0)

	rec := behavior.Recommendation{
		RecommendationID: "rec-win-1", ScopeID: "win-user", TaskID: "t-win-1", SessionID: "s-win-1", ResultRef: "r-win-1",
		SafeTitle: "Windows 主动提醒", SafeSummary: "检测到 Windows 宿主与 WSL Runtime 联动已完成验证。",
		EvaluatedIntentSeq: batch.Seq, PolicyVersion: "v1",
		GrantSource: string(behavior.SourceForegroundApp), GrantDeviceID: "desktop", GrantGeneration: gen,
	}
	_, _ = store.StageRecommendation(ctx, rec, t0)
	_, _ = store.EvaluateRecommendation(ctx, "win-user", rec.RecommendationID, "idle", "v1", defaultRecommendationWorthGate, func(a string) bool { return a == "idle" }, t0)

	srv.deliverEligibleOutOfApp(ctx, store, "win-user", t0.Add(time.Minute))
	if calls != 1 {
		t.Fatalf("expected 1 Windows notification call, got %d", calls)
	}
	consumed, err := store.ListRecommendations(ctx, "win-user", behavior.RecStateConsumed)
	if err != nil || len(consumed) != 1 || consumed[0].RecommendationID != rec.RecommendationID {
		t.Fatalf("expected rec consumed via Claim/ACK, got %+v err=%v", consumed, err)
	}
	if len(srv.outOfAppDeliveryLogs) != 1 || srv.outOfAppDeliveryLogs[0].Status != "accepted_by_daemon" || srv.outOfAppDeliveryLogs[0].NotificationID != 88 {
		t.Fatalf("unexpected delivery log: %+v", srv.outOfAppDeliveryLogs)
	}

	if winhost.IsWSL() {
		autoSrv := &Server{}
		channels := autoSrv.outOfAppChannelList()
		if len(channels) != 1 || channels[0].Name() != "windows_desktop_notify" {
			t.Fatalf("expected WindowsDesktopNotifier auto-selected on WSL, got %+v", channels)
		}
	}
}
