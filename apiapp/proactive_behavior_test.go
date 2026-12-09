package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	appboot "github.com/yurika0211/luckyagent-app/bootstrap"
	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
)

type testBehaviorModel struct{ now time.Time }

func (m testBehaviorModel) Recognize(_ context.Context, batch behavior.BehaviorBatch) (behavior.IntentSnapshot, error) {
	return behavior.IntentSnapshot{
		SnapshotID:         "snap-http-1",
		SourceBatchID:      batch.BatchID,
		ScopeID:            batch.ScopeID,
		ValidUntil:         m.now.Add(time.Hour),
		AuthorizationScope: "own_focus",
		GrantGeneration:    1,
		Source:             "own_focus",
		DeviceID:           "desk-1",
		Intents:            []behavior.Intent{{Project: "luckyagent", Goal: "check", Question: "verify?", AcceptanceCriteria: []string{"ok"}}},
	}, nil
}

func TestProactiveBehaviorIngressAndRecommendationEndpoints(t *testing.T) {
	mgr, err := config.NewManagerWithDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a, err := appboot.New(mgr)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.SetSandboxMode("dev"); err != nil {
		t.Fatal(err)
	}

	cfg := DefaultServerConfig()
	cfg.APIKeys = []string{"test-behavior-token"}
	s := New(a, cfg)
	defer s.Stop()

	if s.behaviorStore == nil || s.behaviorIngress == nil {
		t.Fatal("expected behavior store and ingress initialized")
	}
	mux := http.NewServeMux()
	s.registerProactiveBehaviorRoutes(mux)

	// 1. Authorize device via /behavior/grant.
	grantReq := httptest.NewRequest(http.MethodPost, "/behavior/grant", bytes.NewBufferString(`{"source":"own_focus","device_id":"desk-1","confirm":true}`))
	grantReq.Header.Set("Authorization", "Bearer test-behavior-token")
	grantRec := httptest.NewRecorder()
	mux.ServeHTTP(grantRec, grantReq)
	if grantRec.Code != http.StatusOK {
		t.Fatalf("grant status = %d body=%s", grantRec.Code, grantRec.Body.String())
	}
	var grantResp struct {
		Generation uint64 `json:"generation"`
		Authorized bool   `json:"authorized"`
	}
	if err := json.Unmarshal(grantRec.Body.Bytes(), &grantResp); err != nil {
		t.Fatal(err)
	}
	if !grantResp.Authorized || grantResp.Generation != 1 {
		t.Fatalf("unexpected grant response: %+v", grantResp)
	}

	// 2. Post behavior event via /behavior/events.
	evtReq := httptest.NewRequest(http.MethodPost, "/behavior/events", bytes.NewBufferString(`{"event_id":"ev-1","source":"own_focus","device_id":"desk-1","summary":"LuckyAgent window focused","observed_at":"2026-12-09T10:00:00Z"}`))
	evtReq.Header.Set("Authorization", "Bearer test-behavior-token")
	evtRec := httptest.NewRecorder()
	mux.ServeHTTP(evtRec, evtReq)
	if evtRec.Code != http.StatusOK {
		t.Fatalf("events status = %d body=%s", evtRec.Code, evtRec.Body.String())
	}

	// 3. Stage + evaluate an eligible recommendation and exercise claim -> ack -> viewed.
	now := time.Now().UTC()
	ctx := context.Background()
	sess := a.Sessions().New()
	if err := sess.Save(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.behaviorStore.StageRecommendation(ctx, behavior.Recommendation{
		RecommendationID: "rec-http-1",
		ScopeID:          defaultBehaviorScopeID,
		TaskID:           "task-1",
		SessionID:        sess.ID,
		ResultRef:        "res-1",
		SafeTitle:        "PR ready",
		SafeSummary:      "All checks passed",
	}, now); err != nil {
		t.Fatal(err)
	}
	// Promote directly via SQL for endpoint test (EvaluateRecommendation requires head snapshot).
	// Seed head snapshot so EvaluateRecommendation promotes cleanly.
	if _, err := s.behaviorStore.InsertEvent(ctx, behavior.BehaviorEvent{
		EventID: "ev-seed", DeviceID: "desk-1", Source: "own_focus", ScopeID: defaultBehaviorScopeID,
		GrantGeneration: 1, Summary: "focused", ObservedAt: now, ReceivedAt: now, ExpiresAt: now.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	batch, err := s.behaviorStore.Seal(ctx, defaultBehaviorScopeID, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.behaviorStore.SetUpload(ctx, defaultBehaviorScopeID, true, now.Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	published, err := s.behaviorStore.Publish(ctx, behavior.Grant{
		Generation:    1,
		UploadEnabled: true,
		Current:       func(string) (uint64, bool, error) { return 1, true, nil },
	}, testBehaviorModel{now: now}, batch, now)
	if err != nil || !published {
		t.Fatalf("Publish: published=%v err=%v", published, err)
	}
	if _, err := s.behaviorStore.EvaluateRecommendation(ctx, defaultBehaviorScopeID, "rec-http-1", "idle", "v1", nil, nil, now); err != nil {
		t.Fatal(err)
	}

	// GET recommendations.
	listReq := httptest.NewRequest(http.MethodGet, "/api/v1/proactive/recommendations?device_id=desk-1", nil)
	listRec := httptest.NewRecorder()
	mux.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatalf("list status = %d body=%s", listRec.Code, listRec.Body.String())
	}

	// POST claim.
	claimReq := httptest.NewRequest(http.MethodPost, "/api/v1/proactive/recommendations/claim", bytes.NewBufferString(`{"recommendation_id":"rec-http-1","device_id":"desk-1"}`))
	claimRec := httptest.NewRecorder()
	mux.ServeHTTP(claimRec, claimReq)
	if claimRec.Code != http.StatusOK {
		t.Fatalf("claim status = %d body=%s", claimRec.Code, claimRec.Body.String())
	}
	var claimResp struct {
		Claimed bool                   `json:"claimed"`
		Claim   behavior.DeliveryClaim `json:"claim"`
	}
	if err := json.Unmarshal(claimRec.Body.Bytes(), &claimResp); err != nil || !claimResp.Claimed || claimResp.Claim.ClaimToken == "" {
		t.Fatalf("unexpected claim response: %s err=%v", claimRec.Body.String(), err)
	}

	// POST ack.
	ackBody, _ := json.Marshal(map[string]string{
		"recommendation_id": "rec-http-1",
		"device_id":         "desk-1",
		"claim_token":       claimResp.Claim.ClaimToken,
	})
	ackReq := httptest.NewRequest(http.MethodPost, "/api/v1/proactive/recommendations/ack", bytes.NewReader(ackBody))
	ackRec := httptest.NewRecorder()
	mux.ServeHTTP(ackRec, ackReq)
	if ackRec.Code != http.StatusOK {
		t.Fatalf("ack status = %d body=%s", ackRec.Code, ackRec.Body.String())
	}

	// POST /api/v1/sessions/{id}/viewed.
	viewReq := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/"+sess.ID+"/viewed", nil)
	viewRec := httptest.NewRecorder()
	s.handleSessionByID(viewRec, viewReq)
	if viewRec.Code != http.StatusOK {
		t.Fatalf("viewed status = %d body=%s", viewRec.Code, viewRec.Body.String())
	}
}
