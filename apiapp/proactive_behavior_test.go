package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	appboot "github.com/yurika0211/luckyagent-app/bootstrap"
	"github.com/yurika0211/luckyagent-orchestrator/autonomy"
	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
)

type testBehaviorModel struct{ now time.Time }

func (m testBehaviorModel) Recognize(_ context.Context, batch behavior.BehaviorBatch) (behavior.IntentSnapshot, error) {
	return behavior.IntentSnapshot{
		SnapshotID:         "snap-http-" + batch.BatchID,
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

	// Refresh through the protected GET. Listing must not reserve another
	// delivery, change the acknowledgement or lose the recommendation.
	protected := s.protectedHTTPHandler(mux)
	for range 2 {
		req := httptest.NewRequest(http.MethodGet, recommendationListPath+"?device_id=desk-1", nil)
		req.Header.Set("X-API-Key", "test-behavior-token")
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, req)
		var list struct {
			Recommendations []behavior.Recommendation
			Claims          []behavior.DeliveryClaim
		}
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &list) != nil ||
			len(list.Recommendations) != 1 || list.Recommendations[0].RecommendationID != "rec-http-1" ||
			len(list.Claims) != 1 || list.Claims[0].State != behavior.ClaimStateAcked ||
			list.Claims[0].ClaimToken != claimResp.Claim.ClaimToken {
			t.Fatalf("refresh changed delivery state, status=%d", rec.Code)
		}
	}

	// POST /api/v1/sessions/{id}/viewed.
	viewReq := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/"+sess.ID+"/viewed", nil)
	viewRec := httptest.NewRecorder()
	s.handleSessionByID(viewRec, viewReq)
	if viewRec.Code != http.StatusOK {
		t.Fatalf("viewed status = %d body=%s", viewRec.Code, viewRec.Body.String())
	}
}

func newProactiveSnapshot(t *testing.T, now time.Time) *behavior.Store {
	t.Helper()
	store, err := behavior.Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatalf("behavior.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ctx := context.Background()
	if err := store.SetDeviceGrant(ctx, "default", "own_focus", "desk-1", 1, true, false, now.Format(time.RFC3339Nano)); err != nil {
		t.Fatalf("SetDeviceGrant: %v", err)
	}
	publishTestIntent(t, store, "ev-auto-1", now)
	return store
}

func publishTestIntent(t *testing.T, store *behavior.Store, eventID string, now time.Time) {
	t.Helper()
	ctx := context.Background()
	if _, err := store.InsertEvent(ctx, behavior.BehaviorEvent{
		EventID:         eventID,
		DeviceID:        "desk-1",
		Source:          "own_focus",
		ScopeID:         "default",
		GrantGeneration: 1,
		Summary:         "focused",
		ObservedAt:      now,
		ReceivedAt:      now,
		ExpiresAt:       now.Add(time.Hour),
	}); err != nil {
		t.Fatalf("InsertEvent: %v", err)
	}
	batch, err := store.Seal(ctx, "default", 1, now)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := store.SetUpload(ctx, "default", true, now.Format(time.RFC3339Nano)); err != nil {
		t.Fatalf("SetUpload: %v", err)
	}
	published, err := store.Publish(ctx, behavior.Grant{
		Generation:    1,
		UploadEnabled: true,
		Current:       func(string) (uint64, bool, error) { return 1, true, nil },
	}, testBehaviorModel{now: now}, batch, now)
	if err != nil || !published {
		t.Fatalf("Publish: published=%v err=%v", published, err)
	}
}

func TestReconcileProactiveTasksAndRecommendations(t *testing.T) {
	now := time.Now().UTC()
	store := newProactiveSnapshot(t, now)
	ctx := context.Background()
	prop, ok, err := store.OpportunityAt(ctx, "default", 1, behavior.Intent{
		Project:            "luckyagent",
		Goal:               "proactive completion",
		Question:           "Check proactive completion?",
		AcceptanceCriteria: []string{"done"},
	}, now)
	if err != nil || !ok {
		t.Fatalf("OpportunityAt: ok=%v err=%v", ok, err)
	}

	q := autonomy.NewTaskQueue(16)
	opts := proactiveReconcileOptions{
		ActivityState: "idle",
		TaskValidity:  time.Hour,
		MaxTokens:     1000,
		WorthFn:       defaultRecommendationWorthGate,
		MaxActiveTime: 5 * time.Minute,
	}
	// First pass: proposal is submitted with budget/validity and bound with grant lineage.
	reconcileProactiveTasksAndRecommendations(ctx, store, q, "default", now, opts)

	tasks := q.ListAll()
	if len(tasks) != 1 {
		t.Fatalf("expected 1 queued task, got %d", len(tasks))
	}
	task := tasks[0]
	if task.MaxTokens != 1000 || task.ValidUntil.IsZero() {
		t.Fatalf("expected budget/validity propagated, got max_tokens=%d valid_until=%v", task.MaxTokens, task.ValidUntil)
	}
	binding, err := store.GetProactiveTaskBinding(ctx, task.ID)
	if err != nil || binding.ProposalID != prop.ProposalID || binding.State != behavior.TaskBindingRunning ||
		binding.GrantSource != "own_focus" || binding.GrantDeviceID != "desk-1" || binding.GrantGeneration != 1 {
		t.Fatalf("unexpected initial binding lineage: %+v err=%v", binding, err)
	}

	// Simulate task completion with a clean, user-facing summary (no raw tool output markers).
	if err := q.Complete(task.ID, "已完成主动研究分析并生成了明确结论，建议开启桌面端横幅查看。"); err != nil {
		t.Fatalf("q.Complete: %v", err)
	}

	// Second pass: stages recommendation and evaluates gates -> eligible.
	reconcileProactiveTasksAndRecommendations(ctx, store, q, "default", now.Add(5*time.Second), opts)

	recs, err := store.ListRecommendations(ctx, "default", behavior.RecStateEligible)
	if err != nil {
		t.Fatalf("ListRecommendations: %v", err)
	}
	if len(recs) != 1 {
		t.Fatalf("expected 1 eligible recommendation, got %d", len(recs))
	}
	if recs[0].TaskID != task.ID || recs[0].SafeSummary != "已完成主动研究分析并生成了明确结论，建议开启桌面端横幅查看。" || recs[0].GrantSource != "own_focus" {
		t.Fatalf("unexpected staged recommendation: %+v", recs[0])
	}
}

func TestReconcileProactiveBusyGateWorthGateAndRevocationSuspend(t *testing.T) {
	now := time.Now().UTC()
	store, err := behavior.Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatalf("behavior.Open: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	if err := store.SetDeviceGrant(ctx, "default", "own_focus", "desk-1", 1, true, false, now.Format(time.RFC3339Nano)); err != nil {
		t.Fatalf("SetDeviceGrant: %v", err)
	}
	if _, err := store.InsertEvent(ctx, behavior.BehaviorEvent{
		EventID: "ev-gate-1", DeviceID: "desk-1", Source: "own_focus", ScopeID: "default",
		GrantGeneration: 1, Summary: "focused", ObservedAt: now, ReceivedAt: now, ExpiresAt: now.Add(time.Hour),
	}); err != nil {
		t.Fatalf("InsertEvent: %v", err)
	}
	batch, err := store.Seal(ctx, "default", 1, now)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := store.SetUpload(ctx, "default", true, now.Format(time.RFC3339Nano)); err != nil {
		t.Fatalf("SetUpload: %v", err)
	}
	if published, err := store.Publish(ctx, behavior.Grant{
		Generation: 1, UploadEnabled: true,
		Current: func(string) (uint64, bool, error) { return 1, true, nil },
	}, testBehaviorModel{now: now}, batch, now); err != nil || !published {
		t.Fatalf("Publish: published=%v err=%v", published, err)
	}

	// Worth gate rejects error summaries.
	if ok, _ := defaultRecommendationWorthGate(ctx, behavior.Recommendation{
		SafeTitle: "Check", SafeSummary: "error: connection refused",
	}); ok {
		t.Fatal("expected error summary to fail worth gate")
	}

	// Proposal 1 -> completed while user is busy -> held (Gate 3).
	if _, ok, err := store.OpportunityAt(ctx, "default", 1, behavior.Intent{
		Project: "luckyagent", Goal: "g1", Question: "Question one?", AcceptanceCriteria: []string{"ok"},
	}, now); err != nil || !ok {
		t.Fatalf("OpportunityAt 1: ok=%v err=%v", ok, err)
	}
	q := autonomy.NewTaskQueue(16)
	reconcileProactiveTasksAndRecommendations(ctx, store, q, "default", now, proactiveReconcileOptions{ActivityState: "busy"})
	tasks := q.ListAll()
	if len(tasks) != 1 {
		t.Fatalf("expected 1 task, got %d", len(tasks))
	}
	if err := q.Complete(tasks[0].ID, "这是一份有明确动作建议的研究摘要内容"); err != nil {
		t.Fatalf("q.Complete: %v", err)
	}
	reconcileProactiveTasksAndRecommendations(ctx, store, q, "default", now.Add(2*time.Second), proactiveReconcileOptions{ActivityState: "busy"})
	if eligible, _ := store.ListRecommendations(ctx, "default", behavior.RecStateEligible); len(eligible) != 0 {
		t.Fatalf("expected 0 eligible while busy, got %d", len(eligible))
	}

	// Proposal 2 -> ready task gets suspended when grant is revoked.
	if _, ok, err := store.OpportunityAt(ctx, "default", 1, behavior.Intent{
		Project: "luckyagent", Goal: "g2", Question: "Question two?", AcceptanceCriteria: []string{"ok"},
	}, now); err != nil || !ok {
		t.Fatalf("OpportunityAt 2: ok=%v err=%v", ok, err)
	}
	reconcileProactiveTasksAndRecommendations(ctx, store, q, "default", now.Add(3*time.Second), proactiveReconcileOptions{ActivityState: "idle"})
	collector, err := behavior.NewCollector(store, &behavior.Filter{}, nil, time.Hour)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	if _, err := collector.RevokeDevice(ctx, "default", behavior.SourceOwnFocus, "desk-1", now.Add(4*time.Second)); err != nil {
		t.Fatalf("RevokeDevice: %v", err)
	}
	reconcileProactiveTasksAndRecommendations(ctx, store, q, "default", now.Add(5*time.Second), proactiveReconcileOptions{ActivityState: "idle"})
	suspended := q.ListByState(autonomy.TaskSuspended)
	if len(suspended) != 1 {
		t.Fatalf("expected 1 suspended task after grant revocation, got %d", len(suspended))
	}
}

func TestReconcileTerminalProposals(t *testing.T) {
	for _, state := range []autonomy.TaskState{autonomy.TaskBlocked, autonomy.TaskExpired, autonomy.TaskDone, autonomy.TaskSuspended} {
		t.Run(string(state), func(t *testing.T) {
			now := time.Now().UTC()
			ctx := context.Background()
			store := newProactiveSnapshot(t, now)
			prop, ok, err := store.OpportunityAt(ctx, "default", 1, behavior.Intent{
				Project: "test", Goal: "investigate", Question: "Check module?", AcceptanceCriteria: []string{"status"}, Action: behavior.ActionInvestigate,
			}, now)
			if err != nil || !ok {
				t.Fatal(ok, err)
			}
			opts := proactiveReconcileOptions{ActivityState: "idle", TaskValidity: time.Minute, MaxTokens: 8000, retired: make(map[string]string)}
			q := autonomy.NewTaskQueue(16)
			sync := func() { reconcileProactiveTasksAndRecommendations(ctx, store, q, "default", now, opts) }
			sync()
			tasks := q.ListAll()
			if len(tasks) != 1 {
				t.Fatalf("tasks=%d", len(tasks))
			}
			task := tasks[0]
			if task.MaxTokens != 4000 || task.MaxActiveTimeNanos != int64(time.Minute) {
				t.Errorf("investigate budget: tokens=%d time=%d", task.MaxTokens, task.MaxActiveTimeNanos)
			}
			switch state {
			case autonomy.TaskBlocked:
				err = q.Block(task.ID, "cannot complete")
			case autonomy.TaskExpired:
				claimed := q.Pull("test")
				if claimed == nil {
					t.Fatal("claim failed")
				}
				if e := q.AdmitProactiveCall(task.ID, claimed.ExecutionGeneration, 10, task.ValidUntil); !errors.Is(e, autonomy.ErrTaskExpired) {
					t.Fatalf("expire: %v", e)
				}
			case autonomy.TaskDone:
				err = q.Complete(task.ID, "No tool evidence; do not recommend.")
			case autonomy.TaskSuspended:
				err = q.SuspendProactive(task.ID, "checkpoint", 1)
			}
			if err != nil {
				t.Fatal(err)
			}
			sync()
			sync() // Repeat with the same retirement cache.
			open, err := store.ListProposals(ctx, "default", true)
			if err != nil {
				t.Fatal(err)
			}
			if state == autonomy.TaskSuspended {
				if len(open) != 1 || open[0].ProposalID != prop.ProposalID {
					t.Fatal("suspension lost its proposal")
				}
				return
			}
			if len(open) != 0 {
				t.Errorf("%s left %d open proposal(s)", state, len(open))
			}
			old, err := store.ListProposals(ctx, "default", false)
			if err != nil || len(old) != 1 || old[0].ProposalID != prop.ProposalID {
				t.Fatalf("proposal history lost: %v", err)
			}
			q = autonomy.NewTaskQueue(16)
			sync()
			if len(q.ListAll()) != 0 {
				t.Fatalf("%s was enqueued again on queue recreation", state)
			}
		})
	}
}

func TestProactivePauseCheckerRequiresLiveBinding(t *testing.T) {
	now := time.Now().UTC()
	ctx := context.Background()
	store := newProactiveSnapshot(t, now)
	check := proactivePauseChecker(store, "default", nil)
	if _, pause := check("absent", 1); !pause {
		t.Fatal("missing binding was accepted")
	}
	b := behavior.ProactiveTaskBinding{TaskID: "task", ScopeID: "default", ProposalID: "prop", SnapshotSeq: 1, GrantSource: "own_focus", GrantDeviceID: "desk-1", GrantGeneration: 1, State: behavior.TaskBindingRunning}
	if err := store.BindProactiveTask(ctx, b, now); err != nil {
		t.Fatal(err)
	}
	if reason, pause := check(b.TaskID, 1); pause {
		t.Fatal(reason)
	}
	if _, pause := proactivePauseChecker(store, "other", nil)(b.TaskID, 1); !pause {
		t.Fatal("unrelated scope was accepted")
	}
	if err := store.RequestProactivePause(ctx, b.TaskID, now); err != nil {
		t.Fatal(err)
	}
	if _, pause := check(b.TaskID, 1); !pause {
		t.Fatal("pause ignored")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, pause := check(b.TaskID, 1); !pause {
		t.Fatal("unavailable database was accepted")
	}
}

func TestProactivePauseWorkerRetainsProposal(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	store := newProactiveSnapshot(t, now)
	prop, ok, err := store.OpportunityAt(ctx, "default", 1, behavior.Intent{
		Project: "luckyagent", Goal: "check", Question: "verify?", AcceptanceCriteria: []string{"ok"}, Action: behavior.ActionInvestigate,
	}, now)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	// Only the resumed worker may contact this local provider. The two replies
	// cover the investigation and the independent completion check.
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			http.NotFound(w, r)
			return
		}
		reply := "The fixture is ready."
		if calls.Add(1) == 2 {
			reply = `{"status":"complete","reason":"checked","evidence":["The fixture is ready."]}`
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": map[string]any{"role": "assistant", "content": reply}, "finish_reason": "stop"}}})
	}))
	t.Cleanup(upstream.Close)
	mgr, err := config.NewManagerWithDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range map[string]string{"provider": "openai", "api_base": upstream.URL, "api_key": "sk-test", "model": "gpt-test"} {
		if err := mgr.Set(key, value); err != nil {
			t.Fatal(err)
		}
	}
	a, err := appboot.New(mgr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	if err := a.SetSandboxMode("dev"); err != nil {
		t.Fatal(err)
	}
	q := a.Autonomy().Queue()
	policy := autonomy.DefaultRunPolicy()
	policy.RetryInitial, policy.RetryMax = time.Millisecond, time.Millisecond
	q.SetRunPolicy(policy)
	opts := proactiveReconcileOptions{ActivityState: "idle", TaskValidity: time.Minute, MaxTokens: 8000, retired: make(map[string]string)}
	reconcile := func() { reconcileProactiveTasksAndRecommendations(ctx, store, q, "default", now, opts) }
	reconcile()
	tasks := q.ListAll()
	if len(tasks) != 1 {
		t.Fatalf("expected one task, got %d", len(tasks))
	}
	task := tasks[0]
	check := proactivePauseChecker(store, "default", q)
	if reason, paused := check(task.ID, task.ExecutionGeneration); paused {
		t.Fatal(reason)
	}
	a.SetProactivePauseChecker(check)
	if err := store.RequestProactivePause(ctx, task.ID, now); err != nil {
		t.Fatal(err)
	}

	// Exercise the real durable loop and queue settlement without the periodic
	// reconciler. An outstanding pause must not turn into four failed attempts.
	runWorker := func() {
		t.Helper()
		pool := a.Autonomy().Pool()
		if err := pool.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := pool.Stop(); err != nil {
				t.Error(err)
			}
		}()
		timeout := time.After(10 * time.Second)
		for i := 0; i <= policy.MaxRetries; i++ {
			select {
			case result := <-pool.Results():
				current, _ := q.Get(task.ID)
				t.Logf("checkpoint %d: state=%s retries=%d", i+1, current.State, current.Retries)
				if result.TaskID != task.ID {
					t.Fatal("unexpected task")
				}
				if current.State != autonomy.TaskReady {
					return
				}
			case <-timeout:
				t.Fatal("worker did not settle")
			}
		}
	}
	runWorker()
	if calls.Load() != 0 {
		t.Fatal("worker called provider while paused")
	}
	reconcile()
	reconcile()
	paused, _ := q.Get(task.ID)
	open, err := store.ListProposals(ctx, "default", true)
	if err != nil || len(open) != 1 || open[0].ProposalID != prop.ProposalID {
		t.Errorf("paused proposal lost: open=%d err=%v", len(open), err)
	}
	if paused.State != autonomy.TaskSuspended || paused.Retries != 0 || paused.Attempts != 1 || len(paused.Checkpoint) == 0 {
		t.Fatalf("pause state=%s retries=%d attempts=%d checkpoint=%d", paused.State, paused.Retries, paused.Attempts, len(paused.Checkpoint))
	}
	if got := q.Pull("late"); got != nil {
		t.Fatal("paused task was reclaimed")
	}
	if _, pause := check(task.ID, task.ExecutionGeneration); !pause {
		t.Error("old worker passed pause guard")
	}
	if got, _ := q.Get(task.ID); got.ExecutionGeneration != paused.ExecutionGeneration {
		t.Fatal("repeat pause advanced generation")
	}

	now = now.Add(time.Second)
	publishTestIntent(t, store, "ev-resume", now)
	if err := store.SetDeviceGrant(ctx, "default", "own_focus", "desk-1", 1, true, true, now.Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	reconcile()
	if got, _ := q.Get(task.ID); got.State != autonomy.TaskSuspended || got.ExecutionGeneration != paused.ExecutionGeneration {
		t.Fatal("a matching but unauthorized head woke the worker")
	}
	if err := store.SetDeviceGrant(ctx, "default", "own_focus", "desk-1", 1, true, false, now.Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	reconcile()
	reconcile()
	resumed, _ := q.Get(task.ID)
	if resumed.State != autonomy.TaskReady || resumed.IntentSeq != 2 || resumed.Retries != 0 || !bytes.Equal(resumed.Checkpoint, paused.Checkpoint) {
		t.Fatal("new authorized snapshot did not resume the same checkpoint")
	}
	if reason, pause := check(task.ID, resumed.ExecutionGeneration); pause {
		t.Fatal(reason)
	}
	runWorker()
	// After verification the agent can also start an asynchronous session recap.
	if n := calls.Load(); n < 2 || n > 3 {
		t.Fatalf("provider calls=%d, want answer, verification and optional recap", n)
	}
	reconcile()
	reconcile()
	if open, err := store.ListProposals(ctx, "default", true); err != nil || len(open) != 0 {
		t.Fatalf("completed proposal not retired: %d %v", len(open), err)
	}
	if got, _ := q.Get(task.ID); got.State != autonomy.TaskDone || !got.Verified || got.Result != "The fixture is ready." ||
		got.Attempts != 2 || got.Retries != 0 || len(q.ListAll()) != 1 {
		t.Fatal("completion was not idempotent")
	}
}

func TestProactivePauseDoesNotMaskExecutionFailures(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	store := newProactiveSnapshot(t, now)
	q := autonomy.NewTaskQueue(8)
	// Keep the production retry count but remove wall-clock backoff from the test.
	policy := autonomy.DefaultRunPolicy()
	policy.RetryInitial, policy.RetryMax = time.Nanosecond, time.Nanosecond
	q.SetRunPolicy(policy)
	if _, ok, err := store.OpportunityAt(ctx, "default", 1, behavior.Intent{
		Project: "luckyagent", Goal: "check", Question: "verify?", AcceptanceCriteria: []string{"ok"}, Action: behavior.ActionInvestigate,
	}, now); err != nil || !ok {
		t.Fatal(ok, err)
	}
	sync := func() {
		reconcileProactiveTasksAndRecommendations(ctx, store, q, "default", now, proactiveReconcileOptions{ActivityState: "idle"})
	}
	sync()
	check := proactivePauseChecker(store, "default", q)
	stale := proactivePauseChecker(store, "other", q)
	for i := 0; i <= policy.MaxRetries; i++ {
		task := q.Pull("worker")
		if task == nil {
			t.Fatalf("missing attempt %d", i+1)
		}
		if _, pause := stale(task.ID, task.ExecutionGeneration+1); !pause {
			t.Fatal("wrong scope authorized")
		}
		if reason, pause := check(task.ID, task.ExecutionGeneration); pause {
			t.Fatal(reason)
		}
		if err := autonomy.NewExecution(q, task).Finish(&autonomy.WorkerResult{Error: errors.New("worker failure")}, false); err != nil {
			t.Fatal(err)
		}
		want := autonomy.TaskReady
		if i == policy.MaxRetries {
			want = autonomy.TaskBlocked
			stale(task.ID, task.ExecutionGeneration) // a late gate cannot revive a terminal task
		}
		got, _ := q.Get(task.ID)
		if got.State != want || got.Retries != i+1 {
			t.Fatalf("failure %d: state=%s retries=%d", i+1, got.State, got.Retries)
		}
	}
	sync()
	if open, err := store.ListProposals(ctx, "default", true); err != nil || len(open) != 0 {
		t.Fatalf("terminal failure not retired: open=%d err=%v", len(open), err)
	}
}

func TestProactiveResumeAfterBindingCommit(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	store := newProactiveSnapshot(t, now)
	prop, ok, err := store.OpportunityAt(ctx, "default", 1, behavior.Intent{
		Project: "luckyagent", Goal: "check", Question: "verify?", AcceptanceCriteria: []string{"ok"}, Action: behavior.ActionInvestigate,
	}, now)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	q := autonomy.NewTaskQueue(8)
	sync := func() {
		reconcileProactiveTasksAndRecommendations(ctx, store, q, "default", now, proactiveReconcileOptions{ActivityState: "idle"})
	}
	sync()
	tasks := q.ListAll()
	if len(tasks) != 1 {
		t.Fatalf("got %d tasks", len(tasks))
	}
	task := tasks[0]
	if err := q.SuspendProactive(task.ID, "checkpoint", 1); err != nil {
		t.Fatal(err)
	}

	// Simulate an interruption after committing the newer binding but before
	// resuming the queue. A newly requested pause must win over recovery.
	now = now.Add(time.Second)
	publishTestIntent(t, store, "ev-interrupted", now)
	binding, err := store.GetProactiveTaskBinding(ctx, task.ID)
	if err != nil || binding.ProposalID != prop.ProposalID {
		t.Fatal("missing binding")
	}
	binding.SnapshotSeq = 2
	if err := store.BindProactiveTask(ctx, binding, now); err != nil {
		t.Fatal(err)
	}
	if err := store.RequestProactivePause(ctx, task.ID, now); err != nil {
		t.Fatal(err)
	}
	sync()
	if got, _ := q.Get(task.ID); got.State != autonomy.TaskSuspended {
		t.Fatal("resume cleared a newer pause")
	}
	// Recreate just the committed, authorized binding with no pending pause.
	if err := store.BindProactiveTask(ctx, binding, now); err != nil {
		t.Fatal(err)
	}
	sync()
	sync()
	if got, _ := q.Get(task.ID); got.State != autonomy.TaskReady || got.IntentSeq != 2 || got.ExecutionGeneration != task.ExecutionGeneration+2 {
		t.Fatalf("interrupted resume did not finish exactly once: state=%s intent=%d generation=%d", got.State, got.IntentSeq, got.ExecutionGeneration)
	}
}
