package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	ws "github.com/gorilla/websocket"
	appboot "github.com/yurika0211/luckyagent-app/bootstrap"
	"github.com/yurika0211/luckyagent-orchestrator/autonomy"
	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
	"github.com/yurika0211/luckyagent-runtime/session"
)

type conversationTestWorker struct {
	hold chan struct{}
}

func (w conversationTestWorker) NewSession(string) string { return "fallback-worker-session" }
func (w conversationTestWorker) RunLoopWithSession(ctx context.Context, _ string, input string, cfg autonomy.LoopConfig) (*autonomy.LoopResult, error) {
	switch {
	case strings.Contains(input, "fixture-wait"):
		return nil, autonomy.ErrWaitingApproval
	case strings.Contains(input, "fixture-hold"):
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-w.hold:
			return &autonomy.LoopResult{Response: "fixture result too late", Verified: true}, nil
		}
	case strings.Contains(input, "fixture-no-output"):
		return &autonomy.LoopResult{Verified: true}, nil
	default:
		const output = "Synthetic file contains the expected line"
		op, err := cfg.Execution.BeginOperation(autonomy.Operation{
			ID: "fixture-observation", Name: "fixture_read", Arguments: "{}",
		})
		if err != nil {
			return nil, err
		}
		if err := cfg.Execution.FinishOperation(op.ID, output, false, nil); err != nil {
			return nil, err
		}
		return &autonomy.LoopResult{Response: output, Verified: true, Verification: "fixture tool observation"}, nil
	}
}

func TestConversationDeliveryThroughServer(t *testing.T) {
	const keyA, keyB = "synthetic-owner-a", "synthetic-owner-b"
	a := createTestAgent(t)
	cfg := DefaultServerConfig()
	cfg.Addr, cfg.APIKeys, cfg.RateLimit = "127.0.0.1:0", []string{keyA, keyB}, 10000
	server := New(a, cfg)
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Stop() })
	base := "http://" + server.config.Addr
	client := &http.Client{Timeout: 4 * time.Second}
	request := func(method, path, key, body string, status int, result any) {
		t.Helper()
		req, err := http.NewRequest(method, base+"/api/v1"+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-API-Key", key)
		defer client.CloseIdleConnections()
		response, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != status {
			data, _ := io.ReadAll(response.Body)
			t.Fatalf("%s %s: got %d, want %d: %s", method, path, response.StatusCode, status, data)
		}
		if result != nil {
			if err := json.NewDecoder(response.Body).Decode(result); err != nil {
				t.Fatal(err)
			}
		}
	}
	var mainA, mainB struct {
		ID string `json:"session_id"`
	}
	request(http.MethodGet, "/sessions/main", keyA, "", http.StatusOK, &mainA)
	request(http.MethodGet, "/sessions/main", keyB, "", http.StatusOK, &mainB)
	if mainA.ID == "" || mainB.ID == "" || mainA.ID == mainB.ID {
		t.Fatalf("owners: %+v %+v", mainA, mainB)
	}
	main := "/sessions/" + mainA.ID
	request(http.MethodGet, main, keyB, "", http.StatusNotFound, nil)
	header := http.Header{"X-API-Key": []string{keyB}}
	conn, response, err := ws.DefaultDialer.Dial(strings.Replace(base, "http:", "ws:", 1)+"/api/v1/ws?session="+mainA.ID, header)
	if conn != nil {
		conn.Close()
	}
	if response != nil {
		defer response.Body.Close()
	}
	if err == nil || response == nil || response.StatusCode != http.StatusNotFound {
		t.Fatalf("foreign worker websocket handshake: %v %+v", err, response)
	}
	request(http.MethodPost, "/sessions", keyA, `{"id":"synthetic-topic","title":"Fixture topic"}`, http.StatusCreated, nil)

	kit := a.Autonomy()
	queue := kit.Queue()
	worker := conversationTestWorker{hold: make(chan struct{})}
	kit.SetExecutor(worker)
	if err := kit.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = kit.Stop() })
	if _, err := kit.SetWorkerCount(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	add := func(parent, description string) *autonomy.QueueTask {
		t.Helper()
		task, _, err := queue.AddWithAcceptance(description, description, autonomy.PriorityNormal, nil,
			map[string]string{"parent_session_id": parent}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return task
	}
	hold := add(mainA.ID, "fixture-hold")
	exact := add(mainA.ID, "fixture-complete")
	waiting := add("synthetic-topic", "fixture-wait")
	empty := add(mainA.ID, "fixture-no-output")

	// The desktop-origin task inherits the owner of its existing behavior
	// authorization. No connected HTTP client, session or device is needed.
	ctx := context.Background()
	scope := server.behaviorScopeID
	now := time.Now()
	if err := server.behaviorStore.SetDeviceGrant(ctx, scope, "fixture", "synthetic-device", 1, true, false, now.UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	background, _, err := queue.SubmitProactiveWithOptions("synthetic-proposal", "Background fixture", "fixture-complete", 1,
		autonomy.ProactiveTaskOptions{DeliverySessionID: mainA.ID, DeliveryScopeID: scope})
	if err != nil {
		t.Fatal(err)
	}
	if err := server.behaviorStore.BindProactiveTask(ctx, behavior.ProactiveTaskBinding{
		TaskID: background.ID, ScopeID: scope, ProposalID: "synthetic-proposal", SnapshotSeq: 1,
		GrantSource: "fixture", GrantDeviceID: "synthetic-device", GrantGeneration: 1, State: behavior.TaskBindingRunning,
	}, now); err != nil {
		t.Fatal(err)
	}
	inbox := func(path, key string) session.ConversationInbox {
		t.Helper()
		var inbox session.ConversationInbox
		request(http.MethodGet, path+"/delivery", key, "", http.StatusOK, &inbox)
		return inbox
	}
	findInbox := func(inbox session.ConversationInbox, id string) session.ConversationTask {
		for _, item := range inbox.Items {
			if item.TaskID == id {
				return item
			}
		}
		return session.ConversationTask{}
	}
	deadline := time.Now().Add(18 * time.Second)
	var primary, topic session.ConversationInbox
	for {
		primary = inbox(main, keyA)
		topic = inbox("/sessions/synthetic-topic", keyA)
		if findInbox(primary, hold.ID).Status == "running" && findInbox(primary, exact.ID).Status == "completed" &&
			findInbox(primary, background.ID).Status == "completed" && findInbox(primary, empty.ID).Status == "unverified" &&
			findInbox(topic, waiting.ID).Status == "waiting_approval" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("unexpected task projections: main=%+v topic=%+v", primary, topic)
		}
		time.Sleep(250 * time.Millisecond)
	}
	request(http.MethodPost, "/chat/sync", keyA,
		fmt.Sprintf(`{"session_id":%q,"message":"hello"}`, mainA.ID), http.StatusOK, nil)
	if findInbox(primary, waiting.ID).TaskID != "" || findInbox(topic, exact.ID).TaskID != "" || len(inbox("/sessions/"+mainB.ID, keyB).Items) != 0 {
		t.Fatalf("delivery mixed sessions or owners: main=%+v topic=%+v", primary, topic)
	}
	request(http.MethodGet, "/autonomy/tasks/"+exact.ID, keyB, "", http.StatusNotFound, nil)
	execution := findInbox(primary, exact.ID).ExecutionSessionID
	if execution == "" || execution == mainA.ID {
		t.Fatal("task did not get an independent conversation")
	}
	request(http.MethodGet, "/sessions/"+execution, keyB, "", http.StatusNotFound, nil)

	type claimResponse struct {
		Offer *session.ConversationReturn `json:"offer"`
	}
	var offer1, offer2 claimResponse
	request(http.MethodPost, main+"/return/claim", keyA, `{"device_id":"phone-1","mode":"quiet"}`, http.StatusOK, &offer1)
	request(http.MethodPost, main+"/return/claim", keyA, `{"device_id":"phone-2","mode":"quiet"}`, http.StatusOK, &offer2)
	if offer1.Offer == nil || len(offer1.Offer.Items) == 0 || offer2.Offer != nil {
		t.Fatalf("multi-device claims: %+v %+v", offer1, offer2)
	}
	var ack struct {
		Shown bool `json:"shown"`
	}
	request(http.MethodPost, main+"/return/ack", keyA, fmt.Sprintf(`{"device_id":"phone-1","ticket":%q,"show":false}`, offer1.Offer.Ticket), http.StatusOK, &ack)
	if ack.Shown {
		t.Fatal("typing client should not display")
	}
	request(http.MethodPost, main+"/return/claim", keyA, `{"device_id":"phone-2","mode":"quiet"}`, http.StatusOK, &offer2)
	if offer2.Offer == nil {
		t.Fatal("abandoned offer not recovered")
	}
	request(http.MethodPost, main+"/delivery/cancel", keyA, fmt.Sprintf(`{"task_id":%q}`, hold.ID), http.StatusOK, nil)
	close(worker.hold)
	request(http.MethodPost, main+"/return/ack", keyA, fmt.Sprintf(`{"device_id":"phone-2","ticket":%q,"show":true}`, offer2.Offer.Ticket), http.StatusOK, &ack)
	if ack.Shown || findInbox(inbox(main, keyA), hold.ID).Status != "cancelled" {
		t.Fatal("stop did not invalidate the stale presentation")
	}
	request(http.MethodPost, main+"/return/claim", keyA, `{"device_id":"phone-2","mode":"quiet"}`, http.StatusOK, &offer2)
	if offer2.Offer == nil {
		t.Fatal("verified background results were lost after stopping another task")
	}
	for range 2 {
		request(http.MethodPost, main+"/return/ack", keyA, fmt.Sprintf(`{"device_id":"phone-2","ticket":%q,"show":true}`, offer2.Offer.Ticket), http.StatusOK, &ack)
		if !ack.Shown {
			t.Fatal("retry of acknowledged return did not succeed")
		}
	}
	for range 2 {
		readThrough := inbox(main, keyA).Items[0].Sequence
		request(http.MethodPost, main+"/delivery/read", keyA, fmt.Sprintf(`{"through":%d}`, readThrough), http.StatusOK, nil)
	}

	if err := kit.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := server.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	manager, err := config.NewManagerWithDir(a.Config().HomeDir())
	if err != nil {
		t.Fatal(err)
	}
	reopenedAgent, err := appboot.New(manager)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedAgent.Close()
	reopened := New(reopenedAgent, cfg)
	if err := reopened.Start(); err != nil {
		t.Fatal(err)
	}
	defer reopened.Stop()
	base = "http://" + reopened.config.Addr
	var recovered struct {
		ID string `json:"session_id"`
	}
	request(http.MethodGet, "/sessions/main", keyA, "", http.StatusOK, &recovered)
	if recovered.ID != mainA.ID {
		t.Fatalf("main ID lost across restart: %q", recovered.ID)
	}
	recoveredInbox := inbox(main, keyA)
	if findInbox(recoveredInbox, background.ID).Status != "completed" || recoveredInbox.ReadThrough == 0 {
		t.Fatalf("inbox or read marker lost: %+v", recoveredInbox)
	}
	request(http.MethodPost, main+"/return/claim", keyA, `{"device_id":"phone-1","mode":"quiet"}`, http.StatusOK, &offer1)
	if offer1.Offer != nil {
		t.Fatalf("acknowledged task replayed: %+v", offer1.Offer)
	}
	if err := reopenedAgent.Autonomy().Queue().Unblock(hold.ID); err == nil {
		t.Fatal("a stopped task was resumed after server restart")
	}
	if err := reopened.behaviorStore.SetDeviceGrant(ctx, scope, "fixture", "synthetic-device", 1, false, false, now.UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if findInbox(inbox(main, keyA), background.ID).TaskID != "" {
		t.Fatal("revoked task remained visible")
	}
}
