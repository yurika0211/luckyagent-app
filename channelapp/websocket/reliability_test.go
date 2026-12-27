package websocket

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/provider"
	"github.com/yurika0211/luckyagent-runtime/session"
	"github.com/yurika0211/luckyagent-runtime/tool"
)

func TestChatRetryDoesNotExecuteAgainAndConflictsAreRejected(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	releaseRecoveryTestManager(t, mgr)
	var calls atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	runtime := &stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry(), chatInputFn: func(ctx context.Context, id string, input agent.UserTurnInput) (string, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
		case <-ctx.Done():
			return "", ctx.Err()
		}
		return "one result", nil
	}}
	h := NewAgentHandler(runtime)
	client := &Client{SessionID: "idempotent", Send: make(chan *Message, 256)}
	send := func(text string) {
		h.HandleMessage(client, &Message{Type: TypeChat, ID: "same-request", Data: mustChatData(ChatData{Message: text})})
	}
	send("execute once")
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("run did not start")
	}
	for i := 0; i < 10; i++ {
		send("execute once")
	}
	send("different payload")
	if calls.Load() != 1 {
		t.Fatalf("calls=%d", calls.Load())
	}
	close(release)
	if !h.WaitSession(client.SessionID, 2*time.Second) {
		t.Fatal("run did not finish")
	}
	send("execute once")
	if calls.Load() != 1 {
		t.Fatal("completed request executed again")
	}
	var conflict, result bool
	for len(client.Send) > 0 {
		msg := <-client.Send
		if msg.Type == TypeStreamEnd {
			result = true
		}
		if msg.Type == TypeError {
			var data ErrorData
			_ = msg.ParseData(&data)
			if data.Code == "REQUEST_CONFLICT" {
				conflict = true
			}
		}
	}
	if !conflict || !result {
		t.Fatalf("conflict=%t result=%t", conflict, result)
	}
}

func TestReconnectDeliversMoreThanClientBuffer(t *testing.T) {
	h := NewAgentHandler(nil)
	now := time.Now().UTC()
	if _, _, err := h.store.CreateRun(persistedRun{ID: "run", SessionID: "replay", State: "completed", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	cursor, _ := NewMessage(TypeStatus, "replay", StatusData{State: "thinking"})
	if err := h.store.AppendEvent("replay", "run", cursor); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		kind := TypeStreamChunk
		if i == 999 {
			kind = TypeStreamEnd
		}
		event, _ := NewMessage(kind, "replay", map[string]any{"content": fmt.Sprint(i)})
		if err := h.store.AppendEvent("replay", "run", event); err != nil {
			t.Fatal(err)
		}
	}
	client := &Client{SessionID: "replay", Send: make(chan *Message, 8)}
	done := make(chan struct{})
	go func() { defer close(done); h.HandleReconnect(client, &Message{Data: mustReconnectData(cursor.ID)}) }()
	count, ended := 0, false
	timeout := time.After(3 * time.Second)
	for {
		select {
		case msg := <-client.Send:
			if msg == nil {
				t.Fatal("client closed before replay completed")
			}
			if msg.Type == TypeStreamEnd {
				ended = true
			}
			if msg.RunID == "run" {
				count++
			}
			if msg.Type == TypeStatus {
				var data StatusData
				_ = msg.ParseData(&data)
				if data.State == "connected" {
					<-done
					if count != 1000 || !ended {
						t.Fatalf("count=%d ended=%t", count, ended)
					}
					return
				}
			}
		case <-timeout:
			t.Fatal("replay stalled")
		}
	}
}

func mustReconnectData(cursor string) json.RawMessage {
	raw, _ := json.Marshal(ReconnectData{LastMessageID: cursor})
	return raw
}

func TestChatDoesNotExecuteWhenPersistenceFails(t *testing.T) {
	root := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(root, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	h := NewAgentHandler(&stubAgentRuntime{tools: tool.NewRegistry(), chatInputFn: func(context.Context, string, agent.UserTurnInput) (string, error) { calls.Add(1); return "", nil }})
	h.store = newRunStore(root)
	client := &Client{SessionID: "persist", Send: make(chan *Message, 8)}
	h.HandleMessage(client, &Message{Type: TypeChat, ID: "request", Data: mustChatData(ChatData{Message: "write"})})
	if calls.Load() != 0 {
		t.Fatal("executed a request that was not durably accepted")
	}
	msg := <-client.Send
	var data ErrorData
	_ = msg.ParseData(&data)
	if data.Code != "PERSIST_FAILED" {
		t.Fatalf("error=%#v", data)
	}
}

func TestRetryReplayDoesNotRegressCompletedRunToRunning(t *testing.T) {
	h := NewAgentHandler(nil)
	now := time.Now().UTC()
	stale := persistedRun{ID: "run", SessionID: "session", State: "running", CreatedAt: now, UpdatedAt: now}
	current := stale
	current.State = "completed"
	if _, _, err := h.store.CreateRun(current); err != nil {
		t.Fatal(err)
	}
	end, _ := NewMessage(TypeStreamEnd, current.SessionID, StreamEndData{FullResponse: "done"})
	if err := h.store.AppendEvent(current.SessionID, current.ID, end); err != nil {
		t.Fatal(err)
	}
	client := &Client{SessionID: current.SessionID, Send: make(chan *Message, 8)}
	h.replayAcceptedRun(client, stale)
	for len(client.Send) > 0 {
		msg := <-client.Send
		if msg.Type == TypeStatus {
			var data StatusData
			_ = msg.ParseData(&data)
			if data.State == "running" {
				t.Fatal("completed result followed by stale running state")
			}
		}
	}
}

func TestReplayAcceptedRunReplaysDurableAssistantAndAcceptedStatus(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	releaseRecoveryTestManager(t, mgr)
	sess := mgr.Ensure("durable")
	created := time.Now().UTC().Truncate(time.Second)
	if err := sess.AddProviderMessageWithError(provider.Message{
		Role: "assistant", Content: "stored answer", CreatedAt: &created, RunID: "done-run",
	}); err != nil {
		t.Fatal(err)
	}
	h := NewAgentHandler(&stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()})
	h.store = newRunStore(t.TempDir())
	now := time.Now().UTC()
	done := persistedRun{ID: "done-run", SessionID: "durable", ParentID: "done-parent", Message: "ask", State: "completed", CreatedAt: now, UpdatedAt: now}
	running := persistedRun{ID: "live-run", SessionID: "durable", ParentID: "live-parent", Message: "still going", State: "running", CreatedAt: now, UpdatedAt: now}
	for _, run := range []persistedRun{done, running} {
		if _, _, err := h.store.CreateRun(run); err != nil {
			t.Fatal(err)
		}
	}
	// The journal has no stream_end. The assistant row is the only durable result.
	client := &Client{SessionID: "durable", Send: make(chan *Message, 8)}
	h.replayAcceptedRun(client, done)
	var sawResult bool
	for len(client.Send) > 0 {
		msg := <-client.Send
		if msg.Type != TypeStreamEnd {
			continue
		}
		var data StreamEndData
		if err := msg.ParseData(&data); err != nil {
			t.Fatal(err)
		}
		if data.FullResponse != "stored answer" || msg.RunID != done.ID || msg.ParentID != done.ParentID || msg.EventID == "" {
			t.Fatalf("assistant replay = %#v data=%#v", msg, data)
		}
		sawResult = true
	}
	if !sawResult {
		t.Fatal("completed run replay omitted the durable assistant result")
	}
	events, err := h.store.ReplayWithError("durable", "")
	if err != nil {
		t.Fatal(err)
	}
	var persisted bool
	for _, event := range events {
		if event.RunID == done.ID && event.Type == TypeStreamEnd && event.EventID != "" {
			persisted = true
		}
	}
	if !persisted {
		t.Fatal("assistant result was sent without a replayable event id")
	}

	client = &Client{SessionID: "durable", Send: make(chan *Message, 8)}
	h.replayAcceptedRun(client, running)
	var accepted *Message
	for len(client.Send) > 0 {
		msg := <-client.Send
		if msg.Type != TypeStatus {
			continue
		}
		var data StatusData
		_ = msg.ParseData(&data)
		if data.Message == "request already accepted" {
			accepted = msg
		}
	}
	if accepted == nil || accepted.RunID != running.ID || accepted.ParentID != running.ParentID || accepted.EventID == "" {
		t.Fatalf("accepted status = %#v", accepted)
	}
	events, err = h.store.ReplayForReconnectWithError("durable", accepted.EventID)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 0 {
		t.Fatalf("cursor %s still replayed %#v", accepted.EventID, events[0])
	}
	// A cursor before the accepted frame must deliver that same event id again.
	events, err = h.store.ReplayForReconnectWithError("durable", "")
	if err != nil {
		t.Fatal(err)
	}
	var replayedAccepted bool
	for _, event := range events {
		if event.EventID == accepted.EventID && event.RunID == running.ID {
			replayedAccepted = true
		}
	}
	if !replayedAccepted {
		t.Fatal("accepted status was not stored for a later reconnect")
	}
}

func TestCancelRunIDLeavesOtherRuns(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	releaseRecoveryTestManager(t, mgr)
	releaseA := make(chan struct{})
	releaseB := make(chan struct{})
	started := make(chan string, 4)
	runtime := &planningRuntime{
		stubAgentRuntime: stubAgentRuntime{
			sessions: mgr,
			tools:    tool.NewRegistry(),
			chatInputFn: func(ctx context.Context, _ string, input agent.UserTurnInput) (string, error) {
				started <- input.RoutingText
				release := releaseA
				if input.RoutingText == "task B" {
					release = releaseB
				}
				select {
				case <-release:
					return input.RoutingText + " done", nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			},
		},
		plan: agent.TaskRelationPlan{Parallel: true},
	}
	h := NewAgentHandler(runtime)
	h.store = newRunStore(t.TempDir())
	client := &Client{SessionID: "overlap", Send: make(chan *Message, 32)}
	h.HandleMessage(client, &Message{Type: TypeChat, ID: "run-a", Data: mustChatData(ChatData{Message: "task A"})})
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("task A did not start")
	}
	h.HandleMessage(client, &Message{Type: TypeChat, ID: "run-b", Data: mustChatData(ChatData{Message: "task B"})})
	deadline := time.Now().Add(2 * time.Second)
	for {
		if time.Now().After(deadline) {
			t.Fatal("task B did not start")
		}
		seen := map[string]bool{}
	drain:
		for {
			select {
			case text := <-started:
				seen[text] = true
			default:
				break drain
			}
		}
		if seen["task B"] {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.HandleMessage(client, &Message{Type: TypeCancel, ID: "stop-a", RunID: "run-a"})
	if !waitRunState(h, client.SessionID, "run-a", "cancelled", 2*time.Second) {
		t.Fatal("cancelling run A did not finish it")
	}
	runB, ok, err := h.store.GetRun(client.SessionID, "run-b")
	if err != nil || !ok || runB.State == "cancelled" {
		t.Fatalf("run B changed by run A cancel: ok=%t state=%q err=%v", ok, runB.State, err)
	}
	close(releaseB)
	if !waitRunState(h, client.SessionID, "run-b", "completed", 2*time.Second) {
		runB, _, _ = h.store.GetRun(client.SessionID, "run-b")
		t.Fatalf("run B did not finish after run A was cancelled: %#v", runB)
	}
	close(releaseA)

	h.HandleMessage(client, &Message{Type: TypeChat, ID: "run-c", Data: mustChatData(ChatData{Message: "task C"})})
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("task C did not start")
	}
	h.HandleMessage(client, &Message{Type: TypeCancel, ID: "stop-session"})
	if !waitRunState(h, client.SessionID, "run-c", "cancelled", 2*time.Second) {
		t.Fatal("cancel without run_id did not cancel the session run")
	}
}

func waitRunState(h *AgentHandler, sessionID, runID, state string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		run, ok, err := h.store.GetRun(sessionID, runID)
		if err == nil && ok && run.State == state {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

func TestStreamWithoutDoneOrErrorCauseFailsTheRun(t *testing.T) {
	for _, tc := range []struct {
		name   string
		events []agent.ChatEvent
	}{
		{"partial EOF", []agent.ChatEvent{{Type: agent.ChatEventContent, Content: "partial"}}},
		{"empty EOF", nil},
		{"nil error", []agent.ChatEvent{{Type: agent.ChatEventError}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, err := session.NewManager(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			releaseRecoveryTestManager(t, mgr)
			h := NewAgentHandler(&stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry(), chatStreamInputFn: func(context.Context, string, agent.UserTurnInput) (<-chan agent.ChatEvent, error) {
				out := make(chan agent.ChatEvent, len(tc.events))
				for _, event := range tc.events {
					out <- event
				}
				close(out)
				return out, nil
			}})
			client := &Client{SessionID: "incomplete", Send: make(chan *Message, 32)}
			h.HandleMessage(client, &Message{Type: TypeChat, ID: "request", Data: mustChatData(ChatData{Message: "test", Stream: true})})
			if !h.WaitSession(client.SessionID, 2*time.Second) {
				t.Fatal("run did not finish")
			}
			deadline := time.Now().Add(time.Second)
			for {
				run, ok, err := h.store.GetRun(client.SessionID, "request")
				if err != nil {
					t.Fatal(err)
				}
				if ok && run.State == "error" {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("run state=%#v", run)
				}
				time.Sleep(time.Millisecond)
			}
			for len(client.Send) > 0 {
				if msg := <-client.Send; msg.Type == TypeStreamEnd {
					t.Fatal("incomplete stream emitted success")
				}
			}
		})
	}
}

func drainFrames(client *Client) []*Message {
	var out []*Message
	for len(client.Send) > 0 {
		out = append(out, <-client.Send)
	}
	return out
}

func journalOfType(t *testing.T, h *AgentHandler, sessionID, runID string, typ MessageType) []*Message {
	t.Helper()
	events, err := h.store.ReplayWithError(sessionID, "")
	if err != nil {
		t.Fatal(err)
	}
	var out []*Message
	for _, event := range events {
		if event.RunID == runID && event.Type == typ {
			out = append(out, event)
		}
	}
	return out
}

// Production assistant rows carry no run id. A retry of a run that produced no
// answer must never be handed the previous run's answer.
func TestReplayAcceptedRunNeverUsesUntaggedAssistantOfAnotherRun(t *testing.T) {
	for _, tc := range []struct {
		state      string
		wantType   MessageType
		wantStatus string
		wantCode   string
	}{
		{state: "cancelled", wantType: TypeStatus, wantStatus: "cancelled"},
		{state: "error", wantType: TypeError, wantCode: "RUN_FAILED"},
		{state: "interrupted", wantType: TypeError, wantCode: "RUN_INTERRUPTED"},
		{state: "completed", wantType: TypeError, wantCode: "RESULT_UNAVAILABLE"},
	} {
		t.Run(tc.state, func(t *testing.T) {
			mgr, err := session.NewManager(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			releaseRecoveryTestManager(t, mgr)
			sess := mgr.Ensure("leak")
			// run-a's answer, stored the way production stores it: no RunID.
			if err := sess.AddProviderMessageWithError(provider.Message{Role: "assistant", Content: "run-a answer"}); err != nil {
				t.Fatal(err)
			}
			h := NewAgentHandler(&stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()})
			h.store = newRunStore(t.TempDir())
			now := time.Now().UTC()
			runB := persistedRun{ID: "run-b", SessionID: "leak", ParentID: "parent-b", Message: "task B", State: tc.state, CreatedAt: now, UpdatedAt: now}
			if _, _, err := h.store.CreateRun(runB); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 3; i++ {
				client := &Client{SessionID: "leak", Send: make(chan *Message, 16)}
				h.replayAcceptedRun(client, runB)
				var terminal *Message
				for _, msg := range drainFrames(client) {
					if msg.Type == TypeStreamEnd || strings.Contains(string(msg.Data), "run-a answer") {
						t.Fatalf("retry %d leaked run-a's answer: %s", i, msg.Data)
					}
					if msg.Type == tc.wantType && msg.RunID == "run-b" {
						terminal = msg
					}
				}
				if terminal == nil {
					t.Fatalf("retry %d: no %s frame for the %s run", i, tc.wantType, tc.state)
				}
				if tc.wantType == TypeStatus && statusState(terminal) != tc.wantStatus {
					t.Fatalf("status = %s", terminal.Data)
				}
				if tc.wantType == TypeError {
					var data ErrorData
					_ = terminal.ParseData(&data)
					if data.Code != tc.wantCode {
						t.Fatalf("error code = %q, want %q", data.Code, tc.wantCode)
					}
				}
			}
			if got := journalOfType(t, h, "leak", "run-b", TypeStreamEnd); len(got) != 0 {
				t.Fatalf("persisted %d stream_end events for run-b", len(got))
			}
			if got := journalOfType(t, h, "leak", "run-b", tc.wantType); len(got) != 1 {
				t.Fatalf("journal holds %d %s frames after 3 retries, want 1", len(got), tc.wantType)
			}
		})
	}
}

func TestConcurrentRetriesPersistOneStableTerminalEvent(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	releaseRecoveryTestManager(t, mgr)
	sess := mgr.Ensure("race")
	if err := sess.AddProviderMessageWithError(provider.Message{Role: "assistant", Content: "answer", RunID: "run"}); err != nil {
		t.Fatal(err)
	}
	h := NewAgentHandler(&stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()})
	h.store = newRunStore(t.TempDir())
	now := time.Now().UTC()
	run := persistedRun{ID: "run", SessionID: "race", ParentID: "parent", Message: "ask", State: "completed", CreatedAt: now, UpdatedAt: now}
	if _, _, err := h.store.CreateRun(run); err != nil {
		t.Fatal(err)
	}
	const retries = 12
	clients := make([]*Client, retries)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range clients {
		clients[i] = &Client{SessionID: "race", Send: make(chan *Message, 16)}
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			<-start
			h.replayAcceptedRun(c, run)
		}(clients[i])
	}
	close(start)
	wg.Wait()
	ends := journalOfType(t, h, "race", "run", TypeStreamEnd)
	if len(ends) != 1 {
		t.Fatalf("journal holds %d stream_end events, want 1", len(ends))
	}
	for i, c := range clients {
		var got []string
		for _, msg := range drainFrames(c) {
			if msg.Type == TypeStreamEnd {
				got = append(got, msg.EventID)
			}
		}
		if len(got) != 1 || got[0] != ends[0].EventID {
			t.Fatalf("client %d saw stream_end ids %v, journal has %s", i, got, ends[0].EventID)
		}
	}
}

func TestRetryAppendsOneAcceptedStatusPerRun(t *testing.T) {
	h := NewAgentHandler(nil)
	h.store = newRunStore(t.TempDir())
	now := time.Now().UTC()
	run := persistedRun{ID: "live", SessionID: "accepted", ParentID: "parent", Message: "ask", State: "running", CreatedAt: now, UpdatedAt: now}
	if _, _, err := h.store.CreateRun(run); err != nil {
		t.Fatal(err)
	}
	var first string
	for i := 0; i < 5; i++ {
		client := &Client{SessionID: "accepted", Send: make(chan *Message, 16)}
		h.replayAcceptedRun(client, run)
		var ids []string
		for _, msg := range drainFrames(client) {
			if msg.Type == TypeStatus && strings.Contains(string(msg.Data), "request already accepted") {
				ids = append(ids, msg.EventID)
			}
		}
		if len(ids) != 1 {
			t.Fatalf("retry %d delivered %d accepted statuses, want 1", i, len(ids))
		}
		if i == 0 {
			first = ids[0]
		} else if ids[0] != first {
			t.Fatalf("retry %d event_id %s differs from %s", i, ids[0], first)
		}
	}
	if got := journalOfType(t, h, "accepted", "live", TypeStatus); len(got) != 1 {
		t.Fatalf("journal holds %d status events after 5 retries, want 1", len(got))
	}
}

func TestCancelOfFinishedRunDoesNotBroadcastCancelled(t *testing.T) {
	h := NewAgentHandler(nil)
	h.store = newRunStore(t.TempDir())
	now := time.Now().UTC()
	run := persistedRun{ID: "done", SessionID: "late", ParentID: "parent", Message: "ask", State: "completed", CreatedAt: now, UpdatedAt: now}
	if _, _, err := h.store.CreateRun(run); err != nil {
		t.Fatal(err)
	}
	client := &Client{SessionID: "late", Send: make(chan *Message, 8)}
	h.HandleMessage(client, &Message{Type: TypeCancel, ID: "stop", RunID: "done"})
	for _, msg := range drainFrames(client) {
		t.Fatalf("cancel of a completed run emitted %s %s", msg.Type, msg.Data)
	}
	if got, _, _ := h.store.GetRun("late", "done"); got.State != "completed" {
		t.Fatalf("state = %q", got.State)
	}
	// An id the store has never seen still answers, as before.
	h.HandleMessage(client, &Message{Type: TypeCancel, ID: "stop-2", RunID: "unknown"})
	frames := drainFrames(client)
	if len(frames) != 1 || statusState(frames[0]) != "cancelled" {
		t.Fatalf("unknown run cancel frames = %#v", frames)
	}
}

// Managers created by the recovery tests own their SQLite indexes. Older
// standalone runtime versions do not expose Close, but the launcher does.
func releaseRecoveryTestManager(t *testing.T, mgr *session.Manager) {
	t.Helper()
	if closer, ok := any(mgr).(interface{ Close() error }); ok {
		t.Cleanup(func() {
			if err := closer.Close(); err != nil {
				t.Errorf("close recovery session index: %v", err)
			}
		})
	}
}
