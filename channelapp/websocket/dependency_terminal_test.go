package websocket

import (
	"context"
	"errors"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ws "github.com/gorilla/websocket"
	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/session"
	"github.com/yurika0211/luckyagent-runtime/tool"
)

func dependencyClient(sid string) *Client {
	return &Client{SessionID: sid, Send: make(chan *Message, 128)}
}

func submitDependencyChat(h *AgentHandler, c *Client, id, text string) {
	h.HandleMessage(c, &Message{Type: TypeChat, ID: id, SessionID: c.SessionID, Data: mustChatData(ChatData{Message: text, Stream: true})})
}

func waitDependencyFrame(t *testing.T, c *Client, id string, match func(*Message) bool) *Message {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for {
		select {
		case m := <-c.Send:
			if m != nil && m.RunID == id && match(m) {
				return m
			}
		case <-timer.C:
			t.Fatalf("missing frame for %s", id)
		}
	}
}

func TestDependencyTerminal(t *testing.T) {
	for _, tc := range []struct {
		name, dep, code string
		late            bool
		failure         error
	}{
		{"cancelled-before-submit", "A", "DEPENDENCY_CANCELLED", true, nil},
		{"cancelled-during-wait", "create file", "DEPENDENCY_CANCELLED", false, nil},
		{"upstream-error", "A", "DEPENDENCY_FAILED", false, errors.New("synthetic provider failure")},
		{"timeout", "create file", "DEPENDENCY_FAILED", false, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, err := session.NewManager(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			started := make(chan struct{})
			release := make(chan struct{})
			var bCalls atomic.Int32
			p := &planningRuntime{stubAgentRuntime: stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()}}
			p.planFn = func(ctx context.Context, active []string, next string) (agent.TaskRelationPlan, error) {
				if next == "read file" {
					return agent.TaskRelationPlan{DependsOn: []string{tc.dep}}, nil
				}
				return agent.TaskRelationPlan{Parallel: true}, nil
			}
			p.chatStreamInputFn = func(ctx context.Context, sid string, in agent.UserTurnInput) (<-chan agent.ChatEvent, error) {
				if in.RoutingText == "create file" && sid == "owner" {
					close(started)
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-release:
						return nil, tc.failure
					}
				}
				if in.RoutingText == "read file" && sid == "owner" {
					bCalls.Add(1)
				}
				out := make(chan agent.ChatEvent, 1)
				out <- agent.ChatEvent{Type: agent.ChatEventDone, Content: "done"}
				close(out)
				return out, nil
			}
			h := NewAgentHandler(p)
			root := t.TempDir()
			h.store = newRunStore(root)
			c := dependencyClient("owner")
			submitDependencyChat(h, c, "A", "create file")
			select {
			case <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("A did not start")
			}
			if !tc.late {
				submitDependencyChat(h, c, "B", "read file")
				waitDependencyFrame(t, c, "B", func(m *Message) bool { return m.Type == TypeStatus && strings.Contains(string(m.Data), "waiting for") })
			}
			if tc.failure == nil {
				h.HandleMessage(c, &Message{Type: TypeCancel, RunID: "A", SessionID: c.SessionID})
			} else {
				close(release)
			}
			if tc.late {
				if !h.WaitSession("owner", 2*time.Second) {
					t.Fatal("A still running")
				}
				submitDependencyChat(h, c, "B", "read file")
			}
			if !waitRunState(h, "owner", "B", "error", 2*time.Second) {
				r, _, _ := h.store.GetRun("owner", "B")
				t.Fatalf("dependent still %q, executions=%d", r.State, bCalls.Load())
			}
			msg := waitDependencyFrame(t, c, "B", func(m *Message) bool { return m.Type == TypeError })
			var ed ErrorData
			if err := msg.ParseData(&ed); err != nil || ed.Code != tc.code || msg.ParentID != "B" || msg.SessionID != "owner" {
				t.Fatalf("unexpected terminal %+v", ed)
			}
			waitDependencyFrame(t, c, "B", func(m *Message) bool { return m.Type == TypeStatus && statusState(m) == "error" })
			if !h.WaitSession("owner", time.Second) || bCalls.Load() != 0 || len(h.store.ActiveRuns("owner")) != 0 {
				t.Fatal("dependent ran or left active")
			}
		})
	}
}

// Reproduce a real planning decision: C can depend on B only if its
// description is present in the same-session snapshot sent to the planner.
func TestDependencyQueuedProducer(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	p := &planningRuntime{stubAgentRuntime: stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()}}
	p.planFn = func(_ context.Context, active []string, next string) (agent.TaskRelationPlan, error) {
		want := map[string]string{"transform file": "create file", "read result": "transform file"}[next]
		if slices.Contains(active, want) {
			return agent.TaskRelationPlan{DependsOn: []string{want}}, nil
		}
		return agent.TaskRelationPlan{Parallel: true}, nil
	}
	releaseA, releaseB := make(chan struct{}), make(chan struct{})
	started := make(chan string, 4)
	ctx, cancel := context.WithCancel(context.Background())
	p.chatStreamInputFn = func(runCtx context.Context, _ string, in agent.UserTurnInput) (<-chan agent.ChatEvent, error) {
		started <- in.RoutingText
		if gate := map[string]chan struct{}{"create file": releaseA, "transform file": releaseB}[in.RoutingText]; gate != nil {
			select {
			case <-gate:
			case <-runCtx.Done():
				return nil, runCtx.Err()
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		ch := make(chan agent.ChatEvent, 1)
		ch <- agent.ChatEvent{Type: agent.ChatEventDone, Content: "ok"}
		close(ch)
		return ch, nil
	}
	h := NewAgentHandler(p)
	h.store = newRunStore(t.TempDir())
	c := dependencyClient("owner")
	defer func() {
		cancel()
		if !h.WaitSession("owner", 3*time.Second) {
			t.Error("queue did not drain")
		}
	}()
	expectStart := func(want string) {
		t.Helper()
		select {
		case got := <-started:
			if got != want {
				t.Fatalf("started %q before %q", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%q never started", want)
		}
	}
	waitFor := func(id, producer string) {
		t.Helper()
		frame := waitDependencyFrame(t, c, id, func(m *Message) bool {
			return statusState(m) == "running" || strings.Contains(string(m.Data), "waiting for ")
		})
		if !strings.Contains(string(frame.Data), "waiting for "+producer) {
			t.Fatalf("%s did not wait for %s: %s", id, producer, frame.Data)
		}
	}
	submitDependencyChat(h, c, "A", "create file")
	expectStart("create file")
	submitDependencyChat(h, c, "B", "transform file")
	waitFor("B", "create file")
	submitDependencyChat(h, c, "C", "read result")
	waitFor("C", "transform file")
	close(releaseA)
	expectStart("transform file")
	if rec, ok, err := h.store.GetRun("owner", "C"); err != nil || !ok || rec.State != "queued" {
		t.Fatalf("C state before B finished: %s, err=%v", rec.State, err)
	}
	close(releaseB)
	expectStart("read result")
	if !h.WaitSession("owner", 3*time.Second) || len(started) != 0 || len(h.store.ActiveRuns("owner")) != 0 {
		t.Fatal("duplicate execution or unfinished work")
	}
	for _, id := range []string{"A", "B", "C"} {
		if rec, ok, err := h.store.GetRun("owner", id); err != nil || !ok || rec.State != "completed" {
			t.Fatalf("%s state=%s err=%v", id, rec.State, err)
		}
	}
}

func TestDependencyWebSocketReplayAndIsolation(t *testing.T) {
	t.Run("already-cancelled", func(t *testing.T) { testDependencyReplay(t, false) })
	t.Run("cancel-queued-producer", func(t *testing.T) { testDependencyReplay(t, true) })
}

func testDependencyReplay(t *testing.T, queued bool) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	p := &planningRuntime{stubAgentRuntime: stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()}, plan: agent.TaskRelationPlan{DependsOn: []string{"A"}}}
	if queued {
		p.planFn = func(_ context.Context, active []string, next string) (agent.TaskRelationPlan, error) {
			if next == "transform" {
				return agent.TaskRelationPlan{DependsOn: []string{"make"}}, nil
			}
			if next == "read" && slices.Contains(active, "transform") {
				return agent.TaskRelationPlan{DependsOn: []string{"transform"}}, nil
			}
			return agent.TaskRelationPlan{Parallel: true}, nil
		}
	}
	p.chatInputFn = func(ctx context.Context, sid string, in agent.UserTurnInput) (string, error) {
		calls.Add(1)
		if sid == "owner" && in.RoutingText == "make" {
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "ok", nil
	}
	root := t.TempDir()
	serve := func() (*AgentHandler, func(string) *ws.Conn) {
		h := NewAgentHandler(p)
		h.store = newRunStore(root)
		h.Start()
		hub := NewHub(h, DefaultHubConfig())
		h.SetEventSink(hub.SendToSession)
		go hub.Run()
		srv := httptest.NewServer(hub)
		t.Cleanup(func() { hub.Stop(); srv.Close() })
		return h, func(id string) *ws.Conn {
			c, _, err := ws.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/api/v1/ws?session="+id, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = c.Close() })
			return c
		}
	}
	send := func(c *ws.Conn, m *Message) {
		t.Helper()
		if err := c.WriteJSON(m); err != nil {
			t.Fatal(err)
		}
	}
	read := func(c *ws.Conn, sid, id string, kind MessageType, state string) Message {
		t.Helper()
		_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
		for {
			var m Message
			if err := c.ReadJSON(&m); err != nil {
				t.Fatalf("read %s/%s: %v", id, state, err)
			}
			if m.SessionID != sid {
				t.Fatal("cross-session event")
			}
			if m.RunID == id && m.Type == kind && (kind != TypeStatus || statusState(&m) == state) {
				return m
			}
		}
	}
	h, dial := serve()
	first, other := dial("owner"), dial("other")
	send(first, &Message{Type: TypeChat, ID: "A", Data: mustChatData(ChatData{Message: "make"})})
	read(first, "owner", "A", TypeStatus, "running")
	stopA := func() {
		send(first, &Message{Type: TypeCancel, RunID: "A", ID: "stop"})
		read(first, "owner", "A", TypeStatus, "cancelled")
		if !h.WaitSession("owner", 2*time.Second) {
			t.Fatal("A did not settle")
		}
	}
	if queued {
		send(first, &Message{Type: TypeChat, ID: "intermediate", Data: mustChatData(ChatData{Message: "transform"})})
		read(first, "owner", "intermediate", TypeStatus, "queued")
		wait := read(first, "owner", "intermediate", TypeStatus, "queued")
		if !strings.Contains(string(wait.Data), "waiting for make") {
			t.Fatal("intermediate did not wait for A")
		}
	} else {
		stopA()
	}
	b := &Message{Type: TypeChat, ID: "B", Data: mustChatData(ChatData{Message: "read"})}
	send(first, b)
	cursor := read(first, "owner", "B", TypeStatus, "queued")
	if queued {
		wait := read(first, "owner", "B", TypeStatus, "queued")
		if !strings.Contains(string(wait.Data), "waiting for transform") {
			t.Fatal("missing queued producer")
		}
		send(first, &Message{Type: TypeCancel, RunID: "intermediate", ID: "stop-intermediate"})
	}
	terminal := read(first, "owner", "B", TypeError, "")
	read(first, "owner", "B", TypeStatus, "error")
	if terminal.EventID == "" || !strings.Contains(string(terminal.Data), "DEPENDENCY_CANCELLED") {
		t.Fatal("missing dependency explanation")
	}
	if queued {
		stopA()
	}
	send(other, b)
	read(other, "other", "B", TypeStatus, "completed")
	if !h.WaitSession("owner", 2*time.Second) || !h.WaitSession("other", 2*time.Second) {
		t.Fatal("not idle")
	}
	_ = first.Close()
	_ = other.Close()
	// Reopen the journal via a fresh handler. Reconnect from the acknowledged
	// cursor and retry the accepted chat. Both must see the same stored event.
	restarted, dialAgain := serve()
	again := dialAgain("owner")
	reconnect, _ := NewMessage(TypeReconnect, "owner", ReconnectData{LastMessageID: cursor.ID})
	send(again, reconnect)
	replay := read(again, "owner", "B", TypeError, "")
	read(again, "owner", "B", TypeStatus, "error")
	send(again, b)
	retry := read(again, "owner", "B", TypeError, "")
	read(again, "owner", "B", TypeStatus, "error")
	if replay.EventID != terminal.EventID || retry.EventID != terminal.EventID || calls.Load() != 2 || restarted.ResumeSession("owner", "B") {
		t.Fatalf("lost terminal or reran B, calls %d", calls.Load())
	}
	var count int
	for _, event := range restarted.store.Replay("owner", "") {
		if event.RunID == "B" && event.Type == TypeError {
			count++
		}
	}
	if count != 1 || len(restarted.store.ActiveRuns("owner")) != 0 {
		t.Fatal("duplicate terminal or ghost activity")
	}
}

func TestDependencyLatePlanAndChain(t *testing.T) {
	for _, cancelID := range []string{"A", "B"} {
		t.Run("stop-"+cancelID, func(t *testing.T) {
			mgr, err := session.NewManager(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			planStarted := make(chan struct{})
			release := make(chan struct{})
			var executions atomic.Int32
			p := &planningRuntime{stubAgentRuntime: stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()}}
			p.planFn = func(ctx context.Context, _ []string, next string) (agent.TaskRelationPlan, error) {
				switch next {
				case "B":
					close(planStarted)
					select {
					case <-release:
					case <-ctx.Done():
						return agent.TaskRelationPlan{}, ctx.Err()
					}
					return agent.TaskRelationPlan{DependsOn: []string{"A"}}, nil
				case "C":
					return agent.TaskRelationPlan{DependsOn: []string{"B"}}, nil
				default:
					return agent.TaskRelationPlan{Parallel: true}, nil
				}
			}
			p.chatInputFn = func(ctx context.Context, _ string, in agent.UserTurnInput) (string, error) {
				switch in.RoutingText {
				case "A":
					<-ctx.Done()
					return "", ctx.Err()
				case "B", "C":
					executions.Add(1)
				}
				return "ok", nil
			}
			h := NewAgentHandler(p)
			c := dependencyClient("s")
			send := func(id string) {
				h.HandleMessage(c, &Message{Type: TypeChat, ID: id, Data: mustChatData(ChatData{Message: id})})
			}
			stop := func(id string) { h.HandleMessage(c, &Message{Type: TypeCancel, RunID: id}) }
			send("A")
			waitDependencyFrame(t, c, "A", func(m *Message) bool { return statusState(m) == "running" })
			send("B")
			select {
			case <-planStarted:
			case <-time.After(time.Second):
				t.Fatal("planner did not start")
			}
			send("C")
			waitDependencyFrame(t, c, "C", func(m *Message) bool { return strings.Contains(string(m.Data), "waiting for") })
			send("independent")
			if !waitRunState(h, "s", "independent", "completed", time.Second) {
				t.Fatal("unrelated work blocked")
			}
			stop(cancelID)
			if !waitRunState(h, "s", cancelID, "cancelled", time.Second) {
				t.Fatal("missing cancellation")
			}
			close(release)
			if !waitRunState(h, "s", "C", "error", time.Second) {
				t.Fatal("dependency chain did not settle")
			}
			if cancelID == "B" {
				stop("A")
			} else if !waitRunState(h, "s", "B", "error", time.Second) {
				t.Fatal("late plan lost A outcome")
			}
			if !h.WaitSession("s", 2*time.Second) || executions.Load() != 0 {
				t.Fatal("dependent execution or hanging queue")
			}
		})
	}
}

func TestDependencyRetryAndPlannerTimeout(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	p := &planningRuntime{stubAgentRuntime: stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()}}
	var attempts, reads atomic.Int32
	draining := make(chan struct{})
	stopDraining := make(chan struct{})
	defer func() {
		select {
		case <-stopDraining:
		default:
			close(stopDraining)
		}
	}()
	p.chatInputFn = func(ctx context.Context, _ string, in agent.UserTurnInput) (string, error) {
		if in.RoutingText == "make" && attempts.Add(1) == 1 {
			close(draining)
			<-ctx.Done()
			<-stopDraining
			return "", ctx.Err()
		}
		if in.RoutingText == "read" {
			reads.Add(1)
		}
		return "ok", nil
	}
	p.planFn = func(ctx context.Context, _ []string, next string) (agent.TaskRelationPlan, error) {
		if next == "other" {
			<-ctx.Done()
			return agent.TaskRelationPlan{}, ctx.Err()
		}
		if next == "make" {
			return agent.TaskRelationPlan{Parallel: true}, nil
		}
		return agent.TaskRelationPlan{DependsOn: []string{"make"}}, nil
	}
	h := NewAgentHandler(p)
	c := dependencyClient("s")
	send := func(id, text string) {
		h.HandleMessage(c, &Message{Type: TypeChat, ID: id, Data: mustChatData(ChatData{Message: text})})
	}
	send("A", "make")
	select {
	case <-draining:
	case <-time.After(2 * time.Second):
		t.Fatal("producer not executing")
	}
	send("B", "read")
	waitDependencyFrame(t, c, "B", func(m *Message) bool { return strings.Contains(string(m.Data), "waiting for") })
	h.HandleMessage(c, &Message{Type: TypeCancel, RunID: "A"})
	if !waitRunState(h, "s", "B", "error", time.Second) {
		t.Fatal("dependent waiting for canceled provider shutdown")
	}
	close(stopDraining)
	if !h.WaitSession("s", time.Second) {
		t.Fatal("producer did not exit")
	}
	// A fresh ID can retry the producer, but must never rerun B.
	send("retry", "make")
	if !h.WaitSession("s", 2*time.Second) || attempts.Load() != 2 || reads.Load() != 0 {
		t.Fatal("retry blocked or old dependent executed")
	}
	send("new", "other")
	if !h.WaitSession("s", 4*time.Second) || !waitRunState(h, "s", "new", "completed", time.Second) {
		t.Fatal("planner timeout left an idle queue")
	}
}

// A may finish before the planner has responded about B. The absence of an
// executing run does not make C independent of a still-pending decision.
func TestDependencyIdleWhilePlanning(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mgr.Ensure("owner")
	p := &planningRuntime{stubAgentRuntime: stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()}}
	observed := make(chan []string, 1)
	p.planFn = func(_ context.Context, active []string, next string) (agent.TaskRelationPlan, error) {
		observed <- active
		return agent.TaskRelationPlan{DependsOn: []string{"transform file"}}, nil
	}
	p.chatStreamInputFn = func(_ context.Context, _ string, _ agent.UserTurnInput) (<-chan agent.ChatEvent, error) {
		return nil, errors.New("unexpected execution")
	}
	h := NewAgentHandler(p)
	h.store = newRunStore(t.TempDir())
	// Freeze the interval between the previous completion and the next
	// planner response. Unresumed recovery records must stay private.
	h.runners["owner"] = &sessionRunner{queue: []*queuedRun{
		{id: "held", data: ChatData{Message: "do not send"}, held: true},
		{id: "recovered", data: ChatData{Message: "not resumed"}, awaitResume: true},
		{id: "B", data: ChatData{Message: "transform file"}, planning: true},
	}}
	c := dependencyClient("owner")
	submitDependencyChat(h, c, "C", "read result")
	frame := waitDependencyFrame(t, c, "C", func(m *Message) bool {
		return statusState(m) == "running" || strings.Contains(string(m.Data), "waiting for ")
	})
	if statusState(frame) != "queued" {
		t.Fatal("idle fast path started C during B planning")
	}
	if got := <-observed; !slices.Equal(got, []string{"transform file"}) {
		t.Fatalf("unexpected planner input: %v", got)
	}
	h.HandleMessage(c, &Message{Type: TypeCancel, RunID: "C"})
	if !waitRunState(h, "owner", "C", "cancelled", time.Second) {
		t.Fatal("queued cancellation lost")
	}
}

func TestDependencyCancelledPlanDoesNotExposeLaterWork(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mgr.Ensure("owner")
	p := &planningRuntime{stubAgentRuntime: stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()}}
	var plans int
	p.planFn = func(_ context.Context, active []string, next string) (agent.TaskRelationPlan, error) {
		plans++
		if !slices.Equal(active, []string{"later"}) || next != "new" {
			t.Errorf("unexpected planner input %q -> %q", active, next)
		}
		return agent.TaskRelationPlan{Parallel: true}, nil
	}
	h := NewAgentHandler(p)
	removed := &queuedRun{id: "removed", data: ChatData{Message: "cancelled before planning"}}
	r := &sessionRunner{queue: []*queuedRun{{id: "later-id", data: ChatData{Message: "later"}}}}
	h.runners["owner"] = r
	// This batch member was removed before its turn in planQueuedRuns.
	h.planTaskRelation(context.Background(), "owner", removed)
	if plans != 0 {
		t.Error("called planner for removed request")
	}
	r.rememberFailure(&queuedRun{id: "restored", awaitResume: true, data: ChatData{Message: "not resumed"}}, true)
	h.taskCanRunParallel("owner", "new")
	if !r.failures["restored"].cancelled || r.failures["restored"].text != "" {
		t.Error("lost cancellation or retained unresumed body")
	}
}

func TestDependencyCancelReleasesPendingHandoff(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mgr.Ensure("owner")
	var calls atomic.Int32
	p := &stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()}
	p.chatStreamInputFn = func(_ context.Context, _ string, in agent.UserTurnInput) (<-chan agent.ChatEvent, error) {
		calls.Add(1)
		ch := make(chan agent.ChatEvent, 1)
		ch <- agent.ChatEvent{Type: agent.ChatEventDone, Content: "ok"}
		close(ch)
		return ch, nil
	}
	h := NewAgentHandler(p)
	h.store = newRunStore(t.TempDir())
	// The last active turn finished while the foreground plan was pending.
	q := []*queuedRun{{id: "foreground", planning: true}, {id: "handoff-result", child: true, planned: true, data: ChatData{Message: "report result", Stream: true}}}
	for _, r := range q {
		if _, _, err := h.store.CreateRun(persistedRun{ID: r.id, SessionID: "owner", Message: r.data.Message, State: "queued"}); err != nil {
			t.Fatal(err)
		}
	}
	h.runners["owner"] = &sessionRunner{queue: q}
	h.done["owner"] = make(chan struct{})
	h.CancelSession("owner")
	if !h.WaitSession("owner", 2*time.Second) || calls.Load() != 1 {
		t.Fatalf("handoff calls=%d", calls.Load())
	}
	for id, want := range map[string]string{"foreground": "cancelled", "handoff-result": "completed"} {
		if r, ok, err := h.store.GetRun("owner", id); err != nil || !ok || r.State != want {
			t.Fatalf("%s: got %s, want %s, err=%v", id, r.State, want, err)
		}
	}
}
