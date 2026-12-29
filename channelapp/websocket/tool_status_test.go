package websocket

import (
	"context"
	"testing"
	"time"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-app/appservice"
	"github.com/yurika0211/luckyagent-runtime/session"
	"github.com/yurika0211/luckyagent-runtime/tool"
)

type schemaStreamRuntime struct {
	*stubAgentRuntime
	runID string
}

const syntheticGuardOutput = `Error: {"code":"tool_schema_queued","executed":false}`

func (a *schemaStreamRuntime) ChatWithSessionStreamForSession(_ context.Context, _ *session.Session, _ agent.UserTurnInput, cfg agent.LoopConfig) (<-chan agent.ChatEvent, error) {
	a.runID = cfg.RunID
	ch := make(chan agent.ChatEvent, 10)
	call := func(id string) {
		ch <- agent.ChatEvent{Type: agent.ChatEventToolCall, Name: "file_read", ToolCallID: id, Args: "{}"}
	}
	result := func(id, status, output string) {
		ch <- agent.ChatEvent{Type: agent.ChatEventToolResult, Name: "file_read", ToolCallID: id, ToolStatus: status, Result: output}
	}
	call("original")
	call("other")
	result("other", "error", syntheticGuardOutput)
	result("original", agent.ToolStatusSchemaQueued, syntheticGuardOutput)
	call("fresh")
	result("fresh", "ok", "fixture success")
	call("contradiction")
	result("contradiction", "ok", syntheticGuardOutput)
	ch <- agent.ChatEvent{Type: agent.ChatEventDone, Content: "done"}
	close(ch)
	return ch, nil
}

func TestSchemaQueuedWebSocketRunAndReplay(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sess := mgr.New()
	a := &schemaStreamRuntime{stubAgentRuntime: &stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()}}
	h := NewAgentHandler(a)
	root := t.TempDir()
	h.store = newRunStore(root)
	const runID = "synthetic-schema-run"
	if _, _, err := h.store.CreateRun(persistedRun{SessionID: sess.ID, ID: runID, ParentID: "request", State: "running"}); err != nil {
		t.Fatal(err)
	}
	client := &Client{SessionID: sess.ID, Send: make(chan *Message, 24)}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.streamChatRun(ctx, client, ChatData{Message: "read", Stream: true}, "request", runID); err != nil {
		t.Fatal(err)
	}
	if a.runID != runID {
		t.Fatalf("agent run=%q", a.runID)
	}
	var live []*Message
	for len(client.Send) > 0 {
		live = append(live, <-client.Send)
	}
	replay, err := newRunStore(root).ReplayForReconnectWithError(sess.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, events := range [][]*Message{live, replay} {
		steps := map[string]string{}
		results := map[string]toolResultEventData{}
		for _, msg := range events {
			if msg.RunID != runID || msg.EventID == "" {
				t.Fatalf("missing event identity: %+v", msg)
			}
			switch msg.Type {
			case TypeToolCall:
				var data toolCallEventData
				if err := msg.ParseData(&data); err != nil {
					t.Fatal(err)
				}
				if data.ToolCallID == "" || data.StepID == "" || data.Phase != "start" {
					t.Fatalf("call %+v", data)
				}
				steps[data.ToolCallID] = data.StepID
			case TypeToolResult:
				var data toolResultEventData
				if err := msg.ParseData(&data); err != nil {
					t.Fatal(err)
				}
				if data.StepID == "" || steps[data.ToolCallID] != data.StepID {
					t.Fatalf("mismatched attempt %+v", data)
				}
				results[data.ToolCallID] = data
			}
		}
		if len(results) != 4 || len(steps) != 4 {
			t.Fatalf("call/result counts %d/%d", len(steps), len(results))
		}
		q := results["original"]
		if q.Status != "tool_schema_queued" || q.Success || q.Display != appservice.ToolSchemaQueuedDisplay || q.Output != syntheticGuardOutput || len(q.Attachments) > 0 {
			t.Fatalf("queue %+v", q)
		}
		if r := results["fresh"]; r.Status != "ok" || !r.Success {
			t.Fatalf("retry %+v", r)
		}
		for _, id := range []string{"other", "contradiction"} {
			if r := results[id]; r.Status == q.Status || r.Success || r.Display == q.Display {
				t.Fatalf("forged result %+v", r)
			}
		}
	}
}
