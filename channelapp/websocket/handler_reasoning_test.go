package websocket

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/session"
	"github.com/yurika0211/luckyagent-runtime/tool"
)

func TestWebSocketReasoningDeltaPreservesWhitespaceRoundAndReplayIDs(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sess := mgr.New()
	runID := "run-reasoning-delta"

	h := NewAgentHandler(&stubAgentRuntime{
		sessions: mgr,
		tools:    tool.NewRegistry(),
		chatStreamSess: func(context.Context, string, string) (<-chan agent.ChatEvent, error) {
			ch := make(chan agent.ChatEvent, 8)
			ch <- agent.ChatEvent{Type: agent.ChatEventReasoningContent, Content: "Plan", Round: 1}
			ch <- agent.ChatEvent{Type: agent.ChatEventReasoningContent, Content: " step 1", Round: 1}
			ch <- agent.ChatEvent{Type: agent.ChatEventReasoningContent, Content: "\n\n- check", Round: 0}
			ch <- agent.ChatEvent{Type: agent.ChatEventReasoningContent, Content: "哈哈", Round: 1}
			ch <- agent.ChatEvent{Type: agent.ChatEventReasoningContent, Content: "哈哈", Round: 1}
			ch <- agent.ChatEvent{Type: agent.ChatEventContent, Content: "最终回复。"}
			ch <- agent.ChatEvent{Type: agent.ChatEventDone, Content: "最终回复。"}
			close(ch)
			return ch, nil
		},
	})

	if _, _, err := h.store.CreateRun(persistedRun{
		SessionID: sess.ID,
		ID:        runID,
		ParentID:  "parent-1",
		State:     "running",
	}); err != nil {
		t.Fatalf("CreateRun() error = %v", err)
	}

	client := &Client{SessionID: sess.ID, Send: make(chan *Message, 32)}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := h.streamChatRun(ctx, client, ChatData{Message: "go", Stream: true}, "parent-1", runID); err != nil {
		t.Fatalf("streamChatRun() error = %v", err)
	}

	var liveContents []string
	var liveEventIDs []string
	seenIDs := make(map[string]struct{})
	for len(client.Send) > 0 {
		msg := <-client.Send
		if msg.Type != TypeReasoning {
			continue
		}
		var data ReasoningData
		if err := msg.ParseData(&data); err != nil {
			t.Fatalf("ParseData error = %v", err)
		}
		if data.Stage != "content" {
			continue
		}
		if data.Round != 1 {
			t.Fatalf("reasoning Round = %d, want 1", data.Round)
		}
		if msg.EventID == "" {
			t.Fatal("expected non-empty EventID on reasoning frame")
		}
		if _, dup := seenIDs[msg.EventID]; dup {
			t.Fatalf("duplicate EventID %q on live reasoning frame", msg.EventID)
		}
		seenIDs[msg.EventID] = struct{}{}
		liveEventIDs = append(liveEventIDs, msg.EventID)
		liveContents = append(liveContents, data.Content)
	}

	wantContents := []string{"Plan", " step 1", "\n\n- check", "哈哈", "哈哈"}
	if !reflect.DeepEqual(liveContents, wantContents) {
		t.Fatalf("live reasoning deltas = %#v, want %#v", liveContents, wantContents)
	}
	if strings.Join(liveContents, "") != "Plan step 1\n\n- check哈哈哈哈" {
		t.Fatalf("joined live reasoning = %q", strings.Join(liveContents, ""))
	}

	replayEvents, replayErr := h.store.ReplayForReconnectWithError(sess.ID, "")
	if replayErr != nil {
		t.Fatalf("ReplayForReconnectWithError() error = %v", replayErr)
	}
	var replayContents []string
	var replayEventIDs []string
	for _, ev := range replayEvents {
		if ev.Type != TypeReasoning {
			continue
		}
		var data ReasoningData
		if err := ev.ParseData(&data); err != nil {
			t.Fatalf("replay ParseData error = %v", err)
		}
		if data.Stage != "content" {
			continue
		}
		replayContents = append(replayContents, data.Content)
		replayEventIDs = append(replayEventIDs, ev.EventID)
	}
	if !reflect.DeepEqual(replayContents, wantContents) {
		t.Fatalf("replayed reasoning deltas = %#v, want %#v", replayContents, wantContents)
	}
	if !reflect.DeepEqual(replayEventIDs, liveEventIDs) {
		t.Fatalf("replayed event IDs = %#v, want %#v", replayEventIDs, liveEventIDs)
	}
}
