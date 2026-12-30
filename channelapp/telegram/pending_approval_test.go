package telegram

import (
	"context"
	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/gateway"
	"github.com/yurika0211/luckyagent-runtime/tool"
	"testing"
)

type recordingTextResolver struct {
	chatRuntime
	observed []string
	accept   bool
}

func (c *recordingTextResolver) ResolvePendingText(id, text string) (tool.PendingApproval, bool, error) {
	c.observed = append(c.observed, id)
	return tool.PendingApproval{}, c.accept, nil
}
func TestTelegramRuntimeForwardsResolver(t *testing.T) {
	a := &agent.Agent{}
	r, ok := NewRuntime(a).(textResolver)
	if !ok {
		t.Fatal("NewRuntime drops resolver")
	}
	if _, ok, err := r.ResolvePendingText("", "yes"); ok || err != nil {
		t.Fatal("empty session forwarded")
	}
}
func TestTelegramApprovalScope(t *testing.T) {
	for _, thread := range []string{"", "42"} {
		msg := &gateway.Message{ThreadID: thread, Text: "yes"}
		msg.Chat.ID = "chat"
		msg.Sender.ID = "initiator"
		scope := telegramConversationScope(msg)
		chat := &recordingTextResolver{accept: true}
		h := &Handler{chat: chat, sessions: map[string]string{"chat": "parent", scope: "target"}}
		ctx, task := h.beginChatTask(scope, context.Background(), msg)
		try := func(m *gateway.Message, want bool) {
			t.Helper()
			got, e := h.tryResolvePendingApproval(ctx, m)
			if e != nil || got != want {
				t.Fatalf("thread=%s got=%t error=%v", thread, got, e)
			}
		}
		try(msg, false)
		h.rememberPrompt(msg, "target", "req", "approval")
		other := *msg
		other.Sender.ID = "other"
		try(&other, false)
		other = *msg
		other.ThreadID = "99"
		try(&other, false)
		if thread != "" {
			other.ThreadID = ""
			try(&other, false)
		}
		h.setSessionID(scope, "")
		try(msg, false)
		h.setSessionID(scope, "new")
		try(msg, false)
		h.setSessionID(scope, "target")
		if len(chat.observed) != 0 {
			t.Fatal(chat.observed)
		}
		chat.accept = false
		try(msg, false)
		chat.accept = true
		try(msg, true)
		try(msg, false)
		if len(chat.observed) != 2 || chat.observed[0] != "target" || chat.observed[1] != "target" {
			t.Fatal(chat.observed)
		}
		h.rememberPrompt(msg, "target", "req2", "approval")
		h.finishChatTask(scope, task)
		try(msg, false)
	}
}
func TestTelegramPromptRejectsWrongRequestOrOrdinaryText(t *testing.T) {
	a := agentProviderAdapter{inner: &agent.Agent{}}
	p := &pendingPrompt{id: "right", kind: "approval"}
	for _, text := range []string{"yes other", "yes right extra", "a question"} {
		if _, handled, err := a.resolvePrompt(context.Background(), p, text); handled || err != nil {
			t.Fatal(text, handled, err)
		}
	}
	// A zero Agent has no live gate. The exact ID should reach it and report
	// the stale request instead of falling back to an ordinary chat.
	if _, handled, err := a.resolvePrompt(context.Background(), p, "yes right"); !handled || err == nil {
		t.Fatal(handled, err)
	}
}
