package telegram

import (
	"context"
	"github.com/yurika0211/luckyagent-runtime/gateway"
	"github.com/yurika0211/luckyagent-runtime/tool"
	"github.com/yurika0211/luckyagent-tools/hitl"
	"strings"
)

type textResolver interface {
	ResolvePendingText(string, string) (tool.PendingApproval, bool, error)
}

// Keep the optional capability across the adapter boundary. Empty sessions
// have administrative meaning in the underlying gate.
func (a agentProviderAdapter) ResolvePendingText(sessionID, text string) (tool.PendingApproval, bool, error) {
	if strings.TrimSpace(sessionID) == "" || a.inner == nil {
		return tool.PendingApproval{}, false, nil
	}
	return a.inner.ResolvePendingText(sessionID, text)
}

// A binding lives only as long as the chat task that emitted the prompt.
// A user, topic or request ID supplied by a later message cannot create one.
type pendingPrompt struct{ session, sender, id, kind string }

func (h *Handler) rememberPrompt(msg *gateway.Message, session, requestID, kind string) {
	if msg == nil || strings.TrimSpace(session) == "" || strings.TrimSpace(requestID) == "" || strings.TrimSpace(msg.Sender.ID) == "" {
		return
	}
	scope := telegramConversationScope(msg)
	h.mu.Lock()
	defer h.mu.Unlock()
	task := h.tasks[scope]
	if task != nil && task.source == msg && h.sessions[scope] == session {
		task.prompt = &pendingPrompt{session: session, sender: msg.Sender.ID, id: requestID, kind: kind}
	}
}

// Use the emitted request ID for the production runtime. A session-only
// lookup could resolve a different request if the original just expired.
func (a agentProviderAdapter) resolvePrompt(ctx context.Context, p *pendingPrompt, text string) (tool.PendingApproval, bool, error) {
	decision, input, ok := hitl.InterpretReply(p.kind, text)
	if !ok {
		return tool.PendingApproval{}, false, nil
	}
	if decision != "submit" {
		parts := strings.Fields(text)
		if len(parts) > 1 && (len(parts) != 2 || parts[1] != p.id) {
			return tool.PendingApproval{}, false, nil
		}
	}
	out, err := a.inner.RespondApprovalWithInput(ctx, "runtime", p.id, decision, input)
	return out, true, err
}

func (h *Handler) tryResolvePendingApproval(ctx context.Context, msg *gateway.Message) (bool, error) {
	if h == nil || msg == nil || strings.TrimSpace(msg.Chat.ID) == "" || strings.TrimSpace(msg.Sender.ID) == "" || strings.TrimSpace(msg.Text) == "" || len(msg.Attachments) > 0 {
		return false, nil
	}
	resolver, ok := h.chatService().(textResolver)
	if !ok || resolver == nil {
		return false, nil
	}
	scope := telegramConversationScope(msg)
	h.mu.Lock()
	task := h.tasks[scope]
	if task == nil || task.prompt == nil || task.prompt.sender != msg.Sender.ID || task.prompt.session != h.sessions[scope] || strings.TrimSpace(task.prompt.session) == "" {
		h.mu.Unlock()
		return false, nil
	}
	// Claim once. Do not hold the handler lock across a potentially blocking
	// runtime call. A non-reply may return its slot only to this same task.
	prompt := task.prompt
	task.prompt = nil
	h.mu.Unlock()
	var resolved tool.PendingApproval
	var handled bool
	var err error
	if direct, ok := resolver.(agentProviderAdapter); ok {
		resolved, handled, err = direct.resolvePrompt(ctx, prompt, msg.Text)
	} else {
		resolved, handled, err = resolver.ResolvePendingText(prompt.session, msg.Text)
	}
	if !handled {
		h.mu.Lock()
		if h.tasks[scope] == task && task.prompt == nil && h.sessions[scope] == prompt.session {
			task.prompt = prompt
		}
		h.mu.Unlock()
		return false, nil
	}
	if err != nil {
		return true, h.sendLuckyNotice(ctx, msg, "没能处理这次确认："+err.Error())
	}
	return true, h.sendLuckyNotice(ctx, msg, "已收到："+resolved.Summary)
}
