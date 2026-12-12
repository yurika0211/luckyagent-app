package websocket

import (
	"context"
	"strings"
	"time"

	"github.com/yurika0211/luckyagent-runtime/provider"
)

// Multiple reconnect requests for a client share one replay without retaining
// a permanent map entry for every client that has ever connected.
func (h *AgentHandler) lockClientReplay(client *Client) func() {
	h.mu.Lock()
	if h.replays == nil {
		h.replays = make(map[*Client]*clientReplayLock)
	}
	lock := h.replays[client]
	if lock == nil {
		lock = &clientReplayLock{}
		h.replays[client] = lock
	}
	lock.users++
	h.mu.Unlock()
	lock.mu.Lock()
	return func() {
		lock.mu.Unlock()
		h.mu.Lock()
		lock.users--
		if lock.users == 0 {
			delete(h.replays, client)
		}
		h.mu.Unlock()
	}
}

func (h *AgentHandler) sendChatError(client *Client, parentID, code, message string) {
	msg, _ := NewMessage(TypeError, client.SessionID, ErrorData{Code: code, Message: message})
	msg.ParentID = parentID
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.SendReliable(ctx, msg); err != nil {
		client.Close()
	}
}

// Retrying an accepted request reuses its durable outcome and never enqueues
// another execution, even when the original queued acknowledgment was lost.
func (h *AgentHandler) replayAcceptedRun(client *Client, run persistedRun) {
	unlock := h.lockClientReplay(client)
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.BeginReplay(); err != nil {
		client.Close()
		return
	}
	delivered := make(map[string]bool)
	defer func() {
		if err := client.EndReplay(ctx, delivered); err != nil {
			client.Close()
		}
	}()
	events, err := h.store.ReplayWithError(client.SessionID, "")
	if err != nil {
		h.sendChatError(client, run.ParentID, "RECOVERY_FAILED", "could not load durable session events")
		return
	}
	terminal := false
	for _, event := range events {
		if event.RunID != run.ID {
			continue
		}
		if err := client.SendReliable(ctx, replayed(event)); err != nil {
			client.Close()
			return
		}
		if event.Type == TypeStreamEnd || event.Type == TypeError {
			terminal = true
		}
		if event.EventID != "" {
			delivered[event.EventID] = true
		} else if event.ID != "" {
			delivered[event.ID] = true
		}
	}
	if !terminal {
		if !h.replayDurableAssistant(ctx, client, run, delivered) {
			return
		}
	}
	if current, ok, err := h.store.GetRun(client.SessionID, run.ID); err == nil && ok {
		run = current
	} else if err != nil {
		h.sendChatError(client, run.ParentID, "RECOVERY_FAILED", "could not load durable run state")
		return
	}
	if terminal {
		return
	}
	events, err = h.store.ReplayWithError(client.SessionID, "")
	if err != nil {
		h.sendChatError(client, run.ParentID, "RECOVERY_FAILED", "could not load durable session events")
		return
	}
	for _, event := range events {
		if event.RunID != run.ID {
			continue
		}
		if event.Type == TypeStreamEnd || event.Type == TypeError {
			terminal = true
			break
		}
	}
	if terminal {
		return
	}
	status, _ := NewMessage(TypeStatus, client.SessionID, StatusData{State: run.State, Message: "request already accepted"})
	status.RunID = run.ID
	status.ParentID = run.ParentID
	// Persist before send so a later reconnect can resume from this event_id.
	// Clearing the ids would make the frame undeliverable on the next replay.
	if err := h.store.AppendEvent(client.SessionID, run.ID, status); err != nil {
		h.sendChatError(client, run.ParentID, "RECOVERY_FAILED", "could not persist accepted-run status")
		return
	}
	if err := client.SendReliable(ctx, withReplay(status)); err != nil {
		client.Close()
	}
	if status.EventID != "" {
		delivered[status.EventID] = true
	} else if status.ID != "" {
		delivered[status.ID] = true
	}
}

// replayDurableAssistant sends the assistant result already stored on the
// session when this run finished without a stream_end or error in the journal.
// It does not invent a result that was never written.
func (h *AgentHandler) replayDurableAssistant(ctx context.Context, client *Client, run persistedRun, delivered map[string]bool) bool {
	if !runTerminal(run.State) || h.agent == nil || h.agent.Sessions() == nil {
		return true
	}
	sess, ok := h.agent.Sessions().Get(client.SessionID)
	if !ok || sess == nil {
		return true
	}
	messages, err := sess.GetMessagesWithError()
	if err != nil {
		h.sendChatError(client, run.ParentID, "RECOVERY_FAILED", "could not load durable assistant result")
		return false
	}
	var assistant *provider.Message
	for i := len(messages) - 1; i >= 0; i-- {
		msg := messages[i]
		if msg.Role != "assistant" || strings.TrimSpace(msg.Content) == "" {
			continue
		}
		if msg.RunID != "" && msg.RunID != run.ID {
			continue
		}
		assistant = &messages[i]
		break
	}
	if assistant == nil {
		return true
	}
	end, _ := NewMessage(TypeStreamEnd, client.SessionID, StreamEndData{
		FullResponse: assistant.Content,
		CreatedAt:    assistant.CreatedAt,
		Usage:        provider.ToTurnTokenUsage(assistant.Usage),
	})
	end.RunID = run.ID
	end.ParentID = run.ParentID
	if err := h.store.AppendEvent(client.SessionID, run.ID, end); err != nil {
		h.sendChatError(client, run.ParentID, "RECOVERY_FAILED", "could not persist assistant result")
		return false
	}
	if err := client.SendReliable(ctx, end); err != nil {
		client.Close()
		return false
	}
	if end.EventID != "" {
		delivered[end.EventID] = true
	} else if end.ID != "" {
		delivered[end.ID] = true
	}
	return true
}

func runTerminal(state string) bool {
	switch state {
	case "completed", "cancelled", "error", "interrupted":
		return true
	default:
		return false
	}
}
