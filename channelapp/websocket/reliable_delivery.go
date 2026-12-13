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
	if current, ok, err := h.store.GetRun(client.SessionID, run.ID); err == nil && ok {
		run = current
	} else if err != nil {
		h.sendChatError(client, run.ParentID, "RECOVERY_FAILED", "could not load durable run state")
		return
	}
	if terminal {
		return
	}
	h.settleReplay(ctx, client, run, delivered)
}

// lockRunReplay single-flights the persisted replay frames of one run across
// clients, so concurrent retries cannot journal two terminal events for it.
func (h *AgentHandler) lockRunReplay(sessionID, runID string) func() {
	key := sessionID + "\x00" + runID
	h.mu.Lock()
	if h.runReplays == nil {
		h.runReplays = make(map[string]*clientReplayLock)
	}
	lock := h.runReplays[key]
	if lock == nil {
		lock = &clientReplayLock{}
		h.runReplays[key] = lock
	}
	lock.users++
	h.mu.Unlock()
	lock.mu.Lock()
	return func() {
		lock.mu.Unlock()
		h.mu.Lock()
		lock.users--
		if lock.users == 0 {
			delete(h.runReplays, key)
		}
		h.mu.Unlock()
	}
}

// Replay frames are persisted once per run under a fixed event id, so a retry
// that races another one, or a later reconnect, sees the same frame instead of
// a second copy with a different id.
func acceptedReplayEventID(runID string) string { return "replay-accepted-" + runID }
func terminalReplayEventID(runID string) string { return "replay-terminal-" + runID }

// settleReplay finishes a retry whose journal has no terminal frame yet. A
// terminal run gets exactly one stored terminal frame; a live run gets exactly
// one stored "request already accepted" status.
func (h *AgentHandler) settleReplay(ctx context.Context, client *Client, run persistedRun, delivered map[string]bool) {
	unlock := h.lockRunReplay(client.SessionID, run.ID)
	events, err := h.store.ReplayWithError(client.SessionID, "")
	if err != nil {
		unlock()
		h.sendChatError(client, run.ParentID, "RECOVERY_FAILED", "could not load durable session events")
		return
	}
	var runEvents []*Message
	terminal, accepted := false, false
	for _, event := range events {
		if event.RunID != run.ID {
			continue
		}
		runEvents = append(runEvents, event)
		switch {
		case event.Type == TypeStreamEnd || event.Type == TypeError:
			terminal = true
		case event.Type == TypeStatus && run.State == "cancelled" && statusState(event) == "cancelled":
			terminal = true
		}
		if event.EventID == acceptedReplayEventID(run.ID) {
			accepted = true
		}
	}
	var stored *Message
	switch {
	case terminal:
	case runTerminal(run.State):
		stored, err = h.terminalReplayFrame(client, run)
	case !accepted:
		stored, _ = NewMessage(TypeStatus, client.SessionID, StatusData{State: run.State, Message: "request already accepted"})
		stored.ID, stored.EventID = acceptedReplayEventID(run.ID), acceptedReplayEventID(run.ID)
		stored.RunID, stored.ParentID = run.ID, run.ParentID
	}
	if err == nil && stored != nil {
		// Persist before send so a later reconnect can resume from this event_id.
		err = h.store.AppendEvent(client.SessionID, run.ID, stored)
	}
	unlock()
	if err != nil {
		h.sendChatError(client, run.ParentID, "RECOVERY_FAILED", "could not persist replay result")
		return
	}
	// Frames another retry stored after this client's first pass arrive here.
	for _, event := range runEvents {
		if delivered[event.EventID] || (event.EventID == "" && delivered[event.ID]) {
			continue
		}
		if !h.sendReplayFrame(ctx, client, replayed(event), delivered) {
			return
		}
	}
	if stored != nil {
		h.sendReplayFrame(ctx, client, withReplay(stored), delivered)
	}
}

func (h *AgentHandler) sendReplayFrame(ctx context.Context, client *Client, msg *Message, delivered map[string]bool) bool {
	if err := client.SendReliable(ctx, msg); err != nil {
		client.Close()
		return false
	}
	if msg.EventID != "" {
		delivered[msg.EventID] = true
	} else if msg.ID != "" {
		delivered[msg.ID] = true
	}
	return true
}

func statusState(event *Message) string {
	var data StatusData
	if event == nil || event.ParseData(&data) != nil {
		return ""
	}
	return data.State
}

// terminalReplayFrame builds the one terminal frame for a finished run whose
// journal never recorded one. An answer is used only when the session stored it
// tagged with this run's id: untagged assistant rows cannot be attributed to a
// run and belong to whichever turn happened to precede them. Without a tagged
// answer the run's recorded state decides what is reported.
func (h *AgentHandler) terminalReplayFrame(client *Client, run persistedRun) (*Message, error) {
	var frame *Message
	switch run.State {
	case "completed":
		assistant, err := h.runAssistantResult(client.SessionID, run.ID)
		if err != nil {
			return nil, err
		}
		if assistant != nil {
			frame, _ = NewMessage(TypeStreamEnd, client.SessionID, StreamEndData{
				FullResponse: assistant.Content,
				CreatedAt:    assistant.CreatedAt,
				Usage:        provider.ToTurnTokenUsage(assistant.Usage),
			})
		} else {
			frame, _ = NewMessage(TypeError, client.SessionID, ErrorData{Code: "RESULT_UNAVAILABLE", Message: "the run finished but its result was not recorded"})
		}
	case "cancelled":
		frame = terminalStatus(client.SessionID, run.ParentID, run.ID, "cancelled")
	case "interrupted":
		frame, _ = NewMessage(TypeError, client.SessionID, ErrorData{Code: "RUN_INTERRUPTED", Message: "run was interrupted before it finished"})
	default:
		frame, _ = NewMessage(TypeError, client.SessionID, ErrorData{Code: "RUN_FAILED", Message: "run failed"})
	}
	frame.ID, frame.EventID = terminalReplayEventID(run.ID), terminalReplayEventID(run.ID)
	frame.RunID, frame.ParentID = run.ID, run.ParentID
	return frame, nil
}

// runAssistantResult returns the newest assistant message stored with this
// run's id, or nil.
func (h *AgentHandler) runAssistantResult(sessionID, runID string) (*provider.Message, error) {
	if h.agent == nil || h.agent.Sessions() == nil {
		return nil, nil
	}
	sess, ok := h.agent.Sessions().Get(sessionID)
	if !ok || sess == nil {
		return nil, nil
	}
	messages, err := sess.GetMessagesWithError()
	if err != nil {
		return nil, err
	}
	for i := len(messages) - 1; i >= 0; i-- {
		msg := messages[i]
		if msg.Role == "assistant" && msg.RunID == runID && strings.TrimSpace(msg.Content) != "" {
			return &messages[i], nil
		}
	}
	return nil, nil
}

func runTerminal(state string) bool {
	switch state {
	case "completed", "cancelled", "error", "interrupted":
		return true
	default:
		return false
	}
}
