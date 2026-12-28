package server

import (
	"context"
	"crypto/rand"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/provider"
	"github.com/yurika0211/luckyagent-runtime/session"
)

// This route is on the ordinary protected mux. No query credentials, origin
// exceptions, model choices, auto-approval or arbitrary URLs on the wire.
func (s *Server) handleVoice(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.RawQuery != "" || r.Header.Get("Origin") != "" {
		http.Error(w, "invalid voice request", http.StatusBadRequest)
		return
	}
	speech, ok := s.callSpeech()
	if !ok {
		http.Error(w, "voice disabled or unconfigured", http.StatusServiceUnavailable)
		return
	}
	s.mu.RLock()
	lifetime := s.gatewayCtx
	s.mu.RUnlock()
	if lifetime == nil {
		http.Error(w, "server stopping", http.StatusServiceUnavailable)
		return
	}
	up := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
	ws, err := up.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer ws.Close()
	ctx, cancel := context.WithCancel(lifetime)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { ws.Close() })
	defer stop()
	ws.SetReadLimit(2048)
	ws.SetReadDeadline(time.Now().Add(8 * time.Second))
	var start struct {
		Type    string
		Version int
		Session string `json:"session_id"`
	}
	reject := func(code string) {
		ws.SetWriteDeadline(time.Now().Add(time.Second))
		ws.WriteJSON(voiceEvent{Type: "fatal", Code: code})
	}
	if ws.ReadJSON(&start) != nil || start.Type != "start" || start.Version != 1 || strings.TrimSpace(start.Session) == "" {
		reject("invalid_start")
		return
	}
	sess, ok := s.agent.Sessions().Get(start.Session)
	if !ok {
		reject("session_missing")
		return
	}
	binding := &voiceBinding{sess, cancel}
	if _, busy := s.voiceSessions.LoadOrStore(sess.ID, binding); busy {
		reject("session_busy")
		return
	}
	defer s.voiceSessions.CompareAndDelete(sess.ID, binding)
	// Register before rechecking: concurrent DELETE either sees this exact
	// binding or has already invalidated the handle. Never bind a reused ID.
	if current, ok := s.agent.Sessions().Get(sess.ID); !ok || current != sess {
		reject("session_missing")
		return
	}
	runVoice(ctx, cancel, ws, speech, s.voiceRunner(sess), func(f voiceFinal) error {
		return saveVoiceCancellation(sess, f)
	})
}

type voiceBinding struct {
	session *session.Session
	cancel  context.CancelFunc
}

// Called only after successful deletion. Cancelling just the Agent run would
// leave a listening or recognizing socket able to send more provider requests.
func (s *Server) cancelDeletedVoice(sess *session.Session) {
	if value, ok := s.voiceSessions.Load(sess.ID); ok {
		b := value.(*voiceBinding)
		if b.session == sess {
			b.cancel()
			s.voiceSessions.CompareAndDelete(sess.ID, b)
		}
	}
}

// Save the same user text the Agent would see, immediately followed by a
// terminal note. A later turn must never interpret an interrupted command as
// outstanding work. This path performs no model, plugin or tool invocation.
func saveVoiceCancellation(sess *session.Session, f voiceFinal) error {
	note := "已取消：通话已结束，等待中的请求未执行。"
	switch f.reason {
	case "superseded_before_dispatch":
		note = "已取消：下一句语音打断了等待中的请求，本轮未执行。"
	case "interrupted_before_dispatch":
		note = "已取消：你停止了等待中的请求，本轮未执行。"
	case "cancelled_before_dispatch":
		note = "已取消：请求在提交前已停止，本轮未执行。"
	case "cancel_timeout":
		note = "已取消：上一轮未能及时结束，本轮未执行。"
	}
	id := "voice-" + rand.Text()
	for _, msg := range []provider.Message{
		{Role: "user", Content: f.text, RunID: id, Status: "cancelled"},
		{Role: "assistant", Content: note, RunID: id, Status: "cancelled"},
	} {
		if err := sess.AddProviderMessageWithError(msg); err != nil {
			return err
		}
	}
	return sess.Save()
}

type voiceTurn func(context.Context, string, func(voiceEvent)) (answer string, cancelledBeforeStart bool)

// Use the same durable session stream as HTTP chat. Consume it through close
// even after cancellation: finish() runs before close(events). Do not send a
// session-wide /stop, including in the pre-first-token race.
func (s *Server) voiceRunner(sess *session.Session) voiceTurn {
	return func(parent context.Context, text string, emit func(voiceEvent)) (string, bool) {
		ctx, cancel, ok := s.tryVoiceRun(parent, sess.ID)
		if !ok {
			if parent.Err() != nil {
				return "", true
			}
			emit(voiceEvent{Type: "error", Code: "session_busy"})
			return "", false
		}
		defer cancel()
		cfg := agent.DefaultLoopConfig()
		agent.ApplyAgentLoopConfig(&cfg, s.agent.Config().Get().Agent)
		cfg.Source = "http"
		cfg.AutoApprove = false
		s.recordBehaviorUserActivity()
		s.metrics.RecordChatRequest()
		events, err := s.agent.ChatWithSessionStreamForSession(ctx, sess, agent.MultimodalUserTurnInput(text, nil), cfg)
		if err != nil {
			if parent.Err() != nil {
				return "", true
			}
			emit(voiceEvent{Type: "error", Code: "agent_failed"})
			return "", false
		}
		var answer string
		var done, failed bool
		for event := range events {
			if ctx.Err() != nil {
				continue
			}
			switch event.Type {
			case agent.ChatEventContent:
				emit(voiceEvent{Type: "delta", Text: event.Content})
			case agent.ChatEventApprovalRequired:
				// Approval options and secret forms stay on the approvals API.
				// Tool-result metadata can repeat a resolved approval without an ID.
				if event.Approval != nil && event.Approval.RequestID != "" {
					emit(voiceEvent{Type: "approval_required"})
				}
			case agent.ChatEventToolCall, agent.ChatEventToolResult, agent.ChatEventCompact:
				emit(voiceEvent{Type: "progress", Code: chatEventTypeString(event.Type)})
			case agent.ChatEventDone:
				answer = event.Content
				done = true
			case agent.ChatEventError:
				failed = true
			}
		}
		if ctx.Err() != nil {
			emit(voiceEvent{Type: "error", Code: "cancelled"})
			return "", false
		}
		if !done || failed {
			emit(voiceEvent{Type: "error", Code: "agent_failed"})
			return "", false
		}
		return strings.TrimSpace(answer), false
	}
}

// Voice may not evict an unrelated running chat. A later normal chat can
// supersede voice under the existing policy. Cleanup compares by identity.
func (s *Server) tryVoiceRun(parent context.Context, id string) (context.Context, context.CancelFunc, bool) {
	s.chatCancelMu.Lock()
	defer s.chatCancelMu.Unlock()
	if s.chatCancels[id] != nil || parent.Err() != nil {
		return nil, nil, false
	}
	ctx, cancel := context.WithCancel(parent)
	entry := &chatCancellation{cancel: cancel}
	if s.chatCancels == nil {
		s.chatCancels = make(map[string]*chatCancellation)
	}
	s.chatCancels[id] = entry
	return ctx, func() {
		cancel()
		s.chatCancelMu.Lock()
		if s.chatCancels[id] == entry {
			delete(s.chatCancels, id)
		}
		s.chatCancelMu.Unlock()
	}, true
}
