package server

import (
	"net/http"

	"github.com/yurika0211/luckyagent-runtime/session"
)

// An explicit session ID is never silently replaced by a sessionless turn.
func (s *Server) resolveChatSession(w http.ResponseWriter, r *http.Request, sessionID string) (*session.Session, bool) {
	if s.agent == nil || s.agent.Sessions() == nil {
		s.sendError(w, "agent runtime unavailable", http.StatusServiceUnavailable, "")
		return nil, false
	}
	if sessionID != "" {
		if !s.canReadConversation(r, sessionID) {
			s.sendError(w, "session not found", http.StatusNotFound, "")
			return nil, false
		}
		sess, ok := s.agent.Sessions().Get(sessionID)
		if !ok {
			s.sendError(w, "session not found", http.StatusNotFound, "")
			return nil, false
		}
		return sess, true
	}
	return nil, true
}
