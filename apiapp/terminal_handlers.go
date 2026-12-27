package server

import (
	"net/http"
	"strconv"
	"strings"

	transport "github.com/yurika0211/luckyagent-api"
	toolkit "github.com/yurika0211/luckyagent-tools"
)

const (
	defaultTerminalOutputLimit = 32768
	terminalInputBodyLimit     = 128 << 10
)

type terminalInputRequest struct {
	Input string `json:"input"`
	EOF   bool   `json:"eof"`
}

func (s *Server) registerTerminalRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/terminal/tasks", s.handleTerminalTasks)
	mux.HandleFunc("/api/v1/terminal/tasks/", s.handleTerminalTaskAction)
}

// These routes stay behind protectedHTTPHandler. Only the authenticated
// management client selects a session, never widget or tool arguments.
func (s *Server) terminalSession(w http.ResponseWriter, r *http.Request) (toolkit.TerminalSession, bool) {
	values := r.URL.Query()["session_id"]
	if len(values) != 1 || strings.TrimSpace(values[0]) == "" {
		s.sendError(w, "session_id required", http.StatusBadRequest, "")
		return "", false
	}
	w.Header().Set("Cache-Control", "no-store")
	return toolkit.TerminalSession(values[0]), true
}

func (s *Server) handleTerminalTasks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	session, ok := s.terminalSession(w, r)
	if !ok {
		return
	}
	tasks := session.List()
	for i := range tasks {
		tasks[i].Command = ""
		tasks[i].Workdir = ""
	}
	if tasks == nil {
		tasks = []toolkit.ShellBackgroundTaskSummary{}
	}
	s.sendJSON(w, http.StatusOK, map[string]any{
		"tasks": tasks,
	})
}

func (s *Server) handleTerminalTaskAction(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/v1/terminal/tasks/")
	parts := strings.Split(rest, "/")
	if len(parts) != 2 {
		s.sendError(w, "not found", http.StatusNotFound, "")
		return
	}
	id := strings.TrimSpace(parts[0])
	action := parts[1]
	if id == "" || id == "." || id == ".." {
		s.sendError(w, "invalid task id", http.StatusBadRequest, "")
		return
	}

	switch action {
	case "output":
		if r.Method != http.MethodGet {
			s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
			return
		}
		var offset int64
		if raw := strings.TrimSpace(r.URL.Query().Get("offset")); raw != "" {
			parsed, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || parsed < 0 {
				s.sendError(w, "invalid offset", http.StatusBadRequest, "offset must be a non-negative integer")
				return
			}
			offset = parsed
		}
		limit := defaultTerminalOutputLimit
		if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
			parsed, err := strconv.Atoi(raw)
			if err != nil || parsed <= 0 {
				s.sendError(w, "invalid limit", http.StatusBadRequest, "limit must be a positive integer")
				return
			}
			limit = min(parsed, defaultTerminalOutputLimit)
		}
		session, ok := s.terminalSession(w, r)
		if !ok {
			return
		}
		chunk, err := session.Output(id, offset, limit)
		if err != nil {
			s.sendTerminalError(w, err)
			return
		}
		s.sendJSON(w, http.StatusOK, chunk)

	case "input":
		if r.Method != http.MethodPost {
			s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
			return
		}
		var req terminalInputRequest
		if err := transport.DecodeJSON(w, r, &req, terminalInputBodyLimit); err != nil {
			transport.SendRequestError(w, err)
			return
		}
		if req.Input == "" && !req.EOF {
			s.sendError(w, "input or eof=true is required", http.StatusBadRequest, "")
			return
		}
		session, ok := s.terminalSession(w, r)
		if !ok {
			return
		}
		written, err := session.WriteInput(id, req.Input, req.EOF)
		if err != nil {
			s.sendTerminalError(w, err)
			return
		}
		s.sendJSON(w, http.StatusOK, map[string]any{
			"task_id":       id,
			"bytes_written": written,
			"eof":           req.EOF,
		})

	case "kill":
		if r.Method != http.MethodPost {
			s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
			return
		}
		session, ok := s.terminalSession(w, r)
		if !ok {
			return
		}
		if err := session.Kill(id); err != nil {
			s.sendTerminalError(w, err)
			return
		}
		s.sendJSON(w, http.StatusOK, map[string]any{
			"task_id": id,
			"state":   "killed",
		})

	default:
		s.sendError(w, "not found", http.StatusNotFound, "")
	}
}

func (s *Server) sendTerminalError(w http.ResponseWriter, err error) {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "unknown background terminal task"):
		s.sendError(w, msg, http.StatusNotFound, "")
	case strings.Contains(msg, "not running"), strings.Contains(msg, "closed"):
		s.sendError(w, msg, http.StatusConflict, "")
	case strings.Contains(msg, "exceeds maximum"):
		s.sendError(w, msg, http.StatusBadRequest, "")
	default:
		s.sendError(w, msg, http.StatusInternalServerError, "")
	}
}
