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

func (s *Server) handleTerminalTasks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	tasks := toolkit.ShellBackgroundList()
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
			limit = parsed
		}
		chunk, err := toolkit.ShellBackgroundOutput(id, offset, limit)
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
		written, err := toolkit.ShellBackgroundWriteInput(id, req.Input, req.EOF)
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
		if err := toolkit.ShellBackgroundKill(id); err != nil {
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
