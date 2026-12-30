package server

import (
	"errors"
	"net/http"
	"os"
	"strconv"
	"strings"

	transport "github.com/yurika0211/luckyagent-api"
	toolkit "github.com/yurika0211/luckyagent-tools"
)

const (
	defaultWorkspaceFilesLimit = 200
	defaultWorkspaceFileLines  = 200
)

type workspaceLockRequest struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

func (s *Server) registerWorkspaceRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/workspace/files", s.handleWorkspaceFiles)
	mux.HandleFunc("/api/v1/workspace/file", s.handleWorkspaceFile)
	mux.HandleFunc("/api/v1/workspace/locks", s.handleWorkspaceLocks)
}

func (s *Server) handleWorkspaceFiles(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	query := r.URL.Query()
	relPath := strings.TrimSpace(query.Get("path"))

	recursive := false
	if raw := strings.TrimSpace(query.Get("recursive")); raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			s.sendError(w, "invalid recursive flag", http.StatusBadRequest, "recursive must be a boolean")
			return
		}
		recursive = parsed
	}

	limit := defaultWorkspaceFilesLimit
	if raw := strings.TrimSpace(query.Get("limit")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			s.sendError(w, "invalid limit", http.StatusBadRequest, "limit must be a positive integer")
			return
		}
		limit = parsed
	}

	entries, truncated, err := toolkit.ListWorkspaceEntries(relPath, recursive, limit)
	if err != nil {
		s.sendWorkspaceError(w, err)
		return
	}
	if entries == nil {
		entries = []toolkit.WorkspaceEntry{}
	}
	displayPath := relPath
	if displayPath == "" {
		displayPath = "."
	}
	s.sendJSON(w, http.StatusOK, map[string]any{
		"root":      toolkit.SandboxWorkspaceDir(),
		"path":      displayPath,
		"entries":   entries,
		"truncated": truncated,
	})
}

func (s *Server) handleWorkspaceFile(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	query := r.URL.Query()
	relPath := strings.TrimSpace(query.Get("path"))
	if relPath == "" {
		s.sendError(w, "path is required", http.StatusBadRequest, "")
		return
	}

	startLine := 1
	if raw := strings.TrimSpace(query.Get("start_line")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			s.sendError(w, "invalid start_line", http.StatusBadRequest, "start_line must be a positive integer")
			return
		}
		startLine = parsed
	}

	maxLines := defaultWorkspaceFileLines
	if raw := strings.TrimSpace(query.Get("max_lines")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			s.sendError(w, "invalid max_lines", http.StatusBadRequest, "max_lines must be a positive integer")
			return
		}
		maxLines = parsed
	}

	preview, err := toolkit.ReadWorkspaceFilePreview(relPath, startLine, maxLines, 0)
	if err != nil {
		s.sendWorkspaceError(w, err)
		return
	}
	s.sendJSON(w, http.StatusOK, preview)
}

func (s *Server) handleWorkspaceLocks(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		locks, err := toolkit.ListWorkspaceLocks()
		if err != nil {
			s.sendWorkspaceError(w, err)
			return
		}
		if locks == nil {
			locks = []toolkit.WorkspaceLock{}
		}
		s.sendJSON(w, http.StatusOK, map[string]any{
			"locks": locks,
		})

	case http.MethodPost:
		var req workspaceLockRequest
		if err := transport.DecodeJSON(w, r, &req, 64<<10); err != nil {
			transport.SendRequestError(w, err)
			return
		}
		if strings.TrimSpace(req.Path) == "" {
			s.sendError(w, "path is required", http.StatusBadRequest, "")
			return
		}
		lock, err := toolkit.AddWorkspaceLock(req.Path, req.Reason, "api")
		if err != nil {
			s.sendWorkspaceError(w, err)
			return
		}
		s.sendJSON(w, http.StatusOK, lock)

	case http.MethodDelete:
		lockPath := strings.TrimSpace(r.URL.Query().Get("path"))
		if lockPath == "" {
			s.sendError(w, "path is required", http.StatusBadRequest, "")
			return
		}
		if err := toolkit.RemoveWorkspaceLock(lockPath); err != nil {
			s.sendWorkspaceError(w, err)
			return
		}
		s.sendJSON(w, http.StatusOK, map[string]any{
			"removed": true,
			"path":    lockPath,
		})

	default:
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
	}
}

func (s *Server) sendWorkspaceError(w http.ResponseWriter, err error) {
	msg := err.Error()
	lower := strings.ToLower(msg)
	switch {
	case strings.Contains(lower, "access denied"):
		s.sendError(w, msg, http.StatusForbidden, "")
	case errors.Is(err, os.ErrNotExist), strings.Contains(lower, "no such file"), strings.Contains(lower, "cannot find the file"):
		s.sendError(w, msg, http.StatusNotFound, "")
	case strings.Contains(lower, "not a directory"),
		strings.Contains(lower, "is a directory"),
		strings.Contains(lower, "not a regular file"),
		strings.Contains(lower, "invalid"),
		strings.Contains(lower, "required"):
		s.sendError(w, msg, http.StatusBadRequest, "")
	default:
		s.sendError(w, msg, http.StatusInternalServerError, "")
	}
}
