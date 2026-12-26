package server

import (
	"net/http"
	"strings"

	transport "github.com/yurika0211/luckyagent-api"
	"github.com/yurika0211/luckyagent-tools/toolbin"
)

var (
	toolbinInventoryFunc = toolbin.Inventory
	toolbinInstallFunc   = toolbin.Install
	toolbinCleanFunc     = toolbin.Clean
)

type toolDownloadInstallRequest struct {
	Name string `json:"name"`
}

func (s *Server) registerToolDownloadRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/tools/downloads", s.handleToolDownloads)
	mux.HandleFunc("/api/v1/tools/downloads/install", s.handleToolDownloadInstall)
	mux.HandleFunc("/api/v1/tools/downloads/", s.handleToolDownloadByName)
}

func (s *Server) handleToolDownloads(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	tools, err := toolbinInventoryFunc()
	if err != nil {
		s.sendError(w, "list tool downloads failed", http.StatusInternalServerError, err.Error())
		return
	}
	if tools == nil {
		tools = []toolbin.ManagedToolStatus{}
	}
	s.sendJSON(w, http.StatusOK, map[string]any{
		"tools": tools,
	})
}

func (s *Server) handleToolDownloadInstall(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	var req toolDownloadInstallRequest
	if err := transport.DecodeJSON(w, r, &req, 16<<10); err != nil {
		transport.SendRequestError(w, err)
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		s.sendError(w, "tool name is required", http.StatusBadRequest, "")
		return
	}
	status, err := toolbinInstallFunc(r.Context(), name)
	if err != nil {
		s.sendToolDownloadError(w, err, false)
		return
	}
	s.sendJSON(w, http.StatusOK, map[string]any{
		"tool": status,
	})
}

func (s *Server) handleToolDownloadByName(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	name := strings.TrimSpace(strings.TrimPrefix(r.URL.Path, "/api/v1/tools/downloads/"))
	if name == "" || strings.Contains(name, "/") || name == "." || name == ".." {
		s.sendError(w, "invalid tool name", http.StatusBadRequest, "")
		return
	}
	if err := toolbinCleanFunc(name); err != nil {
		s.sendToolDownloadError(w, err, true)
		return
	}
	s.sendJSON(w, http.StatusOK, map[string]any{
		"removed": true,
		"name":    name,
	})
}

func (s *Server) sendToolDownloadError(w http.ResponseWriter, err error, deleteOp bool) {
	msg := err.Error()
	lower := strings.ToLower(msg)
	switch {
	case strings.Contains(lower, "not in the managed allowlist"):
		if deleteOp {
			s.sendError(w, msg, http.StatusNotFound, "")
		} else {
			s.sendError(w, msg, http.StatusBadRequest, "")
		}
	case strings.Contains(lower, "has no target for platform"), strings.Contains(lower, "invalid"):
		s.sendError(w, msg, http.StatusBadRequest, "")
	case strings.Contains(lower, "download "), strings.Contains(lower, "unexpected http status"), strings.Contains(lower, "sha256 mismatch"):
		s.sendError(w, msg, http.StatusBadGateway, "")
	default:
		s.sendError(w, msg, http.StatusInternalServerError, "")
	}
}
