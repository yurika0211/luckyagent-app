package server

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/yurika0211/luckyagent-runtime/logger"
)

const (
	defaultLogsLimit = 200
	maxLogsLimit     = 2000
)

func (s *Server) registerLogRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/logs", s.handleLogs)
	mux.HandleFunc("/api/v1/logs/export", s.handleLogsExport)
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	query := r.URL.Query()
	var afterSeq uint64
	if raw := strings.TrimSpace(query.Get("after_seq")); raw != "" {
		parsed, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			s.sendError(w, "invalid after_seq", http.StatusBadRequest, "after_seq must be an unsigned integer")
			return
		}
		afterSeq = parsed
	}
	limit := defaultLogsLimit
	if raw := strings.TrimSpace(query.Get("limit")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			s.sendError(w, "invalid limit", http.StatusBadRequest, "limit must be a positive integer")
			return
		}
		if parsed > maxLogsLimit {
			parsed = maxLogsLimit
		}
		limit = parsed
	}

	entries, latestSeq := logger.QueryLogs(logger.LogQuery{
		Level:     strings.TrimSpace(query.Get("level")),
		Component: strings.TrimSpace(query.Get("component")),
		Contains:  strings.TrimSpace(query.Get("q")),
		AfterSeq:  afterSeq,
		Limit:     limit,
	})
	if entries == nil {
		entries = []logger.LogEntry{}
	}
	count, capacity, ringSeq := logger.RingStats()
	if ringSeq > latestSeq {
		latestSeq = ringSeq
	}
	s.sendJSON(w, http.StatusOK, map[string]any{
		"entries":    entries,
		"latest_seq": latestSeq,
		"count":      count,
		"capacity":   capacity,
	})
}

func (s *Server) handleLogsExport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	query := r.URL.Query()
	format := strings.ToLower(strings.TrimSpace(query.Get("format")))
	if format == "" {
		format = "ndjson"
	}
	if format != "ndjson" && format != "json" {
		s.sendError(w, "unsupported log export format", http.StatusBadRequest, "format must be ndjson or json")
		return
	}

	data, err := logger.ExportLogs(logger.LogQuery{
		Level:     strings.TrimSpace(query.Get("level")),
		Component: strings.TrimSpace(query.Get("component")),
		Contains:  strings.TrimSpace(query.Get("q")),
	}, format)
	if err != nil {
		s.sendError(w, "export logs failed", http.StatusInternalServerError, err.Error())
		return
	}

	contentType := "application/x-ndjson; charset=utf-8"
	filename := "luckyagent-logs.ndjson"
	if format == "json" {
		contentType = "application/json; charset=utf-8"
		filename = "luckyagent-logs.json"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Disposition", `attachment; filename="`+filename+`"`)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}
