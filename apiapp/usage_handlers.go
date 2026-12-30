package server

import (
	"net/http"
	"strings"
	"time"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/metrics"
)

func (s *Server) registerUsageRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/usage/insights", s.handleUsageInsights)
}

func (s *Server) handleUsageInsights(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.sendError(w, "method not allowed", http.StatusMethodNotAllowed, "")
		return
	}
	query := r.URL.Query()
	window := strings.TrimSpace(query.Get("window"))
	if window != "" {
		if err := metrics.ValidateUsageWindow(window); err != nil {
			s.sendError(w, err.Error(), http.StatusBadRequest, "")
			return
		}
	}

	var sincePtr *time.Time
	if rawSince := strings.TrimSpace(query.Get("since")); rawSince != "" {
		parsed, err := time.Parse(time.RFC3339Nano, rawSince)
		if err != nil {
			s.sendError(w, "invalid since timestamp", http.StatusBadRequest, "since must be RFC3339")
			return
		}
		utc := parsed.UTC()
		sincePtr = &utc
	}

	q := metrics.UsageInsightsQuery{
		Window:    window,
		Since:     sincePtr,
		SessionID: strings.TrimSpace(query.Get("session_id")),
		GroupBy:   strings.TrimSpace(query.Get("group_by")),
	}

	var report metrics.UsageInsightsReport
	if s.agent != nil {
		report = s.agent.UsageInsights(q)
	} else {
		var nilAgent *agent.Agent
		report = nilAgent.UsageInsights(q)
	}
	s.sendJSON(w, http.StatusOK, report)
}
