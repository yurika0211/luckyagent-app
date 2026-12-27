package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

const recommendationListPath = "/api/v1/proactive/recommendations"

type listObservationKey struct{}
type listObservation struct {
	stage, reason string
	retried       string
}

func (o *listObservation) set(stage, reason string) { o.stage, o.reason = stage, reason }

func listObservationFor(r *http.Request) *listObservation {
	if o, ok := r.Context().Value(listObservationKey{}).(*listObservation); ok {
		return o
	}
	return &listObservation{}
}

// SQLite already waits up to 5s. Only retry an immediate SQLITE_BUSY once
// across the entire GET. Never repeat a completed read or a mutating operation.
func readRecommendationStage[T any](ctx context.Context, obs *listObservation, stage string, read func() (T, error)) (T, error) {
	obs.set(stage, "internal")
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	started := time.Now()
	v, err := read()
	if obs.retried == "" && isRecommendationBusy(err) && time.Since(started) < 50*time.Millisecond {
		timer := time.NewTimer(10 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-timer.C:
		}
		if ctx.Err() == nil {
			obs.retried = stage
			v, err = read()
		}
	}
	// Drivers can return an interrupted query, partial rows or even nil at
	// cancellation. The request's terminal state takes precedence.
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	return v, err
}

func (s *Server) sendListReadError(w http.ResponseWriter, o *listObservation, err error, message string) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, context.Canceled):
		status, o.reason = http.StatusRequestTimeout, "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		status, o.reason = http.StatusGatewayTimeout, "deadline"
	case isRecommendationBusy(err):
		status, o.reason = http.StatusServiceUnavailable, "busy"
	default:
		o.reason = "storage"
	}
	s.sendError(w, message, status, "")
}

type listResponse struct {
	http.ResponseWriter
	status int
}

func (w *listResponse) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *listResponse) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

// Outside authentication and admission so rejected GETs count towards the
// denominator too. Keep all other routes' writers (including WS) untouched.
func (s *Server) observeRecommendationList(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != recommendationListPath {
			next.ServeHTTP(w, r)
			return
		}
		started := time.Now()
		o := &listObservation{stage: "transport", reason: "rejected"}
		rec := &listResponse{ResponseWriter: w}
		next.ServeHTTP(rec, r.WithContext(context.WithValue(r.Context(), listObservationKey{}, o)))
		switch rec.status {
		case http.StatusUnauthorized, http.StatusForbidden:
			o.set("auth", "rejected")
		case http.StatusTooManyRequests:
			o.set("admission", "limited")
		case 0:
			rec.status = http.StatusOK
		}
		s.recommendationReads.record(rec.status, *o, time.Since(started))
	})
}

type listResult struct {
	status        int
	stage, reason string
}
type listCounts struct {
	requests uint64
	elapsed  time.Duration
}
type recommendationReadMetrics struct {
	mu         sync.Mutex
	results    map[listResult]listCounts
	failed     bool
	recoveries uint64
	retries    map[string]uint64
}

func (m *recommendationReadMetrics) record(status int, o listObservation, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.results == nil {
		m.results = make(map[listResult]listCounts)
	}
	key := listResult{status, o.stage, o.reason}
	counts := m.results[key]
	counts.requests++
	counts.elapsed += d
	m.results[key] = counts
	if o.retried != "" {
		if m.retries == nil {
			m.retries = make(map[string]uint64)
		}
		m.retries[o.retried]++
	}
	if o.reason == "storage" || o.reason == "busy" || o.reason == "unavailable" {
		m.failed = true
	}
	if status == http.StatusOK && m.failed {
		m.recoveries++
		m.failed = false
	}
}

// All labels come from bounded server-side categories. No request data or
// driver strings are included. Count completed requests, not read attempts.
func (m *recommendationReadMetrics) prometheus() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.results) == 0 {
		return ""
	}
	var lines []string
	for k, c := range m.results {
		labels := fmt.Sprintf("status=%q,stage=%q,reason=%q", fmt.Sprint(k.status), k.stage, k.reason)
		lines = append(lines, fmt.Sprintf("luckyagent_recommendation_list_requests_total{%s} %d\nluckyagent_recommendation_list_duration_seconds_total{%s} %f\n", labels, c.requests, labels, c.elapsed.Seconds()))
	}
	for _, stage := range []string{"recommendations", "claims"} {
		lines = append(lines, fmt.Sprintf("luckyagent_recommendation_list_retries_total{stage=%q} %d\n", stage, m.retries[stage]))
	}
	sort.Strings(lines)
	return fmt.Sprintf("\nluckyagent_recommendation_list_recoveries_total %d\n", m.recoveries) + strings.Join(lines, "")
}
