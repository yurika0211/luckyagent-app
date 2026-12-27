package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/metrics"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
)

func TestRecommendationListCancelAndRedaction(t *testing.T) {
	store, err := behavior.Open(filepath.Join(t.TempDir(), "synthetic.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cfg := DefaultServerConfig()
	cfg.APIKeys = []string{"fixture"}
	s := &Server{behaviorStore: store, config: cfg}
	mux := http.NewServeMux()
	s.registerProactiveBehaviorRoutes(mux)
	h := s.protectedHTTPHandler(mux)
	get := func(ctx context.Context) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(ctx, "GET", "/api/v1/proactive/recommendations", nil)
		r.Header.Set("X-API-Key", "fixture")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if w := get(ctx); w.Code != http.StatusRequestTimeout || strings.Contains(w.Body.String(), "context canceled") {
		t.Errorf("canceled response %d %s", w.Code, w.Body.String())
	}
	if w := get(t.Context()); w.Code != 200 {
		t.Fatalf("empty %d", w.Code)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if w := get(t.Context()); w.Code != 500 || strings.Contains(w.Body.String(), "database is closed") {
		t.Errorf("closed store response %d %s", w.Code, w.Body.String())
	}
}

type listFixture struct {
	recErr, claimErr error
	recs, claims     int
	cancelOnClaim    func()
}

func (f *listFixture) ListRecommendations(context.Context, string, string) ([]behavior.Recommendation, error) {
	f.recs++
	return []behavior.Recommendation{{RecommendationID: "fake-result"}}, f.recErr
}

func (f *listFixture) ListDeviceClaims(context.Context, string, string) ([]behavior.DeliveryClaim, error) {
	f.claims++
	if f.cancelOnClaim != nil {
		f.cancelOnClaim()
	}
	return nil, f.claimErr
}

func TestRecommendationListReadsThroughPolicy(t *testing.T) {
	cfg := DefaultServerConfig()
	cfg.APIKeys = []string{"fixture"}
	s := &Server{config: cfg, rateLimiter: newRateLimiter(cfg.RateLimit), metrics: metrics.NewMetrics()}
	f := &listFixture{}
	mux := http.NewServeMux()
	mux.HandleFunc(recommendationListPath, func(w http.ResponseWriter, r *http.Request) { s.serveRecommendationList(w, r, f) })
	h := s.protectedHTTPHandler(mux)
	check := func(ctx context.Context, status int, stage, reason string, recs, claims int) {
		t.Helper()
		r := httptest.NewRequestWithContext(ctx, http.MethodGet, recommendationListPath+"?scope_id=private_sample&device_id=fixture_device", nil)
		if status != 401 {
			r.Header.Set("X-API-Key", "fixture")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status || f.recs != recs || f.claims != claims {
			t.Fatalf("status=%d reads=%d/%d want %d reads=%d/%d", w.Code, f.recs, f.claims, status, recs, claims)
		}
		if status != 200 && strings.Contains(w.Body.String(), "private_sample") {
			t.Fatal("response leaked internal detail")
		}
		if status == 200 && !strings.Contains(w.Body.String(), "fake-result") {
			t.Fatal("lost list after recovery")
		}
		if s.recommendationReads.results[listResult{status, stage, reason}].requests != 1 {
			t.Fatalf("missing or repeated result %v", s.recommendationReads.results)
		}
	}
	ctx := t.Context()
	internal := errors.New("private_sample")
	f.recErr = internal
	check(ctx, 401, "auth", "rejected", 0, 0)
	check(ctx, 500, "recommendations", "storage", 1, 0)
	f.recErr = nil
	f.claimErr = internal
	check(ctx, 500, "claims", "storage", 2, 1)
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	f.cancelOnClaim = cancel
	check(canceled, 408, "claims", "canceled", 3, 2)
	f.cancelOnClaim = nil
	f.claimErr = nil
	deadline, stop := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer stop()
	check(deadline, 504, "recommendations", "deadline", 3, 2)
	check(ctx, 200, "complete", "ok", 4, 3)
	rr := httptest.NewRecorder()
	s.handleMetrics(rr, httptest.NewRequest("GET", "/metrics", nil))
	body := rr.Body.String()
	if strings.Count(body, "luckyagent_recommendation_list_requests_total{") != 6 || strings.Count(body, "luckyagent_recommendation_list_duration_seconds_total{") != 6 ||
		!strings.Contains(body, "luckyagent_recommendation_list_recoveries_total 1\n") ||
		strings.Contains(body, "private_sample") || strings.Contains(body, "fixture_device") || strings.Contains(body, "fake-result") {
		t.Fatal("incorrect denominator, recovery count or metric labels")
	}
}
