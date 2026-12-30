//go:build cgo

package server

import (
	"context"
	"fmt"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mattn/go-sqlite3"
)

func TestRecommendationListRetryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		busy := fmt.Errorf("fixture: %w", sqlite3.Error{Code: sqlite3.ErrBusy})
		o := &listObservation{}
		calls := 0
		read := func() (int, error) {
			calls++
			if calls == 2 {
				return 1, nil
			}
			return 0, busy
		}
		if v, err := readRecommendationStage(t.Context(), o, "recommendations", read); err != nil || v != 1 || o.retried != "recommendations" || calls != 2 {
			t.Fatalf("transient busy failed %d %v %d", v, err, calls)
		}
		if _, err := readRecommendationStage(t.Context(), o, "claims", read); err != busy || calls != 3 {
			t.Fatal("repeated retry after budget exhausted")
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		if _, err := readRecommendationStage(ctx, &listObservation{}, "claims", read); err != context.DeadlineExceeded || calls != 4 {
			t.Fatal("retry outlived request")
		}
		if _, err := readRecommendationStage(t.Context(), &listObservation{}, "claims", func() (int, error) { time.Sleep(time.Second); return read() }); err != busy || calls != 5 {
			t.Fatal("repeated driver's busy wait")
		}
	})
}

type busyClaimsFixture struct {
	listFixture
	busyUntil int
}

func (f *busyClaimsFixture) ListDeviceClaims(context.Context, string, string) ([]behavior.DeliveryClaim, error) {
	f.claims++
	if f.claims <= f.busyUntil {
		return nil, sqlite3.Error{Code: sqlite3.ErrBusy}
	}
	return []behavior.DeliveryClaim{{State: behavior.ClaimStateAcked}}, nil
}

func TestRecommendationListBusyAtClaims(t *testing.T) {
	cfg := DefaultServerConfig()
	cfg.APIKeys = []string{"fixture"}
	s := &Server{config: cfg, rateLimiter: newRateLimiter(cfg.RateLimit)}
	f := &busyClaimsFixture{busyUntil: 3}
	h := s.protectedHTTPHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.serveRecommendationList(w, r, f) }))
	for i, want := range []int{503, 200} {
		r := httptest.NewRequest("GET", recommendationListPath, nil)
		r.Header.Set("X-API-Key", "fixture")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want || f.recs != i+1 || f.claims != 2*(i+1) {
			t.Fatalf("status=%d reads=%d/%d", w.Code, f.recs, f.claims)
		}
	}
	m := &s.recommendationReads
	if m.retries["claims"] != 2 || m.recoveries != 1 || m.results[listResult{503, "claims", "busy"}].requests != 1 || m.results[listResult{200, "complete", "ok"}].requests != 1 {
		t.Fatal("retry/recovery counters do not match terminal responses")
	}
}
