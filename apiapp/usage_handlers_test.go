package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/yurika0211/luckyagent-runtime/metrics"
)

func TestUsageHandlersNilAgentAndWindowValidation(t *testing.T) {
	s := newBareTestServer(t)
	handler := newProtectedConsoleHandler(t, s)

	// Nil agent gracefully returns an empty report.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, newLocalRequest(http.MethodGet, "/api/v1/usage/insights?window=7d&group_by=day", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("nil agent status = %d, body=%s", rec.Code, rec.Body.String())
	}
	var report metrics.UsageInsightsReport
	if err := json.Unmarshal(rec.Body.Bytes(), &report); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if report.Window != "7d" {
		t.Fatalf("window = %q, want 7d", report.Window)
	}

	// Invalid window returns 400.
	badRec := httptest.NewRecorder()
	handler.ServeHTTP(badRec, newLocalRequest(http.MethodGet, "/api/v1/usage/insights?window=invalid_window", nil))
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("invalid window status = %d, want 400", badRec.Code)
	}

	// Wrong method returns 405.
	methodRec := httptest.NewRecorder()
	handler.ServeHTTP(methodRec, newLocalRequest(http.MethodPost, "/api/v1/usage/insights", []byte(`{}`)))
	if methodRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("wrong method status = %d, want 405", methodRec.Code)
	}
}

func TestUsageHandlersWithAgent(t *testing.T) {
	a := newMinimalTestAgent(t)
	s := New(a, DefaultServerConfig())
	t.Cleanup(func() { _ = s.Stop() })
	handler := newProtectedConsoleHandler(t, s)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, newLocalRequest(http.MethodGet, "/api/v1/usage/insights?window=24h&session_id=sess-1&group_by=hour", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("agent usage status = %d, body=%s", rec.Code, rec.Body.String())
	}
	var report metrics.UsageInsightsReport
	if err := json.Unmarshal(rec.Body.Bytes(), &report); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if report.Window != "24h" {
		t.Fatalf("window = %q, want 24h", report.Window)
	}
}
