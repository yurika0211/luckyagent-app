package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/yurika0211/luckyagent-runtime/logger"
)

func TestLogHandlersQueryAndExport(t *testing.T) {
	logger.InitLogger(logger.Config{Level: "debug", Format: "text", Output: "stderr"})
	logger.Info("console log query marker", "component", "console_test", "api_key", "sk-secret-value-12345")
	logger.Error("console log error marker", "component", "gateway", "detail", "upstream_502")

	s := newBareTestServer(t)
	handler := newProtectedConsoleHandler(t, s)

	// Query with filter and verify secret redaction.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, newLocalRequest(http.MethodGet, "/api/v1/logs?component=console_test&q=marker&limit=50", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("logs status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "sk-secret-value-12345") {
		t.Fatalf("raw secret leaked in /api/v1/logs response: %s", rec.Body.String())
	}
	var listResp struct {
		Entries   []logger.LogEntry `json:"entries"`
		LatestSeq uint64            `json:"latest_seq"`
		Count     int               `json:"count"`
		Capacity  int               `json:"capacity"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode logs: %v", err)
	}
	if len(listResp.Entries) == 0 || listResp.Capacity <= 0 || listResp.Count <= 0 || listResp.LatestSeq == 0 {
		t.Fatalf("unexpected logs payload: %+v", listResp)
	}

	// Incremental query using after_seq excludes already-seen entries.
	recAfter := httptest.NewRecorder()
	handler.ServeHTTP(recAfter, newLocalRequest(http.MethodGet, "/api/v1/logs?after_seq=999999999", nil))
	if recAfter.Code != http.StatusOK {
		t.Fatalf("after_seq status = %d", recAfter.Code)
	}
	var afterResp struct {
		Entries []logger.LogEntry `json:"entries"`
	}
	if err := json.Unmarshal(recAfter.Body.Bytes(), &afterResp); err != nil {
		t.Fatalf("decode after_seq: %v", err)
	}
	if len(afterResp.Entries) != 0 {
		t.Fatalf("expected 0 entries after high seq, got %d", len(afterResp.Entries))
	}

	// Export NDJSON.
	ndjsonRec := httptest.NewRecorder()
	handler.ServeHTTP(ndjsonRec, newLocalRequest(http.MethodGet, "/api/v1/logs/export?format=ndjson&component=gateway&level=error", nil))
	if ndjsonRec.Code != http.StatusOK {
		t.Fatalf("export ndjson status = %d, body=%s", ndjsonRec.Code, ndjsonRec.Body.String())
	}
	if got := ndjsonRec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
	}
	if got := ndjsonRec.Header().Get("Content-Disposition"); !strings.Contains(got, "attachment") {
		t.Fatalf("Content-Disposition = %q, want attachment", got)
	}
	if !strings.Contains(ndjsonRec.Body.String(), "console log error marker") {
		t.Fatalf("expected error marker in export: %s", ndjsonRec.Body.String())
	}

	// Export JSON.
	jsonRec := httptest.NewRecorder()
	handler.ServeHTTP(jsonRec, newLocalRequest(http.MethodGet, "/api/v1/logs/export?format=json&component=console_test", nil))
	if jsonRec.Code != http.StatusOK {
		t.Fatalf("export json status = %d", jsonRec.Code)
	}
	var exported []logger.LogEntry
	if err := json.Unmarshal(jsonRec.Body.Bytes(), &exported); err != nil {
		t.Fatalf("decode json export: %v", err)
	}
	if len(exported) == 0 {
		t.Fatal("expected exported json entries")
	}
	if strings.Contains(jsonRec.Body.String(), "sk-secret-value-12345") {
		t.Fatalf("secret leaked in export: %s", jsonRec.Body.String())
	}
}

func TestLogHandlersValidationAndMethods(t *testing.T) {
	s := newBareTestServer(t)
	handler := newProtectedConsoleHandler(t, s)

	cases := []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodPost, "/api/v1/logs", http.StatusMethodNotAllowed},
		{http.MethodPost, "/api/v1/logs/export", http.StatusMethodNotAllowed},
		{http.MethodGet, "/api/v1/logs?after_seq=-1", http.StatusBadRequest},
		{http.MethodGet, "/api/v1/logs?limit=0", http.StatusBadRequest},
		{http.MethodGet, "/api/v1/logs/export?format=yaml", http.StatusBadRequest},
	}
	for _, tc := range cases {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, newLocalRequest(tc.method, tc.path, nil))
		if rec.Code != tc.want {
			t.Fatalf("%s %s: got %d (%s), want %d", tc.method, tc.path, rec.Code, rec.Body.String(), tc.want)
		}
	}
}
