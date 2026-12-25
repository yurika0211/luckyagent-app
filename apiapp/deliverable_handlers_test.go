package server

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	toolkit "github.com/yurika0211/luckyagent-tools"
)

func TestDeliverableHandlersStageLinksBundleAndSecurity(t *testing.T) {
	workspace := setupWorkspaceAPIEnv(t)
	srcA := filepath.Join(workspace, "report.txt")
	srcB := filepath.Join(workspace, "notes.txt")
	if err := os.WriteFile(srcA, []byte("report-content"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(srcB, []byte("notes-content"), 0o600); err != nil {
		t.Fatal(err)
	}

	a := newMinimalTestAgent(t)
	s := New(a, DefaultServerConfig())
	t.Cleanup(func() { _ = s.Stop() })
	handler := newProtectedConsoleHandler(t, s)

	// 1. Stage two deliverables (with same display name to exercise zip deduplication too).
	stageBodyA, _ := json.Marshal(map[string]any{"path": srcA, "name": "shared.txt"})
	stageRecA := httptest.NewRecorder()
	handler.ServeHTTP(stageRecA, newLocalRequest(http.MethodPost, "/api/v1/deliverables/stage", stageBodyA))
	if stageRecA.Code != http.StatusCreated {
		t.Fatalf("stage A status = %d, body=%s", stageRecA.Code, stageRecA.Body.String())
	}
	var stageRespA struct {
		Deliverable toolkit.DeliverableEntry `json:"deliverable"`
	}
	if err := json.Unmarshal(stageRecA.Body.Bytes(), &stageRespA); err != nil {
		t.Fatalf("decode stage A: %v", err)
	}

	stageBodyB, _ := json.Marshal(map[string]any{"path": srcB, "name": "shared.txt"})
	stageRecB := httptest.NewRecorder()
	handler.ServeHTTP(stageRecB, newLocalRequest(http.MethodPost, "/api/v1/deliverables/stage", stageBodyB))
	if stageRecB.Code != http.StatusCreated {
		t.Fatalf("stage B status = %d, body=%s", stageRecB.Code, stageRecB.Body.String())
	}
	var stageRespB struct {
		Deliverable toolkit.DeliverableEntry `json:"deliverable"`
	}
	if err := json.Unmarshal(stageRecB.Body.Bytes(), &stageRespB); err != nil {
		t.Fatalf("decode stage B: %v", err)
	}

	// 2. Create a temporary link for deliverable A.
	linkBody, _ := json.Marshal(map[string]any{"deliverable": stageRespA.Deliverable.ID, "ttl_seconds": 120})
	linkRec := httptest.NewRecorder()
	handler.ServeHTTP(linkRec, newLocalRequest(http.MethodPost, "/api/v1/deliverables/links", linkBody))
	if linkRec.Code != http.StatusCreated {
		t.Fatalf("create link status = %d, body=%s", linkRec.Code, linkRec.Body.String())
	}
	var linkResp struct {
		ID        string    `json:"id"`
		Token     string    `json:"token"`
		URL       string    `json:"url"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if err := json.Unmarshal(linkRec.Body.Bytes(), &linkResp); err != nil {
		t.Fatalf("decode link: %v", err)
	}
	if linkResp.ID == "" || linkResp.Token == "" || linkResp.URL != "/api/v1/deliverables/links/"+linkResp.Token {
		t.Fatalf("unexpected link response: %+v", linkResp)
	}

	// Verify deliverable_links.json persists hash, never raw token.
	storeFile := filepath.Join(a.Config().HomeDir(), deliverableLinksFileName)
	rawPersisted, err := os.ReadFile(storeFile)
	if err != nil {
		t.Fatalf("read deliverable_links.json: %v", err)
	}
	if strings.Contains(string(rawPersisted), linkResp.Token) {
		t.Fatal("raw token was persisted on disk")
	}

	// 3. List deliverables and verify raw token & token_hash are NOT exposed.
	listRec := httptest.NewRecorder()
	handler.ServeHTTP(listRec, newLocalRequest(http.MethodGet, "/api/v1/deliverables", nil))
	if listRec.Code != http.StatusOK {
		t.Fatalf("list status = %d, body=%s", listRec.Code, listRec.Body.String())
	}
	if strings.Contains(listRec.Body.String(), linkResp.Token) || strings.Contains(listRec.Body.String(), "token_hash") {
		t.Fatalf("GET /api/v1/deliverables exposed token material: %s", listRec.Body.String())
	}

	// 4. Download via temporary link.
	dlRec := httptest.NewRecorder()
	handler.ServeHTTP(dlRec, newLocalRequest(http.MethodGet, linkResp.URL, nil))
	if dlRec.Code != http.StatusOK {
		t.Fatalf("download status = %d, body=%s", dlRec.Code, dlRec.Body.String())
	}
	if dlRec.Body.String() != "report-content" {
		t.Fatalf("downloaded body = %q, want report-content", dlRec.Body.String())
	}
	if got := dlRec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	if got := dlRec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
	}
	if got := dlRec.Header().Get("Content-Disposition"); !strings.Contains(got, "attachment") {
		t.Fatalf("Content-Disposition = %q, want attachment", got)
	}

	// 5. Bundle both deliverables into a zip archive and verify deduplicated entry names.
	bundleBody, _ := json.Marshal(map[string]any{
		"deliverables": []string{stageRespA.Deliverable.ID, stageRespB.Deliverable.ID},
		"bundle_name":  "export.zip",
	})
	bundleRec := httptest.NewRecorder()
	handler.ServeHTTP(bundleRec, newLocalRequest(http.MethodPost, "/api/v1/deliverables/bundle", bundleBody))
	if bundleRec.Code != http.StatusOK {
		t.Fatalf("bundle status = %d, body=%s", bundleRec.Code, bundleRec.Body.String())
	}
	if got := bundleRec.Header().Get("Content-Type"); got != "application/zip" {
		t.Fatalf("bundle Content-Type = %q", got)
	}
	zr, err := zip.NewReader(bytes.NewReader(bundleRec.Body.Bytes()), int64(bundleRec.Body.Len()))
	if err != nil {
		t.Fatalf("open bundle zip: %v", err)
	}
	if len(zr.File) != 2 {
		t.Fatalf("zip entries = %d, want 2", len(zr.File))
	}
	if zr.File[0].Name == zr.File[1].Name {
		t.Fatalf("duplicate zip entry names: %q", zr.File[0].Name)
	}
	rc0, _ := zr.File[0].Open()
	b0, _ := io.ReadAll(rc0)
	_ = rc0.Close()
	if string(b0) != "report-content" {
		t.Fatalf("first zip file = %q", string(b0))
	}

	// 6. Revoke link by ID, then confirm GET fails with 410 Gone.
	revRec := httptest.NewRecorder()
	handler.ServeHTTP(revRec, newLocalRequest(http.MethodDelete, "/api/v1/deliverables/links/"+linkResp.ID, nil))
	if revRec.Code != http.StatusOK {
		t.Fatalf("revoke status = %d, body=%s", revRec.Code, revRec.Body.String())
	}
	revGetRec := httptest.NewRecorder()
	handler.ServeHTTP(revGetRec, newLocalRequest(http.MethodGet, linkResp.URL, nil))
	if revGetRec.Code != http.StatusGone {
		t.Fatalf("revoked download status = %d, want 410", revGetRec.Code)
	}

	// 7. Create another link, advance store clock past expiry, confirm GET fails with 410 Gone, and revoke by raw token.
	linkBody2, _ := json.Marshal(map[string]any{"deliverable": stageRespB.Deliverable.ID})
	linkRec2 := httptest.NewRecorder()
	handler.ServeHTTP(linkRec2, newLocalRequest(http.MethodPost, "/api/v1/deliverables/links", linkBody2))
	if linkRec2.Code != http.StatusCreated {
		t.Fatalf("create link2 status = %d", linkRec2.Code)
	}
	var linkResp2 struct {
		ID    string `json:"id"`
		Token string `json:"token"`
		URL   string `json:"url"`
	}
	_ = json.Unmarshal(linkRec2.Body.Bytes(), &linkResp2)
	s.deliverableLinks.now = func() time.Time { return time.Now().UTC().Add(24 * time.Hour) }

	expRec := httptest.NewRecorder()
	handler.ServeHTTP(expRec, newLocalRequest(http.MethodGet, linkResp2.URL, nil))
	if expRec.Code != http.StatusGone {
		t.Fatalf("expired download status = %d, want 410", expRec.Code)
	}

	revByTokenRec := httptest.NewRecorder()
	handler.ServeHTTP(revByTokenRec, newLocalRequest(http.MethodDelete, "/api/v1/deliverables/links/"+linkResp2.Token, nil))
	if revByTokenRec.Code != http.StatusOK {
		t.Fatalf("revoke by token status = %d", revByTokenRec.Code)
	}

	// 8. Reload link store from disk to verify persistence across restarts.
	reloaded, err := openDeliverableLinkStore(a.Config().HomeDir())
	if err != nil {
		t.Fatalf("reload store: %v", err)
	}
	if len(reloaded.list()) != 2 || !reloaded.list()[0].Revoked || !reloaded.list()[1].Revoked {
		t.Fatalf("unexpected reloaded links: %+v", reloaded.list())
	}
}

func TestDeliverableHandlersValidationAndBounds(t *testing.T) {
	workspace := setupWorkspaceAPIEnv(t)
	outside := filepath.Join(filepath.Dir(workspace), "outside.txt")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	a := newMinimalTestAgent(t)
	s := New(a, DefaultServerConfig())
	t.Cleanup(func() { _ = s.Stop() })
	handler := newProtectedConsoleHandler(t, s)

	tooMany := make([]string, maxDeliverableBundleFiles+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("f-%d.txt", i)
	}
	tooManyBody, _ := json.Marshal(map[string]any{"deliverables": tooMany})

	cases := []struct {
		name   string
		method string
		path   string
		body   []byte
		want   int
	}{
		{"stage outside workspace", http.MethodPost, "/api/v1/deliverables/stage", []byte(`{"path":"../outside.txt"}`), http.StatusForbidden},
		{"link invalid ttl low", http.MethodPost, "/api/v1/deliverables/links", []byte(`{"deliverable":"x","ttl_seconds":10}`), http.StatusBadRequest},
		{"link invalid ttl high", http.MethodPost, "/api/v1/deliverables/links", []byte(`{"deliverable":"x","ttl_seconds":700000}`), http.StatusBadRequest},
		{"link missing deliverable", http.MethodPost, "/api/v1/deliverables/links", []byte(`{"deliverable":"missing.txt"}`), http.StatusNotFound},
		{"unknown link", http.MethodGet, "/api/v1/deliverables/links/nonexistent-token", nil, http.StatusNotFound},
		{"bundle empty", http.MethodPost, "/api/v1/deliverables/bundle", []byte(`{"deliverables":[]}`), http.StatusBadRequest},
		{"bundle too many", http.MethodPost, "/api/v1/deliverables/bundle", tooManyBody, http.StatusBadRequest},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, newLocalRequest(tc.method, tc.path, tc.body))
			if rec.Code != tc.want {
				t.Fatalf("%s: got %d (%s), want %d", tc.name, rec.Code, rec.Body.String(), tc.want)
			}
		})
	}
}
