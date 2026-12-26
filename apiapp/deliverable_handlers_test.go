package server

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/provider"
	toolkit "github.com/yurika0211/luckyagent-tools"
)

func TestRemoteDeliverableLinkAuthorizesOnlyItsDownload(t *testing.T) {
	workspace := setupWorkspaceAPIEnv(t)
	src := filepath.Join(workspace, "report.txt")
	if err := os.WriteFile(src, []byte("report-content"), 0o600); err != nil {
		t.Fatal(err)
	}
	entry, err := toolkit.StageDeliverable(src, "shared.txt")
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultServerConfig()
	const apiKey = "test-admin"
	cfg.APIKeys = []string{apiKey}
	s := New(newMinimalTestAgentAt(t, filepath.Dir(workspace)), cfg)
	t.Cleanup(func() { _ = s.Stop() })
	handler := newProtectedConsoleHandler(t, s)

	// The client creates the link using the attachment from history. The
	// display name and the ID without the extension are distinct values.
	result, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	history := s.historyMessages([]provider.Message{
		{Role: "tool", Name: "file_send", Content: string(result)},
		{Role: "assistant", Content: "Ready."},
	})
	stored := filepath.Base(entry.FilePath)
	for _, row := range history {
		if len(row.Attachments) != 1 || row.Attachments[0].FileID != stored || row.Attachments[0].FileName != entry.FileName {
			t.Fatalf("%s attachment = %+v, want %s with id %s", row.Role, row.Attachments, entry.FileName, stored)
		}
	}
	body, err := json.Marshal(deliverableLinkRequest{Deliverable: history[1].Attachments[0].FileID})
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	remote := func(method, path, key string, body []byte, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := newLocalRequest(method, path, body)
		req.Host, req.RemoteAddr = "computer.example", "192.0.2.15:54321"
		if key != "" {
			req.Header.Set("X-API-Key", key)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != want || rec.Header().Get("X-Request-ID") == "" {
			t.Fatalf("%s returned %d, want %d with request ID, body=%s", method, rec.Code, want, rec.Body.String())
		}
		return rec
	}
	type temporaryLink struct {
		ID, URL, Token string
	}
	create := func() temporaryLink {
		t.Helper()
		rec := remote(http.MethodPost, "/api/v1/deliverables/links", apiKey, body, http.StatusCreated)
		var link temporaryLink
		if err := json.Unmarshal(rec.Body.Bytes(), &link); err != nil || link.Token == "" || link.URL != deliverableLinkPrefix+link.Token {
			t.Fatalf("invalid temporary link response: %v", err)
		}
		return link
	}
	link := create()
	var list struct{ Links []deliverableLinkSummary }
	rec := remote(http.MethodGet, "/api/v1/deliverables", apiKey, nil, http.StatusOK)
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil || len(list.Links) != 1 || list.Links[0].Deliverable != stored {
		t.Fatalf("listed links = %+v, want deliverable %s (err=%v)", list.Links, stored, err)
	}
	remote(http.MethodPost, "/api/v1/deliverables/links", "", body, http.StatusUnauthorized)
	remote(http.MethodGet, "/api/v1/deliverables", "", nil, http.StatusUnauthorized)
	remote(http.MethodGet, "/api/v1/deliverables", link.Token, nil, http.StatusForbidden)
	remote(http.MethodDelete, link.URL, "", nil, http.StatusUnauthorized)
	remote(http.MethodDelete, deliverableLinkPrefix+link.ID, "", nil, http.StatusUnauthorized)
	remote(http.MethodHead, link.URL, "", nil, http.StatusUnauthorized)
	remote(http.MethodPost, link.URL, "", nil, http.StatusUnauthorized)
	remote(http.MethodGet, link.URL+"/extra", "", nil, http.StatusUnauthorized)
	remote(http.MethodGet, link.URL+"%2Fextra", "", nil, http.StatusUnauthorized)
	remote(http.MethodGet, fmt.Sprintf("%s%%%02X%s", deliverableLinkPrefix, link.Token[0], link.Token[1:]), "", nil, http.StatusUnauthorized)
	for _, alias := range []string{
		"/api//v1/deliverables/links/" + link.Token,
		"/api/v1/./deliverables/links/" + link.Token,
		"/api/v1/other/../deliverables/links/" + link.Token,
		deliverableLinkPrefix + "/" + link.Token,
		deliverableLinkPrefix + "%2F" + link.Token,
	} {
		remote(http.MethodGet, alias, "", nil, http.StatusUnauthorized)
		remote(http.MethodGet, alias, apiKey, nil, http.StatusBadRequest)
		remote(http.MethodDelete, alias, apiKey, nil, http.StatusBadRequest)
	}
	remote(http.MethodGet, deliverableLinkPrefix+link.ID, "", nil, http.StatusUnauthorized)
	remote(http.MethodGet, deliverableLinkPrefix+strings.Repeat("A", 43), "", nil, http.StatusUnauthorized)
	remote(http.MethodGet, link.URL, "", []byte("{"), http.StatusBadRequest)
	rec = remote(http.MethodGet, link.URL, "", nil, http.StatusOK)
	if rec.Body.String() != "report-content" || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("unexpected shared download: %s, headers %v", rec.Body.String(), rec.Header())
	}
	remote(http.MethodDelete, deliverableLinkPrefix+link.ID, apiKey, nil, http.StatusOK)
	remote(http.MethodGet, link.URL, "", nil, http.StatusGone)
	second := create()
	now := s.deliverableLinks.now
	s.deliverableLinks.now = func() time.Time { return now().Add(24 * time.Hour) }
	remote(http.MethodGet, second.URL, "", nil, http.StatusGone)
	s.deliverableLinks.now = now

	// A later file's display name might happen to match this stored name.
	// Removing the original must never authorize that other file.
	if _, err := toolkit.StageDeliverable(src, stored); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(entry.FilePath); err != nil {
		t.Fatal(err)
	}
	remote(http.MethodGet, second.URL, "", nil, http.StatusNotFound)
	if !strings.Contains(logs.String(), "http request completed") || strings.Contains(logs.String(), link.Token) || strings.Contains(logs.String(), second.Token) {
		t.Fatal("missing request log or leaked download token")
	}
}

func TestDeliverableLinkIdempotencySurvivesConcurrentRequestsAndRestart(t *testing.T) {
	workspace := setupWorkspaceAPIEnv(t)
	home := filepath.Dir(workspace)
	s := New(newMinimalTestAgentAt(t, home), DefaultServerConfig())
	t.Cleanup(func() { _ = s.Stop() })
	handler := newProtectedConsoleHandler(t, s)
	path := writeDeliverableForTest(t, s.agent, "workspace/deliverables/report.txt")
	const key = "6d20df0b-9b69-41d7-a060-d7a430a35d53"
	post := func(keys ...string) *httptest.ResponseRecorder {
		req := newLocalRequest(http.MethodPost, "/api/v1/deliverables/links", []byte(`{"deliverable":"report.txt"}`))
		for _, value := range keys {
			req.Header.Add("Idempotency-Key", value)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	for _, keys := range [][]string{{""}, {"invalid"}, {key, key}} {
		if rec := post(keys...); rec.Code != http.StatusBadRequest {
			t.Fatalf("invalid idempotency header returned %d", rec.Code)
		}
	}

	const attempts = 8
	start := make(chan struct{})
	replies := make(chan *httptest.ResponseRecorder, attempts)
	for i := 0; i < attempts; i++ {
		go func() {
			<-start
			replies <- post(key)
		}()
	}
	close(start)
	var created int
	var link struct{ ID, Token string }
	checkConflict := func(rec *httptest.ResponseRecorder) {
		t.Helper()
		body := rec.Body.String()
		if rec.Code != http.StatusConflict || !strings.Contains(body, "GET /api/v1/deliverables") ||
			strings.Contains(body, "token") || strings.Contains(body, deliverableLinkPrefix) {
			t.Errorf("duplicate request must return a 409 directing the caller to the list, got %d", rec.Code)
		}
	}
	for i := 0; i < attempts; i++ {
		rec := <-replies
		if rec.Code == http.StatusCreated {
			created++
			if err := json.Unmarshal(rec.Body.Bytes(), &link); err != nil || link.Token == "" {
				t.Errorf("missing initial token: %v", err)
			}
		} else {
			checkConflict(rec)
		}
	}
	if created != 1 || len(s.deliverableLinks.list()) != 1 {
		t.Fatalf("created %d links for a single request", created)
	}
	list := httptest.NewRecorder()
	handler.ServeHTTP(list, newLocalRequest(http.MethodGet, "/api/v1/deliverables", nil))
	if list.Code != http.StatusOK || strings.Contains(list.Body.String(), key) || strings.Contains(list.Body.String(), link.Token) {
		t.Fatal("listing exposed the request key or download token")
	}
	reloaded, err := openDeliverableLinkStore(home)
	if err != nil {
		t.Fatal(err)
	}
	s.deliverableLinks = reloaded
	checkConflict(post(strings.ToUpper(key)))
	if revoked, err := reloaded.revoke(link.ID); err != nil || !revoked {
		t.Fatalf("revoke after restart: %v", err)
	}
	checkConflict(post(key))
	for _, keys := range [][]string{{"9f01ec70-8976-45f6-9a1f-766b9c51d324"}, nil, nil} {
		if rec := post(keys...); rec.Code != http.StatusCreated {
			t.Fatalf("independent request returned %d", rec.Code)
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	checkConflict(post(key))
	if len(reloaded.list()) != 4 {
		t.Fatalf("unexpected links after replays: %+v", reloaded.list())
	}
}

func TestRemoteDeliverableLinkSharesTransportLimits(t *testing.T) {
	workspace := setupWorkspaceAPIEnv(t)
	cfg := DefaultServerConfig()
	cfg.RateLimit = 1
	s := New(newMinimalTestAgentAt(t, filepath.Dir(workspace)), cfg)
	t.Cleanup(func() { _ = s.Stop() })
	handler := newProtectedConsoleHandler(t, s)
	stored := "download.txt"
	writeDeliverableForTest(t, s.agent, "workspace/deliverables/"+stored)
	_, token, err := s.deliverableLinks.create(stored, 60, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{http.StatusOK, http.StatusTooManyRequests} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, deliverableLinkPrefix+token, nil)
		handler.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("remote download returned %d, want %d", rec.Code, want)
		}
	}
}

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
