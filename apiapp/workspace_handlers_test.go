package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	toolkit "github.com/yurika0211/luckyagent-tools"
)

func setupWorkspaceAPIEnv(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	locksPath := filepath.Join(home, ".luckyagent", "workspace_locks.json")
	toolkit.SetWorkspaceLocksPathForTest(locksPath)
	t.Cleanup(func() { toolkit.SetWorkspaceLocksPathForTest("") })

	workspace := filepath.Join(home, ".luckyagent", "workspace")
	if err := os.MkdirAll(workspace, 0o700); err != nil {
		t.Fatalf("mkdir workspace: %v", err)
	}
	return workspace
}

func TestWorkspaceHandlersBrowsePreviewAndLocks(t *testing.T) {
	workspace := setupWorkspaceAPIEnv(t)
	subDir := filepath.Join(workspace, "notes")
	if err := os.MkdirAll(subDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sampleFile := filepath.Join(subDir, "todo.txt")
	if err := os.WriteFile(sampleFile, []byte("line1\nline2\nline3\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	s := newBareTestServer(t)
	handler := newProtectedConsoleHandler(t, s)

	// 1. Add lock via POST /api/v1/workspace/locks.
	lockBody, _ := json.Marshal(map[string]any{"path": "notes", "reason": "freeze"})
	lockRec := httptest.NewRecorder()
	handler.ServeHTTP(lockRec, newLocalRequest(http.MethodPost, "/api/v1/workspace/locks", lockBody))
	if lockRec.Code != http.StatusOK {
		t.Fatalf("add lock status = %d, body=%s", lockRec.Code, lockRec.Body.String())
	}
	var addedLock toolkit.WorkspaceLock
	if err := json.Unmarshal(lockRec.Body.Bytes(), &addedLock); err != nil {
		t.Fatalf("decode lock: %v", err)
	}
	if addedLock.Path != "notes" || addedLock.Reason != "freeze" {
		t.Fatalf("unexpected lock: %+v", addedLock)
	}

	// 2. List locks via GET /api/v1/workspace/locks.
	locksRec := httptest.NewRecorder()
	handler.ServeHTTP(locksRec, newLocalRequest(http.MethodGet, "/api/v1/workspace/locks", nil))
	if locksRec.Code != http.StatusOK {
		t.Fatalf("list locks status = %d", locksRec.Code)
	}
	var locksResp struct {
		Locks []toolkit.WorkspaceLock `json:"locks"`
	}
	if err := json.Unmarshal(locksRec.Body.Bytes(), &locksResp); err != nil {
		t.Fatalf("decode locks: %v", err)
	}
	if len(locksResp.Locks) != 1 || locksResp.Locks[0].Path != "notes" {
		t.Fatalf("unexpected locks list: %+v", locksResp)
	}

	// 3. List workspace files recursively.
	filesRec := httptest.NewRecorder()
	handler.ServeHTTP(filesRec, newLocalRequest(http.MethodGet, "/api/v1/workspace/files?recursive=true&limit=50", nil))
	if filesRec.Code != http.StatusOK {
		t.Fatalf("list files status = %d, body=%s", filesRec.Code, filesRec.Body.String())
	}
	var filesResp struct {
		Root      string                   `json:"root"`
		Path      string                   `json:"path"`
		Entries   []toolkit.WorkspaceEntry `json:"entries"`
		Truncated bool                     `json:"truncated"`
	}
	if err := json.Unmarshal(filesRec.Body.Bytes(), &filesResp); err != nil {
		t.Fatalf("decode files: %v", err)
	}
	if filesResp.Root == "" || len(filesResp.Entries) < 2 {
		t.Fatalf("unexpected files response: %+v", filesResp)
	}

	// 4. Preview file slice via GET /api/v1/workspace/file.
	previewRec := httptest.NewRecorder()
	handler.ServeHTTP(previewRec, newLocalRequest(http.MethodGet, "/api/v1/workspace/file?path=notes/todo.txt&start_line=2&max_lines=1", nil))
	if previewRec.Code != http.StatusOK {
		t.Fatalf("preview status = %d, body=%s", previewRec.Code, previewRec.Body.String())
	}
	var preview toolkit.WorkspaceFilePreview
	if err := json.Unmarshal(previewRec.Body.Bytes(), &preview); err != nil {
		t.Fatalf("decode preview: %v", err)
	}
	if preview.Content != "line2\n" || !preview.Locked || preview.LockReason != "freeze" {
		t.Fatalf("unexpected preview: %+v", preview)
	}

	// 5. Traversal outside workspace is rejected with 403.
	escapeRec := httptest.NewRecorder()
	handler.ServeHTTP(escapeRec, newLocalRequest(http.MethodGet, "/api/v1/workspace/file?path=../secret.txt", nil))
	if escapeRec.Code != http.StatusForbidden {
		t.Fatalf("traversal status = %d, want 403 (%s)", escapeRec.Code, escapeRec.Body.String())
	}

	// 6. Remove lock via DELETE /api/v1/workspace/locks?path=notes.
	delRec := httptest.NewRecorder()
	handler.ServeHTTP(delRec, newLocalRequest(http.MethodDelete, "/api/v1/workspace/locks?path=notes", nil))
	if delRec.Code != http.StatusOK {
		t.Fatalf("delete lock status = %d, body=%s", delRec.Code, delRec.Body.String())
	}
	locksAfter, _ := toolkit.ListWorkspaceLocks()
	if len(locksAfter) != 0 {
		t.Fatalf("expected 0 locks after delete, got %+v", locksAfter)
	}
}

func TestWorkspaceHandlersValidationAndErrors(t *testing.T) {
	setupWorkspaceAPIEnv(t)
	s := newBareTestServer(t)
	handler := newProtectedConsoleHandler(t, s)

	cases := []struct {
		method string
		path   string
		body   []byte
		want   int
	}{
		{http.MethodPost, "/api/v1/workspace/files", []byte(`{}`), http.StatusMethodNotAllowed},
		{http.MethodPost, "/api/v1/workspace/file", []byte(`{}`), http.StatusMethodNotAllowed},
		{http.MethodPut, "/api/v1/workspace/locks", []byte(`{}`), http.StatusMethodNotAllowed},
		{http.MethodGet, "/api/v1/workspace/files?recursive=notabool", nil, http.StatusBadRequest},
		{http.MethodGet, "/api/v1/workspace/files?limit=0", nil, http.StatusBadRequest},
		{http.MethodGet, "/api/v1/workspace/file", nil, http.StatusBadRequest},
		{http.MethodGet, "/api/v1/workspace/file?path=missing.txt", nil, http.StatusNotFound},
		{http.MethodPost, "/api/v1/workspace/locks", []byte(`{"path":""}`), http.StatusBadRequest},
		{http.MethodDelete, "/api/v1/workspace/locks", nil, http.StatusBadRequest},
	}
	for _, tc := range cases {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, newLocalRequest(tc.method, tc.path, tc.body))
		if rec.Code != tc.want {
			t.Fatalf("%s %s: got %d (%s), want %d", tc.method, tc.path, rec.Code, rec.Body.String(), tc.want)
		}
	}
}
