package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/yurika0211/luckyagent-tools/toolbin"
)

func TestToolDownloadHandlersInventoryInstallAndDelete(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)

	s := newBareTestServer(t)
	handler := newProtectedConsoleHandler(t, s)

	// 1. Real Inventory works offline.
	invRec := httptest.NewRecorder()
	handler.ServeHTTP(invRec, newLocalRequest(http.MethodGet, "/api/v1/tools/downloads", nil))
	if invRec.Code != http.StatusOK {
		t.Fatalf("inventory status = %d, body=%s", invRec.Code, invRec.Body.String())
	}
	var invResp struct {
		Tools []toolbin.ManagedToolStatus `json:"tools"`
	}
	if err := json.Unmarshal(invRec.Body.Bytes(), &invResp); err != nil {
		t.Fatalf("decode inventory: %v", err)
	}
	if len(invResp.Tools) == 0 {
		t.Fatal("expected non-empty managed tool inventory")
	}

	// 2. Stub install/clean to test handler behavior without network access.
	origInstall := toolbinInstallFunc
	origClean := toolbinCleanFunc
	t.Cleanup(func() {
		toolbinInstallFunc = origInstall
		toolbinCleanFunc = origClean
	})

	toolbinInstallFunc = func(_ context.Context, name string) (toolbin.ManagedToolStatus, error) {
		if name == "unknown-tool" {
			return toolbin.ManagedToolStatus{}, errors.New(`tool "unknown-tool" is not in the managed allowlist`)
		}
		return toolbin.ManagedToolStatus{
			Name:      name,
			Installed: true,
			Supported: true,
		}, nil
	}
	toolbinCleanFunc = func(name string) error {
		if name == "unknown-tool" {
			return errors.New(`tool "unknown-tool" is not in the managed allowlist`)
		}
		return nil
	}

	// Install valid tool.
	installRec := httptest.NewRecorder()
	handler.ServeHTTP(installRec, newLocalRequest(http.MethodPost, "/api/v1/tools/downloads/install", []byte(`{"name":"ripgrep"}`)))
	if installRec.Code != http.StatusOK {
		t.Fatalf("install status = %d, body=%s", installRec.Code, installRec.Body.String())
	}
	var installResp struct {
		Tool toolbin.ManagedToolStatus `json:"tool"`
	}
	if err := json.Unmarshal(installRec.Body.Bytes(), &installResp); err != nil {
		t.Fatalf("decode install: %v", err)
	}
	if installResp.Tool.Name != "ripgrep" || !installResp.Tool.Installed {
		t.Fatalf("unexpected install resp: %+v", installResp)
	}

	// Install unknown tool -> 400.
	badInstallRec := httptest.NewRecorder()
	handler.ServeHTTP(badInstallRec, newLocalRequest(http.MethodPost, "/api/v1/tools/downloads/install", []byte(`{"name":"unknown-tool"}`)))
	if badInstallRec.Code != http.StatusBadRequest {
		t.Fatalf("unknown install status = %d, want 400", badInstallRec.Code)
	}

	// Delete valid tool -> 200.
	delRec := httptest.NewRecorder()
	handler.ServeHTTP(delRec, newLocalRequest(http.MethodDelete, "/api/v1/tools/downloads/ripgrep", nil))
	if delRec.Code != http.StatusOK {
		t.Fatalf("delete status = %d, body=%s", delRec.Code, delRec.Body.String())
	}

	// Delete unknown tool -> 404.
	badDelRec := httptest.NewRecorder()
	handler.ServeHTTP(badDelRec, newLocalRequest(http.MethodDelete, "/api/v1/tools/downloads/unknown-tool", nil))
	if badDelRec.Code != http.StatusNotFound {
		t.Fatalf("unknown delete status = %d, want 404", badDelRec.Code)
	}
}

func TestToolDownloadHandlersValidationAndMethods(t *testing.T) {
	s := newBareTestServer(t)
	handler := newProtectedConsoleHandler(t, s)

	cases := []struct {
		method string
		path   string
		body   []byte
		want   int
	}{
		{http.MethodPost, "/api/v1/tools/downloads", []byte(`{}`), http.StatusMethodNotAllowed},
		{http.MethodGet, "/api/v1/tools/downloads/install", nil, http.StatusMethodNotAllowed},
		{http.MethodGet, "/api/v1/tools/downloads/ripgrep", nil, http.StatusMethodNotAllowed},
		{http.MethodPost, "/api/v1/tools/downloads/install", []byte(`{"name":""}`), http.StatusBadRequest},
		{http.MethodDelete, "/api/v1/tools/downloads/%20", nil, http.StatusBadRequest},
	}
	for _, tc := range cases {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, newLocalRequest(tc.method, tc.path, tc.body))
		if rec.Code != tc.want {
			t.Fatalf("%s %s: got %d (%s), want %d", tc.method, tc.path, rec.Code, rec.Body.String(), tc.want)
		}
	}

	// Direct call verifies dotdot guard even when ServeMux isn't normalizing paths.
	dotRec := httptest.NewRecorder()
	s.handleToolDownloadByName(dotRec, newLocalRequest(http.MethodDelete, "/api/v1/tools/downloads/..", nil))
	if dotRec.Code != http.StatusBadRequest {
		t.Fatalf("direct DELETE ..: got %d (%s), want 400", dotRec.Code, dotRec.Body.String())
	}
}
