package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	transport "github.com/yurika0211/luckyagent-api"
	plugins "github.com/yurika0211/luckyagent-plugins"
	"github.com/yurika0211/luckyagent-runtime/credentials"
)

func TestCredentialManagement(t *testing.T) {
	s, _ := pluginCommandTestServer(t)
	ctx := context.Background()
	home := s.agent.Config().HomeDir()
	store, err := credentials.NewStore(home)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	profile := `{"recipe":{"alias":"agenda","service":"calendar","purpose":"events","host":"api.example.com","path":"/v1/list","method":"GET","auth_type":"bearer","scope":"work"},"value":"SYNTHETIC_PRIVATE"}`
	if err = store.ImportHTTP(ctx, "agenda", []byte(profile)); err != nil {
		t.Fatal(err)
	}
	mgr, err := plugins.NewManager(filepath.Join(home, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	doc := `{"name":"demo","version":"1.0.0","credential_requirement":{"kind":"managed_http","service":"calendar","purpose":"events","permission":"http.read_status","field":"access_token","scope":"work"}}`
	if err = os.WriteFile(filepath.Join(root, "plugin.json"), []byte(doc), 0600); err != nil {
		t.Fatal(err)
	}
	item, err := mgr.Install(ctx, root, plugins.InstallOptions{Trust: true})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	s.registerPluginManagementRoutes(mux)
	h := s.protectedHTTPHandler(mux)
	key := ""
	request := func(method, path, body string, want int) string {
		t.Helper()
		r := httptest.NewRequest(method, "http://localhost"+path, strings.NewReader(body))
		r.RemoteAddr = "127.0.0.1:30000"
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("X-API-Key", key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		out := w.Body.String()
		if w.Code != want || strings.Contains(out, "PRIVATE") || strings.Contains(out, "example.com") || strings.Contains(out, "fixture-owner") {
			t.Fatalf("unexpected response to %s %s (%d)", method, path, w.Code)
		}
		return out
	}
	target := bindingPrefix + "demo"
	request("GET", target, "", 403)
	s.config.APIKeys = []string{"fixture-owner", "fixture-other"}
	h = s.protectedHTTPHandler(mux)
	key = "fixture-owner"
	if !strings.Contains(request("GET", target, "", 200), item.Entry.Digest) {
		t.Fatal("binding inspection")
	}
	bind := func(confirm bool, digest, scope string, want int) {
		b, _ := json.Marshal(map[string]any{"confirm": confirm, "credential_id": "agenda", "digest": digest, "scope": scope})
		request("POST", target, string(b), want)
	}
	bind(false, item.Entry.Digest, "work", 409)
	bind(true, "wrong", "work", 409)
	bind(true, item.Entry.Digest, "other", 409)
	bind(true, item.Entry.Digest, "work", 200)
	if !strings.Contains(request("GET", target, "", 200), `"state":"active"`) {
		t.Fatal("inactive slot")
	}
	key = "fixture-other"
	if !strings.Contains(request("GET", target, "", 200), `"state":"unbound"`) {
		t.Fatal("foreign binding visible")
	}
	request("DELETE", target, "", 409)
	key = "fixture-owner"
	bind(true, item.Entry.Digest, "work", 409)
	if err = mgr.Enable("demo", false); err != nil {
		t.Fatal(err)
	}
	request("GET", target, "", 409)
	request("DELETE", target, "", 200)
	if err = mgr.Enable("demo", true); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(request("GET", target, "", 200), `"state":"revoked"`) {
		t.Fatal("lost revocation state")
	}
	if items, err := store.List(ctx); err != nil || len(items) != 1 {
		t.Fatal("unbind changed credential")
	}
	a := credentials.Action{Principal: transport.CredentialBucketKey(key), Session: "instance", Operation: "http", Caller: "http", Credential: "agenda", Scope: "work"}
	if err = store.Remember(ctx, a, "allow_always"); err != nil {
		t.Fatal(err)
	}
	rules, err := store.Rules(ctx)
	if err != nil || len(rules) != 1 || !strings.Contains(request("GET", rulePath, "", 200), rules[0].ID) {
		t.Fatal("missing rule")
	}
	key = "fixture-other"
	if strings.Contains(request("GET", rulePath, "", 200), "agenda") {
		t.Fatal("foreign rule listed")
	}
	request("DELETE", rulePath, `{"id":"`+rules[0].ID+`"}`, 409)
	key = "fixture-owner"
	request("DELETE", rulePath, `{"id":"`+rules[0].ID+`"}`, 200)
	if ok, err := store.RuleDecision(ctx, a); err != nil || ok {
		t.Fatal("rule not revoked")
	}
}

func TestNetEaseMailBindingMetadata(t *testing.T) {
	s, _ := pluginCommandTestServer(t)
	ctx := context.Background()
	home := s.agent.Config().HomeDir()
	store, err := credentials.NewStore(home)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.PutConfirmed(ctx, "mail-fixture", credentials.NetEaseMailKind, credentials.NetEaseMailScope, []byte(`{"account":"sample@163.com","client_code":"TEST123456789012"}`)); err != nil {
		t.Fatal(err)
	}
	mgr, err := plugins.NewManager(filepath.Join(home, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	doc := `{"name":"netease-mail","version":"0.2.0","credential_requirement":{"kind":"managed_mail","service":"netease-mail","purpose":"inbox-read","scope":"netease-mail","field":"client_code","permission":"netease_mail.read"}}`
	if err := os.WriteFile(filepath.Join(root, "plugin.json"), []byte(doc), 0600); err != nil {
		t.Fatal(err)
	}
	item, err := mgr.Install(ctx, root, plugins.InstallOptions{Trust: true})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	s.registerPluginManagementRoutes(mux)
	s.config.APIKeys = []string{"fixture-owner", "fixture-other"}
	h := s.protectedHTTPHandler(mux)
	req := func(method, key, payload string, want int) string {
		t.Helper()
		r := httptest.NewRequest(method, "http://localhost"+bindingPrefix+"netease-mail", strings.NewReader(payload))
		r.RemoteAddr = "127.0.0.1:30000"
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("X-API-Key", key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		body := w.Body.String()
		if w.Code != want || strings.Contains(body, "sample@163.com") || strings.Contains(body, "TEST123456789012") {
			t.Fatal("unexpected result", w.Code)
		}
		return body
	}
	if out := req("GET", "fixture-owner", "", 200); !strings.Contains(out, `"kind":"managed_mail"`) || !strings.Contains(out, `"state":"unbound"`) {
		t.Fatal("incorrect public kind or binding state")
	}
	b, _ := json.Marshal(map[string]any{"confirm": true, "credential_id": "mail-fixture", "digest": item.Entry.Digest, "scope": "netease-mail"})
	req("POST", "fixture-owner", string(b), 200)
	if !strings.Contains(req("GET", "fixture-owner", "", 200), `"bound":true`) {
		t.Fatal("owner binding missing")
	}
	if !strings.Contains(req("GET", "fixture-other", "", 200), `"bound":false`) {
		t.Fatal("foreign binding visible")
	}
	req("DELETE", "fixture-owner", "", 200)
	if !strings.Contains(req("GET", "fixture-owner", "", 200), `"state":"revoked"`) {
		t.Fatal("revocation missing")
	}
}
