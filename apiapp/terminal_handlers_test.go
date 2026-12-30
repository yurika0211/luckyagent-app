package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/provider"
	"github.com/yurika0211/luckyagent-runtime/session"
	"github.com/yurika0211/luckyagent-runtime/tool"
	toolkit "github.com/yurika0211/luckyagent-tools"
	"github.com/yurika0211/luckyagent-tools/sandbox"
)

type stubTestProvider struct{}

func (stubTestProvider) Name() string { return "stub" }
func (stubTestProvider) Chat(context.Context, []provider.Message) (*provider.Response, error) {
	return &provider.Response{}, nil
}
func (stubTestProvider) ChatStream(context.Context, []provider.Message) (<-chan provider.StreamChunk, error) {
	ch := make(chan provider.StreamChunk)
	close(ch)
	return ch, nil
}
func (stubTestProvider) Validate() error { return nil }

func newBareTestServer(t *testing.T) *Server {
	t.Helper()
	cfg := DefaultServerConfig()
	s := &Server{
		config:      cfg,
		rateLimiter: newRateLimiter(cfg.RateLimit),
		pairing:     newPairingStore(),
	}
	t.Cleanup(func() { _ = s.Stop() })
	return s
}

func newMinimalTestAgent(t *testing.T) *agent.Agent {
	t.Helper()
	return newMinimalTestAgentAt(t, t.TempDir())
}

func newMinimalTestAgentAt(t *testing.T, home string) *agent.Agent {
	t.Helper()
	mgr, err := config.NewManagerWithDir(home)
	if err != nil {
		t.Fatalf("create config manager: %v", err)
	}
	a, err := agent.NewWithInputs(agent.Options{}, &agent.Inputs{
		Config:   mgr,
		Provider: stubTestProvider{},
		Sessions: &session.Manager{},
		Tools:    tool.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("create minimal agent: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })
	return a
}

func newProtectedConsoleHandler(t *testing.T, s *Server) http.Handler {
	t.Helper()
	mux := http.NewServeMux()
	s.registerConsoleRoutes(mux)
	return s.protectedHTTPHandler(mux)
}

func newLocalRequest(method, target string, body []byte) *http.Request {
	var req *http.Request
	if body != nil {
		req = httptest.NewRequest(method, target, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequest(method, target, nil)
	}
	req.RemoteAddr = "127.0.0.1:12345"
	req.Host = "127.0.0.1:9090"
	return req
}

func ensureTestShellInPath(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("sh"); err == nil {
		return
	}
	if runtime.GOOS != "windows" {
		t.Skip("sh executable not found in PATH")
	}
	dir := t.TempDir()
	src := filepath.Join(dir, "main.go")
	exe := filepath.Join(dir, "sh.exe")
	code := `package main
import (
	"bufio"
	"fmt"
	"os"
	"time"
)
func main() {
	sc := bufio.NewScanner(os.Stdin)
	if sc.Scan() {
		fmt.Printf("ECHO:%s\n", sc.Text())
	}
	time.Sleep(5 * time.Second)
}
`
	if err := os.WriteFile(src, []byte(code), 0o600); err != nil {
		t.Fatalf("write test sh source: %v", err)
	}
	cmd := exec.Command("go", "build", "-o", exe, src)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build test sh.exe: %v (%s)", err, string(out))
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func startTestBackgroundTask(t *testing.T, command string) string {
	return startScopedTerminal(t, "console-test", command)
}
func startScopedTerminal(t *testing.T, sessionID, command string) string {
	t.Helper()
	ensureTestShellInPath(t)
	snap, err := sandbox.Prepare(sandbox.ModeDev, t.TempDir())
	if err != nil {
		t.Fatalf("prepare dev snapshot: %v", err)
	}
	t.Cleanup(func() { snap.Close() })

	reg := toolkit.NewRegistry()
	reg.Register(toolkit.TerminalTool())
	gw := toolkit.NewGateway(reg)

	res, err := gw.ExecuteWithContext("terminal", map[string]any{
		"command":    command,
		"background": true,
	}, "", toolkit.ExecutionContext{
		Context:   context.Background(),
		SessionID: sessionID,
		Sandbox:   snap,
	})
	if err != nil {
		t.Fatalf("start background terminal: %v", err)
	}
	for _, line := range strings.Split(res.Output, "\n") {
		if strings.HasPrefix(line, "task_id=") {
			id := strings.TrimSpace(strings.TrimPrefix(line, "task_id="))
			if id != "" {
				t.Cleanup(func() { _ = toolkit.TerminalSession(sessionID).Kill(id) })
				return id
			}
		}
	}
	t.Fatalf("missing task_id in output: %q", res.Output)
	return ""
}

func TestTerminalHandlersAuthAndLifecycle(t *testing.T) {
	s := newBareTestServer(t)
	handler := newProtectedConsoleHandler(t, s)

	// Non-loopback request without API key must be rejected by transportPolicy.
	unauthReq := httptest.NewRequest(http.MethodGet, "/api/v1/terminal/tasks", nil)
	unauthRec := httptest.NewRecorder()
	handler.ServeHTTP(unauthRec, unauthRecResultFix(unauthReq))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth status = %d, want 401", unauthRec.Code)
	}

	// Empty or existing list succeeds for local caller.
	listRec := httptest.NewRecorder()
	handler.ServeHTTP(listRec, terminalRequest(http.MethodGet, "/api/v1/terminal/tasks", nil))
	if listRec.Code != http.StatusOK {
		t.Fatalf("list status = %d, body=%s", listRec.Code, listRec.Body.String())
	}
	var listResp struct {
		Tasks []toolkit.ShellBackgroundTaskSummary `json:"tasks"`
	}
	if err := json.Unmarshal(listRec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode list: %v", err)
	}

	// Start interactive background task that reads one line from stdin, echoes it, and waits briefly.
	cmd := `IFS= read -r line; printf "ECHO:%s\n" "$line"; sleep 5`
	taskID := startTestBackgroundTask(t, cmd)

	// Verify task appears in GET /api/v1/terminal/tasks.
	listRec2 := httptest.NewRecorder()
	handler.ServeHTTP(listRec2, terminalRequest(http.MethodGet, "/api/v1/terminal/tasks", nil))
	if listRec2.Code != http.StatusOK {
		t.Fatalf("list2 status = %d", listRec2.Code)
	}
	if !strings.Contains(listRec2.Body.String(), taskID) {
		t.Fatalf("expected %s in tasks list: %s", taskID, listRec2.Body.String())
	}

	// Write input via POST /api/v1/terminal/tasks/{id}/input.
	inputBody, _ := json.Marshal(map[string]any{"input": "hello-console\n", "eof": true})
	inputRec := httptest.NewRecorder()
	handler.ServeHTTP(inputRec, terminalRequest(http.MethodPost, "/api/v1/terminal/tasks/"+taskID+"/input", inputBody))
	if inputRec.Code != http.StatusOK {
		t.Fatalf("input status = %d, body=%s", inputRec.Code, inputRec.Body.String())
	}

	// Poll output via GET /api/v1/terminal/tasks/{id}/output.
	var gotChunk toolkit.ShellBackgroundOutputChunk
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		outRec := httptest.NewRecorder()
		handler.ServeHTTP(outRec, terminalRequest(http.MethodGet, "/api/v1/terminal/tasks/"+taskID+"/output?offset=0&limit=32768", nil))
		if outRec.Code != http.StatusOK {
			t.Fatalf("output status = %d, body=%s", outRec.Code, outRec.Body.String())
		}
		if err := json.Unmarshal(outRec.Body.Bytes(), &gotChunk); err != nil {
			t.Fatalf("decode output: %v", err)
		}
		if strings.Contains(gotChunk.Chunk, "ECHO:hello-console") {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !strings.Contains(gotChunk.Chunk, "ECHO:hello-console") {
		t.Fatalf("expected echoed output, got %+v", gotChunk)
	}

	// Kill task via POST /api/v1/terminal/tasks/{id}/kill.
	killRec := httptest.NewRecorder()
	handler.ServeHTTP(killRec, terminalRequest(http.MethodPost, "/api/v1/terminal/tasks/"+taskID+"/kill", nil))
	if killRec.Code != http.StatusOK {
		t.Fatalf("kill status = %d, body=%s", killRec.Code, killRec.Body.String())
	}
	var killResp map[string]any
	if err := json.Unmarshal(killRec.Body.Bytes(), &killResp); err != nil {
		t.Fatalf("decode kill: %v", err)
	}
	if killResp["task_id"] != taskID || killResp["state"] != "killed" {
		t.Fatalf("unexpected kill response: %+v", killResp)
	}
}

func TestTerminalHandlersValidationAndErrors(t *testing.T) {
	s := newBareTestServer(t)
	handler := newProtectedConsoleHandler(t, s)

	cases := []struct {
		name   string
		method string
		path   string
		body   []byte
		want   int
	}{
		{"tasks wrong method", http.MethodPost, "/api/v1/terminal/tasks", []byte(`{}`), http.StatusMethodNotAllowed},
		{"output wrong method", http.MethodPost, "/api/v1/terminal/tasks/shell-999/output", []byte(`{}`), http.StatusMethodNotAllowed},
		{"input wrong method", http.MethodGet, "/api/v1/terminal/tasks/shell-999/input", nil, http.StatusMethodNotAllowed},
		{"kill wrong method", http.MethodGet, "/api/v1/terminal/tasks/shell-999/kill", nil, http.StatusMethodNotAllowed},
		{"unknown action", http.MethodGet, "/api/v1/terminal/tasks/shell-999/bogus", nil, http.StatusNotFound},
		{"bad offset", http.MethodGet, "/api/v1/terminal/tasks/shell-1/output?offset=-1", nil, http.StatusBadRequest},
		{"bad limit", http.MethodGet, "/api/v1/terminal/tasks/shell-1/output?limit=0", nil, http.StatusBadRequest},
		{"empty input", http.MethodPost, "/api/v1/terminal/tasks/shell-1/input", []byte(`{"input":"","eof":false}`), http.StatusBadRequest},
		{"unknown task output", http.MethodGet, "/api/v1/terminal/tasks/does-not-exist/output", nil, http.StatusNotFound},
		{"unknown task kill", http.MethodPost, "/api/v1/terminal/tasks/does-not-exist/kill", nil, http.StatusNotFound},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, terminalRequest(tc.method, tc.path, tc.body))
			if rec.Code != tc.want {
				t.Fatalf("%s %s: got %d (%s), want %d", tc.method, tc.path, rec.Code, rec.Body.String(), tc.want)
			}
		})
	}
}

func unauthRecResultFix(r *http.Request) *http.Request {
	return r
}

func terminalRequest(method, target string, body []byte) *http.Request {
	r := newLocalRequest(method, target, body)
	q := r.URL.Query()
	q.Set("session_id", "console-test")
	r.URL.RawQuery = q.Encode()
	return r
}

func TestTerminalSessionsAndReconnect(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX commands")
	}
	s := newBareTestServer(t)
	h := newProtectedConsoleHandler(t, s)
	id := startScopedTerminal(t, "alpha", "printf 'line-one'; read line; printf 'line-two'; exit 13")
	other := startScopedTerminal(t, "beta", "sleep 30")
	request := func(method, path string, body []byte, code int) string {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newLocalRequest(method, "/api/v1/terminal/tasks"+path, body))
		if rec.Code != code {
			t.Fatalf("%s => %d %s", path, rec.Code, rec.Body.String())
		}
		return rec.Body.String()
	}
	request("GET", "", nil, 400)
	request("GET", "?session_id=alpha&session_id=beta", nil, 400)
	list := request("GET", "?session_id=alpha", nil, 200)
	if strings.Contains(list, other) || !strings.Contains(list, id) || strings.Contains(list, "printf") {
		t.Fatal(list)
	}
	base := "/" + id + "/"
	request("GET", base+"output?session_id=beta", nil, 404)
	request("POST", base+"input?session_id=beta", []byte("{\"eof\":true}"), 404)
	request("POST", base+"kill?session_id=beta", nil, 404)
	request("POST", base+"input?session_id=alpha", []byte("{\"eof\":true}"), 200)
	done, _, err := toolkit.TerminalSession("alpha").Watch(id)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("command hung")
	}
	for i, want := range []string{"line-one", "line-two", ""} {
		h = newProtectedConsoleHandler(t, s)
		result := request("GET", base+"output?session_id=alpha&limit=8&offset="+strconv.Itoa(i*8), nil, 200)
		var page toolkit.ShellBackgroundOutputChunk
		if json.Unmarshal([]byte(result), &page) != nil || page.Chunk != want || page.ExitCode == nil || *page.ExitCode != 13 || page.NextOffset != int64(i*8+len(want)) {
			t.Fatal(result)
		}
	}
	request("POST", base+"kill?session_id=alpha", nil, 409)
}
