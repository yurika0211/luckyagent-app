package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	appboot "github.com/yurika0211/luckyagent-app/bootstrap"
	"github.com/yurika0211/luckyagent-runtime/config"
)

func TestMainConversationRestrictedChat(t *testing.T) {
	for _, mode := range []string{"workspace-write", "iso"} {
		t.Run(mode, func(t *testing.T) {
			a := createTestAgent(t)
			s := New(a, DefaultServerConfig())
			defer s.Stop()
			if err := a.SetSandboxMode(mode); err != nil {
				t.Fatal(err)
			}
			main := func() string {
				w := httptest.NewRecorder()
				s.handleMainConversation(w, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/main", nil))
				var resp struct {
					ID string `json:"session_id"`
				}
				if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &resp) != nil || resp.ID == "" {
					t.Fatal(w.Body.String())
				}
				return resp.ID
			}
			id := main()
			w := httptest.NewRecorder()
			body := fmt.Sprintf(`{"message":"hello","session_id":%q}`, id)
			s.handleChatSync(w, httptest.NewRequest(http.MethodPost, "/api/v1/chat/sync", strings.NewReader(body)))
			var reply ChatResponse
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &reply) != nil || reply.SessionID != id || reply.Response != "ok" {
				t.Fatalf("main chat: HTTP %d: %s", w.Code, w.Body.String())
			}
			sess, _ := a.Sessions().Get(id)
			cwd := sess.GetCwd()
			info, err := os.Lstat(cwd)
			if err != nil || !info.IsDir() || filepath.Dir(cwd) != a.Config().HomeDir() || (runtime.GOOS != "windows" && info.Mode().Perm() != 0700) {
				t.Fatalf("invalid main workspace: %q, %v", cwd, err)
			}
			if main() != id || sess.GetCwd() != cwd {
				t.Fatal("main workspace changed on revisit")
			}
			other, err := s.mainConversation(context.Background(), "second-owner")
			if err != nil {
				t.Fatal(err)
			}
			second, _ := a.Sessions().Get(other)
			if second.GetCwd() == "" || second.GetCwd() == cwd {
				t.Fatal("owners share a workspace")
			}
		})
	}
}

func TestMainConversationWorkspaceMigration(t *testing.T) {
	a := createTestAgent(t)
	s := New(a, DefaultServerConfig())
	defer s.Stop()
	ctx := context.Background()
	id, err := s.mainConversation(ctx, localConversationOwner)
	if err != nil {
		t.Fatal(err)
	}
	sess, _ := a.Sessions().Get(id)
	if sess.GetCwd() != "" {
		t.Fatal("dev mode changed")
	}
	sess.SetTitle("custom title")
	side := a.Sessions().NewWithTitle("topic")
	if err := a.SetSandboxMode("workspace-write"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.mainConversation(ctx, localConversationOwner); err != nil || got != id {
		t.Fatalf("existing main: %s %v", got, err)
	}
	cwd := sess.GetCwd()
	if cwd == "" || sess.Title != "custom title" || side.GetCwd() != "" {
		t.Fatal("existing main was not initialized in isolation")
	}
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	manager, err := config.NewManagerWithDir(a.Config().HomeDir())
	if err != nil {
		t.Fatal(err)
	}
	after, err := appboot.New(manager)
	if err != nil {
		t.Fatal(err)
	}
	defer after.Close()
	reopened := New(after, DefaultServerConfig())
	defer reopened.Stop()
	current, ok := after.Sessions().Get(id)
	if !ok || current.GetCwd() != cwd {
		t.Fatal("main workspace was not persisted")
	}
	explicit := t.TempDir()
	current.SetCwd(explicit)
	if _, err := reopened.mainConversation(ctx, localConversationOwner); err != nil || current.GetCwd() != explicit {
		t.Fatal("existing workspace replaced")
	}
}
