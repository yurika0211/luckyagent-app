package qqofficial

import (
	"encoding/json"
	"github.com/yurika0211/luckyagent-runtime/session"
	"os"
	"sync"
	"testing"
)

type bindingSessions struct {
	Runtime
	m *session.Manager
}

func (s *bindingSessions) Sessions() *session.Manager { return s.m }
func closeBindingManager(t *testing.T, m *session.Manager) {
	t.Helper()
	// Keep tests buildable with the existing minimum runtime version.
	if closer, ok := any(m).(interface{ Close() error }); ok {
		t.Cleanup(func() {
			if err := closer.Close(); err != nil {
				t.Error(err)
			}
		})
	}
}
func TestConcurrentChatSessions(t *testing.T) {
	m, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	closeBindingManager(t, m)
	h := &Handler{sessions: map[string]string{}, dataDir: t.TempDir(), agent: &bindingSessions{m: m}}
	const count = 36
	var ids [count]string
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range ids {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; ids[i] = h.getSessionID(string(rune('a' + i%3))) }()
	}
	close(start)
	wg.Wait()
	raw, err := os.ReadFile(h.chatSessionsPath())
	if err != nil {
		t.Fatal(err)
	}
	var state chatSessionsData
	if err = json.Unmarshal(raw, &state); err != nil || len(state.ChatSessions) != 3 {
		t.Fatal(err, state)
	}
	for i, id := range ids {
		if id == "" || state.ChatSessions[string(rune('a'+i%3))] != id {
			t.Fatal(i, id)
		}
	}
}
