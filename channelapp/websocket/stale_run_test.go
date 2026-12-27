package websocket

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/session"
	"github.com/yurika0211/luckyagent-runtime/tool"
)

func TestStartExpiresStaleRunningRun(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	releaseRecoveryTestManager(t, mgr)
	started := make(chan struct{}, 1)
	h := NewAgentHandler(&stubAgentRuntime{
		sessions: mgr,
		tools:    tool.NewRegistry(),
		chatStreamInputFn: func(context.Context, string, agent.UserTurnInput) (<-chan agent.ChatEvent, error) {
			started <- struct{}{}
			out := make(chan agent.ChatEvent)
			close(out)
			return out, nil
		},
	})
	h.store = newRunStore(t.TempDir())
	old := time.Now().UTC().Add(-staleRunTTL - time.Minute)
	// CreateRun and UpdateRun both stamp UpdatedAt with the current time, and
	// CreateRun also caches the record. Write the checkpoint before this store
	// loads the session so the stale timestamp is what Start reads.
	if err := writeRunSnapshot(h.store, persistedRun{
		ID:        "stale-run",
		SessionID: "stale-session",
		ParentID:  "stale-run",
		Message:   "keep compiling forever",
		Stream:    true,
		State:     "running",
		CreatedAt: old,
		UpdatedAt: old,
	}); err != nil {
		t.Fatal(err)
	}

	h.Start()

	select {
	case <-started:
		t.Fatal("stale running run started a stream")
	case <-time.After(150 * time.Millisecond):
	}
	if got := h.store.Restoreable(); len(got) != 0 {
		t.Fatalf("stale run still restoreable: %#v", got)
	}
	active := h.store.ActiveRuns("stale-session")
	if len(active) != 0 {
		t.Fatalf("stale run still active: %#v", active)
	}
}

func TestStartExpiresStaleQueuedRun(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	releaseRecoveryTestManager(t, mgr)
	h := NewAgentHandler(&stubAgentRuntime{sessions: mgr, tools: tool.NewRegistry()})
	h.store = newRunStore(t.TempDir())
	created := time.Now().UTC().Add(-2 * time.Hour)
	if err := writeRunSnapshot(h.store, persistedRun{
		ID:        "stale-queued",
		SessionID: "queued-session",
		Message:   "old queue",
		State:     "queued",
		CreatedAt: created,
	}); err != nil {
		t.Fatal(err)
	}
	h.Start()
	if got := h.store.Restoreable(); len(got) != 0 {
		t.Fatalf("stale queued run still restoreable: %#v", got)
	}
}

func TestStartRestoresFreshRunningRun(t *testing.T) {
	mgr, err := session.NewManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	releaseRecoveryTestManager(t, mgr)
	started := make(chan string, 1)
	runtime := &stubAgentRuntime{
		sessions: mgr,
		tools:    tool.NewRegistry(),
		chatStreamInputFn: func(context.Context, string, agent.UserTurnInput) (<-chan agent.ChatEvent, error) {
			started <- "fresh"
			out := make(chan agent.ChatEvent, 1)
			out <- agent.ChatEvent{Type: agent.ChatEventDone, Content: "ok"}
			close(out)
			return out, nil
		},
	}
	h := NewAgentHandler(runtime)
	h.store = newRunStore(t.TempDir())
	now := time.Now().UTC()
	if _, _, err := h.store.CreateRun(persistedRun{
		ID:        "fresh-run",
		SessionID: "fresh-session",
		ParentID:  "fresh-run",
		Message:   "still working",
		Stream:    true,
		State:     "running",
		CreatedAt: now,
		UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	h.Start()
	if !h.ResumeSession("fresh-session", "fresh-run") {
		t.Fatal("explicit resume did not release fresh running run")
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("fresh running run was not resumed")
	}
	// startNext keeps the session manager's files open until the run goroutine
	// exits. TempDir cleanup fails if the test returns first.
	if !h.WaitSession("fresh-session", 2*time.Second) {
		t.Fatal("fresh running run did not finish")
	}
}

// writeRunSnapshot persists one run with the timestamps in the record. The
// store must not have loaded that session yet: a prior CreateRun keeps the
// memory copy authoritative and Restoreable will not reread this file.
func writeRunSnapshot(store *runStore, run persistedRun) error {
	locator := newRunStore(store.root)
	if _, _, err := locator.CreateRun(persistedRun{ID: run.ID, SessionID: run.SessionID, State: "queued"}); err != nil {
		return err
	}
	matches, err := filepath.Glob(filepath.Join(store.root, "*.json"))
	if err != nil {
		return err
	}
	if len(matches) != 1 {
		return fmt.Errorf("run snapshot paths = %v", matches)
	}
	raw, err := json.Marshal(struct {
		Version   int            `json:"version"`
		SessionID string         `json:"session_id"`
		Runs      []persistedRun `json:"runs"`
	}{Version: 1, SessionID: run.SessionID, Runs: []persistedRun{run}})
	if err != nil {
		return err
	}
	if err := os.WriteFile(matches[0], raw, 0o600); err != nil {
		return err
	}
	journal := strings.TrimSuffix(matches[0], ".json") + ".jsonl"
	return os.Remove(journal)
}
