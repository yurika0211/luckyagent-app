package websocket

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestStartRechecksOnlyMissingRunsAfterScanFailure(t *testing.T) {
	root := t.TempDir()
	now := time.Now().UTC()
	writer := newRunStore(root)
	seed := func(session string) {
		if _, _, err := writer.CreateRun(persistedRun{ID: "same", SessionID: session, State: "queued", CreatedAt: now, UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
	}
	seed("blocked")
	paths, err := filepath.Glob(filepath.Join(root, "*.jsonl"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("journal fixture %v %v", paths, err)
	}
	path := paths[0]
	if err := os.Rename(path, path+".saved"); err != nil {
		t.Fatal(err)
	}
	// A symlink loop fails with a real I/O error even for a privileged test user.
	if err := os.Symlink(path, path); err != nil {
		t.Skipf("requires symlink: %v", err)
	}
	seed("healthy")
	h := NewAgentHandler(nil)
	h.store = newRunStore(root)
	h.Start()
	if h.runners["blocked"] != nil || h.runners["healthy"] == nil {
		t.Fatal("failure should be isolated")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".saved", path); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() { defer wg.Done(); h.Start() }()
	}
	wg.Wait()
	for _, session := range []string{"healthy", "blocked"} {
		runner := h.runners[session]
		if runner == nil || len(runner.queue) != 1 || runner.queue[0].id != "same" || !runner.queue[0].awaitResume {
			t.Fatalf("session %s missing or duplicate queued run", session)
		}
	}
}

func TestCancelCannotCrossConnectionSession(t *testing.T) {
	for _, target := range []string{"frame", "payload"} {
		t.Run(target, func(t *testing.T) {
			h := NewAgentHandler(nil)
			h.store = newRunStore(t.TempDir())
			if _, _, err := h.store.CreateRun(persistedRun{ID: "same", SessionID: "other", State: "queued", CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
				t.Fatal(err)
			}
			h.Start()
			client := &Client{SessionID: "mine", Send: make(chan *Message, 8)}
			frame, data := "mine", CancelData{}
			if target == "frame" {
				frame = "other"
			} else {
				data.SessionID = "other"
			}
			msg, err := NewMessage(TypeCancel, frame, data)
			if err != nil {
				t.Fatal(err)
			}
			msg.RunID = "same"
			h.HandleMessage(client, msg)
			run, ok, err := newRunStore(h.store.root).GetRun("other", "same")
			if err != nil || !ok || run.State != "queued" {
				t.Errorf("foreign run changed: ok=%v state=%s err=%v", ok, run.State, err)
			}
			select {
			case reply := <-client.Send:
				if reply.Type != TypeError || reply.SessionID != "mine" {
					t.Fatalf("unexpected reply %v", reply.Type)
				}
			default:
				t.Fatal("missing rejection")
			}
		})
	}
}
