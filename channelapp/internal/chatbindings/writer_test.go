package chatbindings

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestSaveSerializesSnapshotAndReplace(t *testing.T) {
	var writer Writer
	file := filepath.Join(t.TempDir(), "state", "chat_sessions.json")
	entered, release := make(chan struct{}), make(chan struct{})
	result := make(chan error, 2)
	go func() {
		result <- writer.Save(file, func() map[string]string { close(entered); <-release; return map[string]string{"a": "1"} })
	}()
	<-entered
	if writer.mu.TryLock() {
		writer.mu.Unlock()
		close(release)
		t.Fatal("snapshot taken outside write lock")
	}
	go func() {
		result <- writer.Save(file, func() map[string]string { return map[string]string{"a": "1", "b": "2"} })
	}()
	close(release)
	for i := 0; i < 2; i++ {
		select {
		case err := <-result:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("save blocked")
		}
	}
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var saved struct {
		Sessions map[string]string `json:"chat_sessions"`
	}
	if err = json.Unmarshal(b, &saved); err != nil || len(saved.Sessions) != 2 || saved.Sessions["b"] != "2" {
		t.Fatal(string(b), err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(file)
		if err != nil || info.Mode().Perm()&0077 != 0 {
			t.Fatal("mapping permissions", err)
		}
	}
}
func TestReplaceFailurePreservesDestination(t *testing.T) {
	var writer Writer
	dir := t.TempDir()
	file := filepath.Join(dir, "chat_sessions.json")
	if err := os.Mkdir(file, 0700); err != nil {
		t.Fatal(err)
	}
	err := writer.Save(file, func() map[string]string { return map[string]string{"a": "1"} })
	if err == nil {
		t.Fatal("replacement should fail")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || !entries[0].IsDir() {
		t.Fatal(entries, err)
	}
}
