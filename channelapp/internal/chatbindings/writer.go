// Package chatbindings persists channel-to-session routing without changing
// the existing chat_sessions.json format.
package chatbindings

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

// Writer serializes snapshot capture and replacement for one handler.
// Call Save after releasing any locks used by snapshot.
type Writer struct{ mu sync.Mutex }

func (w *Writer) Save(path string, snapshot func() map[string]string) error {
	if path == "" {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	data, err := json.MarshalIndent(struct {
		Sessions map[string]string `json:"chat_sessions"`
	}{snapshot()}, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err = os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".chat-sessions-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
