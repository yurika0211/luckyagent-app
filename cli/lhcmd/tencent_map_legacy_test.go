//go:build linux

package lhcmd

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestReadTencentMapLegacy(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, ".tencent-map-mcp")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(dir, "key.json")
	key := "FIXTURE-ONLY-MAP0123456789"
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(keyPath, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("{\"key\":\"" + key + "\",\"updated_at\":\"2000-01-01T00:00:00Z\"}")
	value, err := readTencentMapLegacy(home)
	if err != nil || string(value) != key {
		t.Fatal("cannot read validated fixture")
	}
	write("{\"key\":\"" + key + "\",\"sk\":\"OTHER-SYNTHETIC\"}")
	if value, err := readTencentMapLegacy(home); !errors.Is(err, errMapLegacySigned) || value != nil {
		t.Fatal("accepted signed profile")
	}
	write("{\"key\":\"" + key + "\",\"key\":\"DUPLICATE\"}")
	if value, err := readTencentMapLegacy(home); err == nil || value != nil {
		t.Fatal("accepted duplicate key")
	}
	write("{\"key\":\"" + key + "\"}")
	if err := os.Chmod(keyPath, 0644); err != nil {
		t.Fatal(err)
	}
	if value, err := readTencentMapLegacy(home); err == nil || value != nil {
		t.Fatal("accepted shared-readable file")
	}
	moved := filepath.Join(dir, "fixture")
	if err := os.Rename(keyPath, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(moved, keyPath); err != nil {
		t.Fatal(err)
	}
	if value, err := readTencentMapLegacy(home); err == nil || value != nil {
		t.Fatal("accepted a symlink")
	}
}
