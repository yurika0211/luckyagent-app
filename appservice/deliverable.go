package appservice

import (
	"os"
	"path/filepath"
	"strings"
)

// DeliverableFileID is the stored filename used by download links. Only
// direct, regular files in this agent's deliverables directory can be shared.
func DeliverableFileID(home, path string) string {
	if home == "" || path == "" {
		return ""
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return ""
	}
	dir, err := filepath.Abs(filepath.Join(home, "workspace", "deliverables"))
	if err != nil || filepath.Dir(abs) != dir {
		return ""
	}
	name := filepath.Base(abs)
	if strings.HasPrefix(name, ".") || strings.TrimSpace(name) != name || strings.ContainsAny(name, `/\`) {
		return ""
	}
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
		return ""
	}
	if info, err := os.Lstat(abs); err != nil || !info.Mode().IsRegular() {
		return ""
	}
	return name
}
