//go:build linux

package lhcmd

import (
	"io"
	"os"
	"path/filepath"

	"github.com/yurika0211/luckyagent-runtime/credentials"
	"golang.org/x/sys/unix"
)

const maxGoogleFile = 64 << 10

func readGoogleLegacy(home, plugin string) ([]byte, error) {
	var dir string
	switch plugin {
	case credentials.GoogleGmailPlugin:
		dir = ".gmail-mcp"
	case credentials.GoogleCalendarPlugin:
		dir = ".google-calendar-mcp"
	default:
		return nil, errGoogleLegacy
	}
	if !filepath.IsAbs(home) || filepath.Clean(home) != home {
		return nil, errGoogleLegacy
	}
	// Pin both directories. A realpath check followed by an absolute open
	// would let a renamed ancestor redirect either file between checks.
	const dirFlags = unix.O_DIRECTORY | unix.O_RDONLY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	root, err := unix.Openat2(unix.AT_FDCWD, home, &unix.OpenHow{Flags: dirFlags, Resolve: unix.RESOLVE_NO_SYMLINKS})
	if err != nil {
		return nil, errGoogleLegacy
	}
	defer unix.Close(root)
	uid := uint32(os.Geteuid())
	var info unix.Stat_t
	if unix.Fstat(root, &info) != nil || info.Uid != uid || info.Mode&0022 != 0 {
		return nil, errGoogleLegacy
	}
	fd, err := unix.Openat(root, dir, dirFlags, 0)
	if err != nil {
		return nil, errGoogleLegacy
	}
	defer unix.Close(fd)
	if unix.Fstat(fd, &info) != nil || info.Uid != uid || info.Mode&0077 != 0 {
		return nil, errGoogleLegacy
	}

	// Reject ambiguous inputs instead of guessing which OAuth client was used.
	var keyFile string
	for _, name := range []string{"gcp-oauth.keys.json", "credentials.json", "oauth-keys.json"} {
		err := unix.Fstatat(fd, name, &info, unix.AT_SYMLINK_NOFOLLOW)
		if err == unix.ENOENT {
			continue
		}
		if err != nil || keyFile != "" {
			return nil, errGoogleLegacy
		}
		keyFile = name
	}
	if keyFile == "" {
		return nil, errGoogleLegacy
	}
	keys, err := readGoogleFile(fd, keyFile)
	if err != nil {
		return nil, errGoogleLegacy
	}
	defer clear(keys)
	token, err := readGoogleFile(fd, "token.json")
	if err != nil {
		return nil, errGoogleLegacy
	}
	defer clear(token)
	return decodeGoogleLegacy(keys, token)
}

func readGoogleFile(dir int, name string) ([]byte, error) {
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC|unix.O_NOCTTY, 0)
	if err != nil {
		return nil, errGoogleLegacy
	}
	file := os.NewFile(uintptr(fd), "legacy Google configuration")
	defer file.Close()
	var info unix.Stat_t
	if unix.Fstat(fd, &info) != nil || info.Uid != uint32(os.Geteuid()) || info.Mode&0077 != 0 ||
		info.Mode&unix.S_IFMT != unix.S_IFREG || info.Nlink != 1 || info.Size <= 0 || info.Size > maxGoogleFile {
		return nil, errGoogleLegacy
	}
	// One extra byte detects a file growing during import without an unbounded read.
	data := make([]byte, info.Size+1)
	n, err := io.ReadFull(file, data)
	if err != io.ErrUnexpectedEOF || int64(n) != info.Size {
		clear(data)
		return nil, errGoogleLegacy
	}
	return data[:n], nil
}
