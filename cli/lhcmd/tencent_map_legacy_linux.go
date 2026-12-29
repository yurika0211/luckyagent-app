//go:build linux

package lhcmd

import (
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func readTencentMapLegacy(home string) ([]byte, error) {
	dir := filepath.Join(home, ".tencent-map-mcp")
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil || !filepath.IsAbs(dir) || resolved != dir {
		return nil, errMapLegacy
	}
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, errMapLegacy
	}
	defer unix.Close(fd)
	var info unix.Stat_t
	uid := uint32(os.Geteuid())
	if unix.Fstat(fd, &info) != nil || info.Uid != uid || info.Mode&0077 != 0 {
		return nil, errMapLegacy
	}
	keyFD, err := unix.Openat(fd, "key.json", unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, errMapLegacy
	}
	file := os.NewFile(uintptr(keyFD), "tencent-map legacy configuration")
	defer file.Close()
	if unix.Fstat(keyFD, &info) != nil || info.Uid != uid || info.Mode&0077 != 0 || info.Mode&unix.S_IFMT != unix.S_IFREG || info.Nlink != 1 || info.Size <= 0 || info.Size > 4096 {
		return nil, errMapLegacy
	}
	data, err := io.ReadAll(io.LimitReader(file, 4097))
	defer clear(data)
	if err != nil || len(data) > 4096 {
		return nil, errMapLegacy
	}
	return decodeTencentMapLegacy(data)
}
