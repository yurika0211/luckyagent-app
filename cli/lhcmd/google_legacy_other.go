//go:build !linux

package lhcmd

import "errors"

func readGoogleLegacy(string, string) ([]byte, error) {
	return nil, errors.New("Google 旧配置导入仅支持 Linux 和 WSL")
}
