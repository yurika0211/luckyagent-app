//go:build !linux

package lhcmd

import "errors"

func readTencentMapLegacy(string) ([]byte, error) {
	return nil, errors.New("旧版腾讯地图配置导入仅支持 Linux 和 WSL，请使用凭据隐藏输入入口")
}
