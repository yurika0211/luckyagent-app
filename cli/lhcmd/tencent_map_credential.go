package lhcmd

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"github.com/spf13/cobra"
	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/credentials"
)

func tencentMapCredentialCommands() []*cobra.Command {
	makeCommand := func(use, short string, op func(*cobra.Command, *credentials.Store, credentials.PluginGrant, []string) error) *cobra.Command {
		var digest string
		var confirm bool
		cmd := &cobra.Command{Use: use, Short: short, Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
			if digest == "" || !confirm {
				return errors.New("review the installed Tencent Map binding and supply --digest and --confirm")
			}
			mgr, err := config.NewManager()
			if err != nil {
				return credentials.ErrRestricted
			}
			home := mgr.HomeDir()
			g, err := agent.ResolvePluginGrant(home, credentials.TencentMapPlugin)
			if err != nil || !g.IsTencentMap() || g.Digest != digest {
				return credentials.ErrRestricted
			}
			store, err := credentials.NewStore(home)
			if err != nil {
				return credentials.ErrRestricted
			}
			defer store.Close()
			return op(cmd, store, g, args)
		}}
		cmd.Flags().StringVar(&digest, "digest", "", "已审核的腾讯地图插件摘要")
		cmd.Flags().BoolVar(&confirm, "confirm", false, "确认此插件版本及操作")
		return cmd
	}
	return []*cobra.Command{
		makeCommand("import-tencent-map <credential_id>", "从本机旧版配置安全导入腾讯地图 Key", importTencentMap),
		makeCommand("probe-tencent-map <expected_credential_id>", "经确认用本机绑定查询一个公开地标", probeTencentMap),
	}
}

func importTencentMap(cmd *cobra.Command, store *credentials.Store, _ credentials.PluginGrant, args []string) error {
	home, err := os.UserHomeDir()
	if err != nil {
		return credentials.ErrRestricted
	}
	value, err := readTencentMapLegacy(home)
	if err != nil {
		return err
	}
	defer clear(value)
	if err := store.ImportTencentMapKey(cmd.Context(), args[0], value); err != nil {
		return err
	}
	_, err = fmt.Fprintln(cmd.OutOrStdout(), "已导入腾讯位置服务 Key，原配置保留。请按连接绑定。")
	return err
}

// The CLI is a user confirmation boundary. This one-shot check requires an
// existing local binding and sends one predetermined public address.
func probeTencentMap(cmd *cobra.Command, store *credentials.Store, installed credentials.PluginGrant, args []string) error {
	ctx, cancel := context.WithTimeout(cmd.Context(), 22*time.Second)
	defer cancel()
	pinned, err := store.PinPlugin(ctx, installed.ForPrincipal("local-cli"))
	if err != nil {
		return err
	}
	const operation = "tmap_geocode"
	op, err := store.PinAction(ctx, credentials.Action{
		Principal: "local-cli", Session: rand.Text(), Caller: "cli/tencent-map",
		Operation: operation, Scope: installed.Scope, Plugin: &pinned,
		Parameters: map[string]any{"address": "北京市海淀区中关村大街27号", "region": "北京"},
	})
	if err != nil || op.Credential != args[0] {
		return credentials.ErrRestricted
	}
	cfg, err := config.NewManager()
	if err != nil {
		return credentials.ErrRestricted
	}
	verify := func() bool {
		current, err := agent.ResolvePluginGrant(cfg.HomeDir(), credentials.TencentMapPlugin)
		return ctx.Err() == nil && err == nil && current == installed
	}
	out, err := store.TencentMap(credentials.WithApprovedAction(ctx, op, false, verify), pinned, operation, op.Parameters, verify)
	if err != nil {
		return err
	}
	var result struct {
		Location struct {
			Lat *float64
			Lng *float64
		}
	}
	if json.Unmarshal(out.Data, &result) != nil || result.Location.Lat == nil || result.Location.Lng == nil {
		return credentials.ErrTencentMapUnavailable
	}
	_, err = fmt.Fprintln(cmd.OutOrStdout(), "腾讯地图地理编码成功。")
	return err
}

var errMapLegacy = errors.New("腾讯地图旧配置缺失、格式无效或权限不安全")
var errMapLegacySigned = errors.New("旧配置含签名密钥，此导入仅支持 WebService Key")

func decodeTencentMapLegacy(data []byte) ([]byte, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	tok, err := decoder.Token()
	if err != nil || tok != json.Delim('{') {
		return nil, errMapLegacy
	}
	fields := map[string]bool{}
	var value []byte
	keep := false
	defer func() {
		if !keep {
			clear(value)
		}
	}()
	for decoder.More() {
		valueName, err := decoder.Token()
		name, ok := valueName.(string)
		if err != nil || !ok || fields[name] {
			return nil, errMapLegacy
		}
		fields[name] = true
		var encoded json.RawMessage
		if decoder.Decode(&encoded) != nil {
			return nil, errMapLegacy
		}
		switch name {
		case "key":
			key, err := strconv.Unquote(string(encoded))
			clear(encoded)
			if err != nil || key == "" || len(key) > 80 {
				return nil, errMapLegacy
			}
			value = []byte(key)
		case "sk":
			isEmpty := bytes.Equal(encoded, []byte("null")) || bytes.Equal(encoded, []byte("\"\""))
			clear(encoded)
			if !isEmpty {
				return nil, errMapLegacySigned
			}
		case "updated_at":
			clear(encoded)
		default:
			clear(encoded)
			return nil, errMapLegacy
		}
	}
	tok, err = decoder.Token()
	if err != nil || tok != json.Delim('}') || decoder.Decode(new(any)) != io.EOF || len(value) == 0 {
		return nil, errMapLegacy
	}
	keep = true
	return value, nil
}
