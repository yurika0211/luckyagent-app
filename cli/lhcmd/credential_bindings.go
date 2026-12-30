package lhcmd

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/spf13/cobra"
	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/credentials"
)

// Only public references and the verified manifest digest belong on argv.
// New values go through the separate masked credential form.
func credentialBindingCommands() []*cobra.Command {
	var digest, scope string
	var confirm bool
	makeCmd := func(use, short string, count int) *cobra.Command {
		return &cobra.Command{Use: use, Short: short, Args: cobra.ExactArgs(count), RunE: func(cmd *cobra.Command, args []string) error {
			mgr, err := config.NewManager()
			if err != nil {
				return credentials.ErrRestricted
			}
			store, err := credentials.NewStore(mgr.HomeDir())
			if err != nil {
				return credentials.ErrRestricted
			}
			defer store.Close()
			ctx := cmd.Context()
			out := json.NewEncoder(cmd.OutOrStdout())
			switch strings.Fields(use)[0] {
			case "rules":
				rules, e := store.Rules(ctx)
				if e != nil {
					return credentials.ErrRestricted
				}
				return out.Encode(rules)
			case "revoke-rule":
				return store.RevokeRule(ctx, args[0])
			case "unbind":
				return store.UnbindPlugin(ctx, args[0])
			}
			g, err := agent.ResolvePluginGrant(mgr.HomeDir(), args[0])
			g = g.ForPrincipal("local-cli")
			if err != nil {
				return credentials.ErrRestricted
			}
			if cmd.Name() == "binding" {
				state, err := store.PluginBindingState(ctx, g)
				if err != nil {
					return credentials.ErrRestricted
				}
				kind := "managed_http"
				if g.IsNetEaseMail() {
					kind = credentials.NetEaseMailKind
				}
				return out.Encode(map[string]any{"requirement": g, "kind": kind, "state": state, "bound": store.PluginBound(ctx, g)})
			}
			if !confirm || scope != g.Scope || digest != g.Digest {
				return errors.New("review credential binding first and supply matching --digest, --scope and --confirm")
			}
			return store.BindPlugin(ctx, g, args[1])
		}}
	}
	bind := makeCmd("bind <plugin> <credential_id>", "将已核验的插件绑定到支持对应操作的加密凭据", 2)
	bind.Flags().StringVar(&digest, "digest", "", "已核验插件摘要")
	bind.Flags().StringVar(&scope, "scope", "", "已核验凭据范围")
	bind.Flags().BoolVar(&confirm, "confirm", false, "确认此版本、范围与声明的操作")
	return append(tencentMapCredentialCommands(), makeCmd("binding <plugin>", "检查插件凭据要求和绑定状态", 1), bind, makeCmd("unbind <plugin>", "仅撤销该插件绑定", 1), makeCmd("rules", "查看仍在期限内的授权规则", 0), makeCmd("revoke-rule <id>", "撤销指定凭据授权规则", 1))
}
