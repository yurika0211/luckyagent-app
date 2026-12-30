package lhcmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"unicode/utf8"

	"github.com/spf13/cobra"
	"github.com/yurika0211/lucky-agent/agent"
	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/credentials"
)

var errGoogleLegacy = errors.New("Google 旧配置缺失、不唯一、格式无效或权限不安全")

func newGoogleImportCmd() *cobra.Command {
	var digest string
	var confirm bool
	cmd := &cobra.Command{
		Use:   "import-google <plugin> <credential_id>",
		Short: "从本机旧配置导入 Gmail 或 Google Calendar 凭据（Linux/WSL，不自动绑定）",
		Long:  "仅支持 gmail-managed 和 google-calendar-managed。先用 credential binding 核对已信任插件。只读取本机默认私有目录，保留旧配置，不联网、不覆盖、不自动绑定。原 Google 授权范围可能包含写权限，导入不会缩减该范围。",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !confirm || digest == "" {
				return errors.New("请先核对 credential binding，再指定 --digest 和 --confirm")
			}
			name, id := args[0], args[1]
			if name != credentials.GoogleGmailPlugin && name != credentials.GoogleCalendarPlugin {
				return credentials.ErrRestricted
			}
			if valid, err := credentials.ValidateID(id); err != nil || valid != id {
				return credentials.ErrRestricted
			}
			mgr, err := config.NewManager()
			if err != nil {
				return credentials.ErrRestricted
			}
			grant, err := agent.ResolvePluginGrant(mgr.HomeDir(), name)
			if err != nil || !grant.Trusted || grant.Name != name || !grant.IsGoogleOAuth() || grant.Digest != digest {
				return credentials.ErrRestricted
			}
			home, err := os.UserHomeDir()
			if err != nil || cmd.Context().Err() != nil {
				return credentials.ErrRestricted
			}
			data, err := readGoogleLegacy(home, name)
			if err != nil {
				return err
			}
			defer clear(data)
			store, err := credentials.NewStore(mgr.HomeDir())
			if err != nil {
				return credentials.ErrRestricted
			}
			defer store.Close()
			current, err := agent.ResolvePluginGrant(mgr.HomeDir(), name)
			if err != nil || current != grant || cmd.Context().Err() != nil {
				return credentials.ErrRestricted
			}
			if store.ImportGoogleOAuth(cmd.Context(), id, grant, data) != nil {
				return errors.New("Google 凭据导入失败，请检查凭据 ID 是否已占用、客户端配置及授权范围")
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), "已加密导入 Google 凭据，原配置保留。请另行核对并绑定插件。")
			return err
		},
	}
	cmd.Flags().StringVar(&digest, "digest", "", "已核验的插件摘要")
	cmd.Flags().BoolVar(&confirm, "confirm", false, "确认导入该插件的本机旧凭据")
	cmd.SetFlagErrorFunc(func(*cobra.Command, error) error {
		return errors.New("导入参数无效，仅支持 --digest 和 --confirm")
	})
	return cmd
}

// Decode exact field names once. Unmarshalling into a struct alone accepts
// duplicate or case-folded names, which could select different credentials.
type googleFields map[string]json.RawMessage

func (f googleFields) wipe() {
	for _, value := range f {
		clear(value)
	}
}

func googleObject(data []byte, allowed ...string) (googleFields, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	if tok, err := dec.Token(); !utf8.Valid(data) || err != nil || tok != json.Delim('{') {
		return nil, errGoogleLegacy
	}
	fields := googleFields{}
	for dec.More() {
		tok, err := dec.Token()
		name, ok := tok.(string)
		var value json.RawMessage
		if err != nil || !ok || !slices.Contains(allowed, name) || fields[name] != nil || dec.Decode(&value) != nil {
			fields.wipe()
			return nil, errGoogleLegacy
		}
		fields[name] = value
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') || dec.Decode(new(json.RawMessage)) != io.EOF {
		fields.wipe()
		return nil, errGoogleLegacy
	}
	return fields, nil
}

func decodeGoogleLegacy(keys, token []byte) ([]byte, error) {
	wrapper, err := googleObject(keys, "installed", "web")
	defer wrapper.wipe()
	if err != nil || len(wrapper) != 1 {
		return nil, errGoogleLegacy
	}
	block := wrapper["installed"]
	if block == nil {
		block = wrapper["web"]
	}
	client, err := googleObject(block, "client_id", "client_secret", "project_id", "auth_uri", "token_uri",
		"auth_provider_x509_cert_url", "redirect_uris", "javascript_origins")
	if err != nil {
		return nil, errGoogleLegacy
	}
	defer client.wipe()
	fields, err := googleObject(token, "refresh_token", "scope", "token_type", "access_token", "expiry_date", "expires_at")
	if err != nil {
		return nil, errGoogleLegacy
	}
	defer fields.wipe()
	if typ := fields["token_type"]; typ != nil && !bytes.Equal(typ, []byte(`"Bearer"`)) {
		return nil, errGoogleLegacy
	}
	// Runtime validates the Google client, refresh token and required service
	// scope. Never forward URLs, access tokens or expiry from the legacy files.
	payload := googleFields{
		"client_id": client["client_id"], "client_secret": client["client_secret"],
		"refresh_token": fields["refresh_token"], "scope": fields["scope"],
	}
	for _, value := range payload {
		if len(value) <= 2 || value[0] != '"' {
			return nil, errGoogleLegacy
		}
	}
	out, err := json.Marshal(payload)
	if err != nil {
		return nil, errGoogleLegacy
	}
	return out, nil
}
