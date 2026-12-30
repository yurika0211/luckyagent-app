package lhcmd

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/signal"

	"golang.org/x/term"

	"github.com/yurika0211/luckyagent-runtime/config"
	"github.com/yurika0211/luckyagent-runtime/credentials"
)

func runCredentialAdd(cmdArgs credentialCommandArgs) error {
	if cmdArgs.kind == credentials.NetEaseMailKind {
		fmt.Fprintln(os.Stderr, "Managed mail: enter account and client_code only as hidden JSON. Use a NetEase client authorization code, not your website password.")
	} else if cmdArgs.kind == "managed_http" {
		fmt.Fprintln(os.Stderr, "仅输入可信的 managed_http JSON。提交即确认 recipe 字段可跨会话按审批检索，请勿包含敏感路径或查询参数。")
	}
	value, err := readCredentialValue()
	if err != nil {
		return err
	}
	defer clearBytes(value)

	store, err := credentials.NewStore(cmdArgs.homeDir)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.PutConfirmed(context.Background(), cmdArgs.id, cmdArgs.kind, cmdArgs.scope, value); err != nil {
		return err
	}
	fmt.Printf("凭据已保存: %s\n", cmdArgs.id)
	return nil
}

func runCredentialList(homeDir string) error {
	store, err := credentials.NewStore(homeDir)
	if err != nil {
		return err
	}
	defer store.Close()
	items, err := store.List(context.Background())
	if err != nil {
		return err
	}
	if len(items) == 0 {
		fmt.Println("暂无凭据")
		return nil
	}
	fmt.Printf("%-24s %-18s %-14s %-14s %s\n", "ID", "KIND", "SCOPE", "STATE", "UPDATED")
	for _, item := range items {
		fmt.Printf("%-24s %-18s %-14s %-14s %s\n", item.ID, item.Kind, item.Scope, item.State, item.UpdatedAt.Local().Format("2006-01-02 15:04:05"))
	}
	return nil
}

func runCredentialRemove(homeDir, id string) error {
	store, err := credentials.NewStore(homeDir)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Delete(context.Background(), id); err != nil {
		return err
	}
	fmt.Printf("凭据已删除: %s\n", id)
	return nil
}

type credentialCommandArgs struct {
	homeDir string
	id      string
	kind    string
	scope   string
}

func readCredentialValue() ([]byte, error) {
	fd := int(os.Stdin.Fd())
	if !term.IsTerminal(fd) {
		return nil, fmt.Errorf("credential input requires an interactive TTY")
	}
	fmt.Fprint(os.Stderr, "Credential value: ")
	value, err := term.ReadPassword(fd)
	fmt.Fprintln(os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("read credential value: %w", err)
	}
	trimmed := bytes.TrimSpace(value)
	if len(trimmed) == 0 {
		clearBytes(value)
		return nil, fmt.Errorf("credential value is required")
	}
	valueCopy := append([]byte(nil), trimmed...)
	clearBytes(value)
	return valueCopy, nil
}

func clearBytes(value []byte) {
	for i := range value {
		value[i] = 0
	}
}

func runCredentialLogin(ctx context.Context, id string) error {
	if !term.IsTerminal(int(os.Stdin.Fd())) || !term.IsTerminal(int(os.Stderr.Fd())) {
		return fmt.Errorf("OAuth login requires an interactive terminal")
	}
	if _, err := credentials.ValidateID(id); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "仅提交自己确认的公开客户端 JSON。recipe 字段可经审批检索。请核对服务商和最小授权范围，成功后替换同名凭据。不要输入令牌或客户端密钥。")
	input, err := readCredentialValue()
	if err != nil {
		return err
	}
	defer clearBytes(input)
	mgr, err := config.NewManager()
	if err != nil {
		return err
	}
	store, err := credentials.NewStore(mgr.HomeDir())
	if err != nil {
		return err
	}
	defer store.Close()
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	err = store.AuthorizeHTTP(ctx, id, input, func(link string) error {
		_, err := fmt.Fprintln(os.Stderr, "请在本机浏览器打开以下一次性链接。不要转发。三分钟后过期，按 Ctrl+C 取消。\n"+link)
		return err
	})
	if err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "OAuth 授权完成，凭据已加密保存。")
	return nil
}
