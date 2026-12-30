//go:build linux

package lhcmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	plugins "github.com/yurika0211/luckyagent-plugins"
)

const (
	fakeGoogleClient  = `{"installed":{"client_id":"FAKE-id.apps.googleusercontent.com","client_secret":"FAKE-secret","token_uri":"https://ignored.invalid/oauth","redirect_uris":["http://localhost"]}}`
	fakeGmailToken    = `{"refresh_token":"FAKE-refresh","scope":"https://www.googleapis.com/auth/gmail.modify https://www.googleapis.com/auth/gmail.send https://www.googleapis.com/auth/userinfo.email","token_type":"Bearer","access_token":"FAKE-access","expiry_date":1}`
	fakeCalendarToken = `{"refresh_token":"FAKE-refresh","scope":"https://www.googleapis.com/auth/calendar.events https://www.googleapis.com/auth/calendar.readonly https://www.googleapis.com/auth/userinfo.email","token_type":"Bearer","access_token":"FAKE-access","expires_at":1}`
)

func TestGoogleLegacyDecoding(t *testing.T) {
	payload, err := decodeGoogleLegacy([]byte(fakeGoogleClient), []byte(fakeGmailToken))
	var fields map[string]string
	if err != nil || json.Unmarshal(payload, &fields) != nil || len(fields) != 4 ||
		fields["client_id"] != "FAKE-id.apps.googleusercontent.com" || fields["client_secret"] != "FAKE-secret" ||
		fields["refresh_token"] != "FAKE-refresh" || !strings.Contains(fields["scope"], "gmail.modify") {
		t.Fatal("expected exactly the four OAuth import fields")
	}
	for name, pair := range map[string][2]string{
		"mixed clients":    {strings.Replace(fakeGoogleClient, "{", `{"web":{},`, 1), fakeGmailToken},
		"duplicate client": {strings.Replace(fakeGoogleClient, `"client_id"`, `"client_id":"x","client_id"`, 1), fakeGmailToken},
		"unknown field":    {fakeGoogleClient, strings.Replace(fakeGmailToken, "{", `{"token_uri":"https://ignored.invalid",`, 1)},
		"duplicate token":  {fakeGoogleClient, strings.Replace(fakeGmailToken, "{", `{"refresh\u005ftoken":"x",`, 1)},
		"trailing data":    {fakeGoogleClient, fakeGmailToken + "{}"},
		"wrong token type": {fakeGoogleClient, strings.Replace(fakeGmailToken, "Bearer", "Basic", 1)},
		"missing scope":    {fakeGoogleClient, `{"refresh_token":"FAKE-refresh"}`},
		"malformed scope":  {fakeGoogleClient, `{"refresh_token":"FAKE-refresh","scope":[]}`},
		"no refresh token": {fakeGoogleClient, `{"access_token":"FAKE-access","scope":"gmail"}`},
		"case mismatch":    {fakeGoogleClient, strings.Replace(fakeGmailToken, "refresh_token", "Refresh_Token", 1)},
	} {
		data, err := decodeGoogleLegacy([]byte(pair[0]), []byte(pair[1]))
		if data != nil || !errors.Is(err, errGoogleLegacy) {
			t.Errorf("unsafe input accepted or wrong error for %s", name)
		}
	}
}

func TestGoogleLegacyFileSafety(t *testing.T) {
	for _, test := range []string{"symlink home", "symlink dir", "symlink key", "hard link", "fifo", "oversize", "open dir", "open key", "open token", "ambiguous keys"} {
		t.Run(test, func(t *testing.T) {
			home := t.TempDir()
			dir := filepath.Join(home, ".gmail-mcp")
			key, token := filepath.Join(dir, "oauth-keys.json"), filepath.Join(dir, "token.json")
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			must(os.Mkdir(dir, 0700))
			must(os.WriteFile(key, []byte(fakeGoogleClient), 0600))
			must(os.WriteFile(token, []byte(fakeGmailToken), 0600))
			if _, err := readGoogleLegacy(home, "gmail-managed"); err != nil {
				t.Fatal("valid private fixture denied", err)
			}
			switch test {
			case "symlink home":
				link := filepath.Join(t.TempDir(), "alias")
				must(os.Symlink(home, link))
				home = link
			case "symlink dir":
				must(os.Rename(dir, dir+".saved"))
				must(os.Symlink(dir+".saved", dir))
			case "symlink key":
				must(os.Rename(key, key+".saved"))
				must(os.Symlink(key+".saved", key))
			case "hard link":
				must(os.Link(token, token+".alias"))
			case "fifo":
				must(os.Rename(token, token+".saved"))
				must(unix.Mkfifo(token, 0600))
			case "oversize":
				must(os.WriteFile(token, []byte(fakeGmailToken+strings.Repeat(" ", maxGoogleFile)), 0600))
			case "open dir":
				must(os.Chmod(dir, 0755))
			case "open key":
				must(os.Chmod(key, 0644))
			case "open token":
				must(os.Chmod(token, 0640))
			case "ambiguous keys":
				must(os.WriteFile(filepath.Join(dir, "credentials.json"), []byte(fakeGoogleClient), 0600))
			}
			if data, err := readGoogleLegacy(home, "gmail-managed"); data != nil || !errors.Is(err, errGoogleLegacy) {
				t.Fatal("unsafe source accepted or wrong error")
			}
		})
	}
}

func googleCLI(t *testing.T, success bool, args ...string) string {
	t.Helper()
	root := newRootCmd()
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	root.SilenceUsage = true
	root.SetArgs(append([]string{"credential"}, args...))
	err := root.Execute()
	if strings.Contains(out.String(), "FAKE-") || strings.Contains(fmt.Sprint(err), "FAKE-") {
		t.Fatal("credential was echoed")
	}
	if (err == nil) != success {
		t.Fatalf("unexpected result for credential %s: %v", args[0], err)
	}
	return out.String()
}

func TestGoogleImportCLI(t *testing.T) {
	for _, tc := range []struct{ name, dir, purpose, permission, keys, client, token, wrong string }{
		{"gmail-managed", ".gmail-mcp", "gmail-read", "google_gmail.read", "gcp-oauth.keys.json", fakeGoogleClient, fakeGmailToken, fakeCalendarToken},
		{"google-calendar-managed", ".google-calendar-mcp", "calendar-read", "google_calendar.read", "credentials.json", strings.Replace(fakeGoogleClient, "installed", "web", 1), fakeCalendarToken, fakeGmailToken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("GMAIL_TOKEN_PATH", filepath.Join(home, "ignored"))
			t.Setenv("GCAL_MCP_HOME", filepath.Join(home, "ignored"))
			dir := filepath.Join(home, tc.dir)
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			write := func(path, value string) {
				t.Helper()
				if err := os.WriteFile(path, []byte(value), 0600); err != nil {
					t.Fatal(err)
				}
			}
			key, token := filepath.Join(dir, tc.keys), filepath.Join(dir, "token.json")
			write(key, tc.client)
			write(token, tc.token)
			src := t.TempDir()
			write(filepath.Join(src, "plugin.json"), fmt.Sprintf(`{"name":%q,"version":"1.0.0","credential_requirement":{"kind":"managed_http","scope":%q,"service":%q,"field":"access_token","purpose":%q,"permission":%q}}`, tc.name, tc.name, tc.name, tc.purpose, tc.permission))
			mgr, err := plugins.NewManager(filepath.Join(home, ".luckyagent", "plugins"))
			if err != nil {
				t.Fatal(err)
			}
			install := func(trust bool) string {
				t.Helper()
				item, err := mgr.Install(t.Context(), src, plugins.InstallOptions{Trust: trust, Replace: true})
				if err != nil {
					t.Fatal(err)
				}
				return item.Entry.Digest
			}
			run := func(success bool, digest string) {
				t.Helper()
				googleCLI(t, success, "import-google", tc.name, "primary", "--digest", digest, "--confirm")
			}
			run(false, install(false))
			digest := install(true)
			if err := mgr.Enable(tc.name, false); err != nil {
				t.Fatal(err)
			}
			run(false, digest)
			if err := mgr.Enable(tc.name, true); err != nil {
				t.Fatal(err)
			}
			run(false, "stale")
			googleCLI(t, false, "import-google", tc.name, "primary", "--digest", digest)
			googleCLI(t, false, "import-google", tc.name, "primary", "--confirm")
			googleCLI(t, false, "import-google", tc.name, "primary", "--digest", digest, "--confirm", "--file", "FAKE-path")
			googleCLI(t, false, "import-google", "gmail", "primary", "--digest", digest, "--confirm")
			write(token, tc.wrong)
			run(false, digest)
			write(token, tc.token)
			run(true, digest)
			run(false, digest)
			for path, expected := range map[string]string{key: tc.client, token: tc.token} {
				got, err := os.ReadFile(path)
				if err != nil || string(got) != expected {
					t.Fatal("source modified")
				}
			}
			// The original two private files are outside this synthetic vault.
			// The CLI must never leave the plaintext fixture in the database.
			db, err := os.ReadFile(filepath.Join(home, ".luckyagent", "runtime", "credentials.db"))
			if err != nil || len(db) == 0 || bytes.Contains(db, []byte("FAKE-")) {
				t.Fatal("missing encrypted store or plaintext fixture in database")
			}
			check := func(bound bool) {
				t.Helper()
				var result struct {
					Bound bool
					State string
					Kind  string
				}
				out := googleCLI(t, true, "binding", tc.name)
				if json.Unmarshal([]byte(out), &result) != nil || result.Bound != bound || result.Kind != "managed_http" || (!bound && result.State != "unbound") {
					t.Fatal("unexpected binding state")
				}
			}
			check(false)
			googleCLI(t, true, "bind", tc.name, "primary", "--digest", digest, "--scope", tc.name, "--confirm")
			check(true)
			googleCLI(t, true, "unbind", tc.name)
			googleCLI(t, true, "revoke", "primary")
			run(false, digest) // Import must not reactivate a revoked ID.
			googleCLI(t, false, "bind", tc.name, "primary", "--digest", digest, "--scope", tc.name, "--confirm")
		})
	}
}
