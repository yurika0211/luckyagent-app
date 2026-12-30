# Plugin application integration

`cli/lhcmd/plugin_cmd.go` provides `lh plugin list/show/validate/search/install/
update/enable/disable/remove`. Management uses `luckyagent-plugins` directly;
it never constructs an Agent, executes plugin scripts or connects MCP.
State lives under `${runtimeHome}/plugins`. Running instances use a startup
snapshot, so management changes require restart.

```bash
lh plugin install https://github.com/yurika0211/luckyagent-plugins.git --ref v0.1.0 --subdir examples/starter
lh plugin list
lh plugin show starter --json
lh plugin search review --marketplace /path/to/marketplace.json
```

The public Agent loads installed commands, Skills, instruction presets, native
hooks and trusted MCP declarations through `NewWithDependencies`; the default
application `bootstrap.New` activates prepared services explicitly. Plugins do
not introduce configuration keys or change the loose Skills directory.

CLI REPL and Telegram/QQ command routing recognize `/plugin:command` before
rejecting unknown built-in commands. Arguments retain case and punctuation;
the Agent expands `$ARGUMENTS` as prompt text and preserves the turn's scope,
attachments, session, reply context and delivery instructions. Existing transport
modules require no plugin dependency.

`GET /api/v1/commands` includes loaded plugin commands with `group: "plugins"`.
`POST /api/v1/commands` accepts `command`, `args` and optional `session_id`;
the command may have a leading slash. It runs the Agent Loop with configured
limits and approvals, creates a session when omitted and returns 404 for an
unknown supplied session. Results include `command`, `ok`, `output` and
`session_id`; loop failures use HTTP 200 with `ok: false`. API authentication
is unchanged. For attachments and per-request chat options use the regular
chat endpoints with `/plugin:command arguments` as the message.

Execution trust (`--trust`) is required for MCP, hooks and skill scripts.
Updates do not inherit trust for changed content. The Agent enforces tool
approval, sandbox restrictions, parent limits and cancellation. This release
supports an explicit subset of Codex/Claude manifests; it does not implement
their full hook protocols, LSP or OAuth.

## HTTP plugin management

The Android client uses the following authenticated routes, registered by
`apiapp/plugin_management.go` under the same transport policy as other APIs:

| Method | Route | Operation |
| --- | --- | --- |
| GET | `/api/v1/plugins` | Verified installed inventory, including disabled and damaged entries |
| POST | `/api/v1/plugins` | Install `{source, ref?, subdir?, trust?}` |
| GET | `/api/v1/plugins/{name}` | Inspect one installed plugin |
| POST | `/api/v1/plugins/{name}/enable` | Save enabled state |
| POST | `/api/v1/plugins/{name}/disable` | Save disabled state |
| POST | `/api/v1/plugins/{name}/update` | Reinstall recorded source with `{trust:false}` by default |
| DELETE | `/api/v1/plugins/{name}` | Remove installation registration; retain immutable cache |

Inventory is `{plugins:[...], count:N, changes_require_restart:true}`. Entries
include name/version/description, source/ref/revision/subdir/digest/installed_at,
enabled/trusted/requires_trust, contribution names (`skills`, `commands`, `agents`,
`mcp_servers`), `hook_count`, and optional `error`. Prompt contents, hook commands,
MCP environment and credentials are omitted; source URL userinfo/query/fragment
are redacted. A missing installation directory returns an empty inventory without
creating directories. An unreadable installation index returns an error; individual
damaged bundles stay visible with their error so they can be removed or updated.

Mutation responses include `action`, `name`, optional `plugin`,
`runtime_restart_required:true` and `message`. Install returns 201; other successful
operations return 200. Missing plugins return 404; unsupported methods return 405;
invalid requests return 400, oversized JSON 413 and unsupported media types 415;
a busy manager or conflicting trust/digest returns 409.
Storage failures return 500 and operation deadlines return 504. Install JSON is
limited to 16 KiB, update JSON to 4 KiB; Git/copy operations have a 90 second deadline.

Local paths refer to the server filesystem. `trust` defaults to false on every
install/update, and an update retains a manually disabled state. Executable MCP
and hook plugins installed without trust remain disabled. Pure prompt plugins can
be enabled without execution trust. These endpoints never execute the installed
plugin or reload the Agent; restart each running API/gateway instance to apply
changes. No configuration keys were added.

Validation from this module, using published module pins or a local workspace:

```bash
go test -race ./cli/lhcmd ./apiapp -run TestPlugin
go test -race ./channelapp/telegram ./channelapp/qqofficial
```

The launcher repository maintains the full user guide in `docs/plugin-module.md`
and HTTP request/response examples in `docs/API.md`.

## Local Google OAuth import

Use a reviewed, trusted and enabled `gmail-managed` or
`google-calendar-managed` bundle. These are separate from the native Gmail
and Calendar plugins. Import does not run either native plugin or contact
Google. Never pass tokens, client secrets or file paths on the command line.

| Bundle and binding scope | Source under the current user's home |
| --- | --- |
| `gmail-managed` | `~/.gmail-mcp/` |
| `google-calendar-managed` | `~/.google-calendar-mcp/` |

On Linux or WSL2 with `openat2`, use a canonical absolute home path owned
by the current user and not writable by others. Use a private directory
(`0700`) containing `token.json` and exactly one of `gcp-oauth.keys.json`,
`credentials.json`, or `oauth-keys.json`. Files must be private, user-owned,
regular and at most 64 KiB each. Use `0600`. The importer refuses symlinks,
hard-linked files and ambiguous client files. Native plugin path overrides
are ignored.

Use the original Google client JSON with one `installed` or `web` object.
The token file must have a refresh token and a space-separated scope string
with a matching Google read grant. Only `client_id`, `client_secret`,
`refresh_token` and `scope` reach the encrypted store. Access tokens,
expiry data and client-supplied endpoints are discarded. Unknown or duplicate
fields are rejected. Import does not narrow the original Google authorization,
which can include write scopes.

Review the installed digest and requested operation with `binding`. Use a
new credential ID. Substitute the reviewed digest in both commands below.
The Calendar flow uses `google-calendar-managed` for both plugin and scope
and a separate ID.

```sh
lh credential binding gmail-managed
lh credential import-google gmail-managed my-gmail --digest '<reviewed-digest>' --confirm
lh credential bind gmail-managed my-gmail --digest '<reviewed-digest>' --scope gmail-managed --confirm
```

Import leaves the original files and existing credentials untouched. Binding
is a separate local CLI decision. It grants no other connection access and
does not approve a read request. To remove the local binding, use
`lh credential unbind gmail-managed`. To disable the local managed credential,
use `lh credential revoke my-gmail`. Neither revokes Google's upstream grant
or disables the original plugin.
