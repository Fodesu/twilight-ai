# Local Agent

A local coding agent built on Twilight Agent Core, with a Go daemon and a Rust
CLI/TUI. The terminal client uses ratatui. Connect RPC carries commands,
recoverable transcript pages, and provisional execution progress.

## Domain boundaries

| Directory | Responsibility |
| --- | --- |
| `cmd/agentd` | Provider configuration, process lifecycle, local listener |
| `config` | Shared configuration schema, environment precedence, credential lookup |
| `server/localapp` | Workspace, session activation, prompt assembly, tools, application commands |
| `server/connectrpc` | Connect procedure handlers and transport conversion |
| `server/storage` | Durable artifact bindings, execution leases, versioned presets |
| `proto/twilight/agent/v1` | Client/server service contract |
| `cli` | CLI commands, stream reconnect, terminal interaction, viewport rendering |

Agent Core owns session facts, turn transitions, approval decisions, execution
fencing, and context compaction. Presentation state stays in the client. The
application reuses Core's filestore and the executable adapters currently in
`agentcore/testutil/local` and `agentcore/testutil/sdkconv`.

The service uses typed protobuf request and response messages over Connect RPC.
Go generates the server-side messages from the proto, and the Rust CLI generates
its Connect client at build time with the official Rust ConnectRPC runtime.
Stable RPC fields have concrete types. Open-ended tool arguments and provider
usage metadata use nested `google.protobuf.Struct` values. The local application
keeps its internal map-based handlers, with conversion confined to the Connect
boundary.

## Build and start

Use the Go version required by the repository and Rust 1.89 or newer.
Install `ast-grep` and `rg` on the daemon's PATH. Building the Rust CLI also
requires `protoc` on `PATH`.
The local process and file-lock adapters target macOS and Linux.

```sh
go build -o /tmp/twilight-agentd ./agent/cmd/agentd
cargo build --release --manifest-path agent/cli/Cargo.toml

agent/cli/target/release/twilight-agent login --provider openai-responses --model MODEL_ID
# Enter the API key at the hidden prompt.
/tmp/twilight-agentd --workspace .
```

In another terminal, from the repository root, start the TUI.

```sh
agent/cli/target/release/twilight-agent
```

The listener defaults to `127.0.0.1:7337`. Use `agentd --listen` and client
`--rpc` or `TWILIGHT_AGENT_RPC` to change it. The client connects directly,
bypassing HTTP proxy settings. Keep the listener on a trusted local interface.

The daemon automatically saves session history, tool results, approvals, titles,
and model settings under `~/.config/twilight/session/`, or
`$XDG_CONFIG_HOME/twilight/session/` when set. Existing default stores are
connected through a symlink at the new path on first startup.
`data_dir`, `--data-dir`, `TWILIGHT_AGENT_DATA_DIR`, or `TWILIGHT_AGENT_HOME`
overrides the default. A data directory binds to one canonical workspace when
provider execution is enabled.
Use a separate data directory and listener for each concurrently open workspace.

### Providers

| `TWILIGHT_AGENT_PROVIDER` | Twilight provider | Credential |
| --- | --- | --- |
| `openai-responses` (default), `openai` | OpenAI Responses | `OPENAI_API_KEY` |
| `openai-completions` | OpenAI-compatible Chat Completions | `OPENAI_API_KEY` |
| `anthropic` | Anthropic Messages | `ANTHROPIC_API_KEY` |

Set `TWILIGHT_AGENT_BASE_URL` for a compatible endpoint. The model ID selects the
provider's actual model. Credentials stay in provider clients. Session and
transcript commands remain available before a model is configured.

## Login and configuration

`login` saves a provider API key and the selected connection locally. It works
while the daemon is stopped. The provider validates the key on the next API
request. Supported providers are `openai-responses`, `openai-completions`, and
`anthropic`. `openai` selects `openai-responses`.

```sh
agent/cli/target/release/twilight-agent login --provider anthropic --model MODEL_ID
agent/cli/target/release/twilight-agent login --status
agent/cli/target/release/twilight-agent logout

# Compatible endpoints
agent/cli/target/release/twilight-agent login \
  --provider openai-completions --model MODEL_ID --base-url https://example.com/v1

# Scripts can pipe a key from a secret manager.
secret-manager-command | agent/cli/target/release/twilight-agent login \
  --provider openai-responses --model MODEL_ID --api-key-stdin

agent/cli/target/release/twilight-agent config init
agent/cli/target/release/twilight-agent config path
agent/cli/target/release/twilight-agent config show
```

`config init` creates defaults when the file is absent. `login` also creates the
file when needed. `config show` prints effective settings with environment
overrides. `login --status` reports the active connection and credential source.
Switching providers through `login --provider` starts with that provider's default
endpoint and an empty model. Supply `--model` and optionally `--base-url` for the
new connection. Logging in again to the same provider retains its settings.

Both programs read `~/.config/twilight/config.json` on macOS and Linux.
Setting `XDG_CONFIG_HOME` selects `$XDG_CONFIG_HOME/twilight/config.json`.
`TWILIGHT_AGENT_CONFIG` or `--config PATH` selects another file in both programs.
An explicitly selected file must exist for normal startup. `login` and
`config init` can create it.

```json
{
  "provider": "openai-responses",
  "model": "MODEL_ID",
  "base_url": "",
  "key": "",
  "rpc": "http://127.0.0.1:7337",
  "listen": "127.0.0.1:7337",
  "data_dir": "",
  "workspace": ".",
  "context_window": 128000
}
```

An empty `base_url` uses the provider default. An empty `data_dir` uses the
default agent data directory. Relative paths resolve against the process's
working directory. `rpc` controls the client connection and `listen` controls
the daemon socket. Set both when changing the listening port.

Precedence is command-line flags, environment variables, configuration file,
then built-in defaults.

| Configuration field | Environment override |
| --- | --- |
| `provider` | `TWILIGHT_AGENT_PROVIDER` |
| `model` | `TWILIGHT_AGENT_MODEL` |
| `base_url` | `TWILIGHT_AGENT_BASE_URL` |
| `key` | `TWILIGHT_AGENT_KEY` |
| `rpc` | `TWILIGHT_AGENT_RPC` |
| `listen` | `TWILIGHT_AGENT_LISTEN` |
| `data_dir` | `TWILIGHT_AGENT_DATA_DIR` |
| `workspace` | `TWILIGHT_AGENT_WORKSPACE` |
| `context_window` | `TWILIGHT_AGENT_CONTEXT_WINDOW` |

`TWILIGHT_AGENT_HOME` also sets `data_dir`. `TWILIGHT_AGENT_DATA_DIR` takes
precedence over that alias. `context_window` requires a positive integer.
API key precedence is the active provider's `OPENAI_API_KEY` or
`ANTHROPIC_API_KEY`, then `TWILIGHT_AGENT_KEY`, then the configuration's `key`,
then the credential saved by `login`. An empty configuration `key` uses the
saved login credential. Environment values are used literally, including an
explicitly empty value.

The `key` field accepts a literal API key or an environment reference, for
example `"key": "${MY_MODEL_KEY}"`. `config show` displays a configured key as
`[redacted]`. `login --status` reports the credential source. `login` and
`logout` manage `credentials.json`. A configured `key` supplies credentials
independently of that login store.
RPC commands and the TUI use the running daemon's provider credentials. Key
references are resolved by the daemon and local configuration/authentication
commands. The client's terminal can connect using its RPC settings.

String settings expand `${VAR}` references after flags and environment overrides
have been applied. For example, `"workspace": "${HOME}/Project/my-app"` and
`"base_url": "${MODEL_API_URL}"` read the named environment variables.
An unset variable or malformed reference produces a startup error identifying
the field. Unset-variable errors also name the variable. Expansion performs one
pass. The JSON `context_window` field remains a number and supports its
environment override.

`agentd` writes application and HTTP server diagnostics to stderr. Redirect
stderr to collect server logs, for example `agentd 2>>agentd.log`.

Login credentials live in `credentials.json` beside the selected config file, keyed
by provider and endpoint. Configurations in the same directory share this
credential store. Files written by the client use mode `0600`. Newly created
configuration directories use `0700`. Writes use a directory-scoped writer lock
and atomic file replacement. Start or restart `agentd` after login, logout, or
configuration changes. Settings are loaded at process startup.

## CLI

```sh
agent/cli/target/release/twilight-agent status
agent/cli/target/release/twilight-agent new
agent/cli/target/release/twilight-agent sessions
agent/cli/target/release/twilight-agent resume
agent/cli/target/release/twilight-agent resume SESSION_ID
agent/cli/target/release/twilight-agent run 'Inspect this repository'
agent/cli/target/release/twilight-agent run 'Fix the parser and validate' --yes
agent/cli/target/release/twilight-agent run 'Explain the parser' --json
agent/cli/target/release/twilight-agent --session SESSION_ID tui
agent/cli/target/release/twilight-agent --session SESSION_ID send 'Check error paths'
agent/cli/target/release/twilight-agent --session SESSION_ID send 'Focus on cancellation' --steer
agent/cli/target/release/twilight-agent --session SESSION_ID transcript
agent/cli/target/release/twilight-agent --session SESSION_ID approve RESPONSE_ID
agent/cli/target/release/twilight-agent --session SESSION_ID approve RESPONSE_ID --reject
agent/cli/target/release/twilight-agent --session SESSION_ID cancel
agent/cli/target/release/twilight-agent search -p 'fn $NAME($$$ARGS) { $$$BODY }' -l rust agent/cli/src
```

`TWILIGHT_AGENT_SESSION` also selects a session. `run` prints committed assistant
messages as they become durable. `--json` emits newline-delimited snapshots and
provisional token events. Streams reconnect from the last delivered durable
offset. Ctrl+C cancels the turn.

`resume` opens the searchable session picker. Type a title or ID, use ↑↓ to
choose, and Enter to restore the conversation and its model settings. Esc exits
the picker. Passing `SESSION_ID`, `--session`, or `TWILIGHT_AGENT_SESSION`
resumes that session directly.

Transcript pages carry up to 4 MiB of entries, with a maximum of 1,000 entries
per unary request and 200 per stream page. Clients continue with `nextOffset`.

A run awaiting approval exits with the session ID, request details, and approval
command. Approving it lets the daemon continue the session. `--yes` approves
all requested tools during that invocation.

### Shell completion

`completions SHELL` writes a completion script to stdout. Supported shells are
`zsh`, `bash`, `fish`, `powershell`, and `elvish`. Scripts are generated from the
CLI's command definitions and cover subcommands, options, and file paths.
Generation works before configuring or starting the daemon.

Enable completion in the current shell from the repository root.

```zsh
# Zsh
autoload -Uz compinit && compinit
source <(agent/cli/target/release/twilight-agent completions zsh)
```

```bash
# Bash
source <(agent/cli/target/release/twilight-agent completions bash)
```

```fish
# Fish
agent/cli/target/release/twilight-agent completions fish | source
```

For subsequent terminals, add the matching initialization to `~/.zshrc`,
`~/.bashrc`, or `~/.config/fish/config.fish`, using an absolute executable path
or `twilight-agent` from PATH. Regenerate or reload completion after upgrading
the CLI.

## TUI

| Input | Action |
| --- | --- |
| Enter | Submit a message |
| Alt+Enter, Shift+Enter | Insert a newline when supported by the terminal |
| Bracketed paste | Insert multiline text |
| Left/Right, Home/End, Backspace/Delete | Edit Unicode text |
| Ctrl+Backspace, Ctrl+W, Alt+Backspace | Delete the previous Unicode word and trailing whitespace |
| Command+Delete (macOS), Ctrl+U | Delete from the cursor to the start of the current line |
| Command+Forward Delete (macOS) | Delete from the cursor to the end of the current line |
| Ctrl+P / Ctrl+N | Navigate input history |
| Up/Down, PgUp/PgDn, mouse wheel | Scroll transcript |
| Ctrl+Home / Ctrl+End | Jump to beginning / follow latest output |
| `y` / `n` with an empty editor | Approve / reject the first pending tool |
| Esc, Ctrl+C | Cancel active work and withdraw queued inputs |
| Ctrl+Q | Exit |
| `/` followed by text | Preview and fuzzy-match slash commands |
| Up/Down with a selector open | Navigate matching choices |
| Tab / Enter / Esc with a selector open | Complete / select / dismiss |
| `/theme` | Preview and choose a color theme |
| `/model` | Discover, search, and choose a provider model |
| `/effort` | Choose model reasoning intensity |
| `/title` / `/title TEXT` | Generate a session title / rename the session |
| F2 | Open or close warning details |
| Ctrl+O | Expand or collapse tool details and retained output |
| Up/Down, PgUp/PgDn, mouse wheel in warning details | Scroll warnings |
| Esc in warning details | Close the warning panel |
| `/new` | Create a session |
| `/resume`, `/sessions` | Search saved sessions by title or ID, newest first. Use ↑↓ and Enter to resume, Tab to complete, Esc to close |
| `/resume SESSION_ID` | Resume a session directly |
| `/steer MESSAGE` | Deliver input to the active turn |
| `/cancel`, `/help`, `/quit`, `/exit` | Session and interface commands |

User messages use a shaded background, a left border, and horizontal and
vertical padding. Assistant responses show their text directly. Streaming and
saved messages use the same layout, with rendering limited to the viewport.

Slash commands and model, effort, and theme selectors support case-insensitive
fuzzy matching. Matches in names rank above description matches. For example,
`/mdl` completes to `/model`, `/model g62a` matches `gpt-6.2-astra`, and
`/theme tkn` matches `tokyo-night`. Tab completes the highlighted result and
Enter selects it.

The two-line status bar shows model and reasoning effort, workspace, and session
title above shortcuts and any active warning count. Its position is configured
with `tui.status_position` in the shared `config.json`. Values are `bottom`
(default) and `top`. The client reads this setting at startup.

```json
{
  "tui": {
    "status_position": "bottom"
  }
}
```

The TUI keeps status content, component rendering, and named screen regions in
separate modules. Screen placement is resolved by `ui/layout.rs`. Status
rendering receives presentation data and an allocated rectangle.

Modified deletion keys use the progressive keyboard protocol where supported.
Legacy terminal sequences Ctrl+H and Ctrl+W delete the previous word, and
Ctrl+U deletes to the line start. Command combinations require the terminal to
forward them to the application.

Titles are generated from
the first message after the first completed turn, using a separate provider
request with a 20-second timeout. Generation failures use the first message as
a fallback and appear in warning details. Titles persist across restarts, and
manual renames take precedence over an in-progress generation.

`/theme` previews the highlighted theme across the interface. Enter applies and
saves it. Esc restores the current theme. Available themes are `twilight`
(default), `catppuccin-mocha`, `catppuccin-macchiato`, `catppuccin-frappe`,
`catppuccin-latte`, `tokyo-night`, `gruvbox`, `paper`, and `terminal`.
The Catppuccin themes use the official palette. `/theme catpp` and
`/theme catppuccin` also select Mocha.
`TWILIGHT_AGENT_THEME` overrides the saved startup preference. Preferences live
in `~/.config/twilight/theme`, or `$XDG_CONFIG_HOME/twilight/theme` when set.
`TWILIGHT_AGENT_UI_CONFIG` overrides the preference directory.

`/model MODEL_ID` also accepts model IDs entered directly. Discovery uses the
daemon's configured provider connection. Discovery uses an in-memory and durable
cache under `data_dir/records/model-catalogs`. Catalogs are partitioned by
provider, endpoint, and a credential fingerprint. The default TTL is one hour.
Expired catalogs are returned immediately while one shared background fetch
refreshes them. Failed discovery retains existing data and backs off for one
minute. Cold discovery has a 15-second timeout. Session changes retain the
client's model list, and reopening the selector consults the daemon cache.
Model and reasoning selections are
stored per session, survive daemon restarts, and apply to the next turn.
Changing models resets reasoning to its provider default. `/effort` offers
`default`, `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, and `max`.
The provider determines which levels each model supports. `/effort default`
restores provider defaults.

Tool calls and results share a stable call identity and update the same history
entry. Adjacent reads, listings, and searches form exploration groups. Commands
show their exit status and a three-line output tail. Edits show added and removed
text. Ctrl+O expands tool details and retained output. ANSI control sequences in
tool output are stripped before rendering. Approval prompts show the action and
target, with edit details available through Ctrl+O.

Scrolling up holds the viewport
while new output arrives. Prefix row counts and binary search select visible
lines. Appending measures new lines, and resizing rebuilds wrapping. Bounded
channels, limited update batches, and a bounded provisional text tail keep token
traffic from monopolizing keyboard handling.

The server checks the durable ledger head before refreshing a watcher. An
unchanged head skips projection folding and transcript materialization. Token
progress travels independently of durable snapshot refreshes.

## Tools and context

| Tool | Behavior |
| --- | --- |
| `list_files` | Directory discovery, up to 500 entries |
| `read_file` | UTF-8 text, numbered lines, 1-based offset, up to 500 lines and 32 KiB |
| `ast_search` | Structural ast-grep patterns, language, workspace-relative path |
| `search_text` | Ripgrep regex search with line numbers |
| `read_output` | Saved command output, byte offsets, 32 KiB pages |
| `edit_file` | Exact single-occurrence replacement or exclusive creation |
| `shell` | Workspace command, 120-second timeout, process-group cancellation |

`edit_file` and `shell` require approval and forbid automatic replay. File
operations use `os.Root` for workspace-relative access. Edits publish through a
temporary sibling, check for changes before replacement, and sync the file and
parent directory. Cross-process editors can still race the final check and
rename. Shell commands run with the daemon user's process permissions.

Commands return up to 32 KiB inline. Longer output is retained up to 8 MiB and
exposed through `read_output`. Further bytes are drained and counted as
discarded. Read and search results use bounded output. Directory listing
currently exposes its first 500 entries.

The compact tool catalog is disclosed up front. File/output pagination provides
incremental access to larger data. Root `AGENTS.md` and tool contracts are frozen
with each preset version. Model history preserves provider call IDs and
reasoning metadata needed for subsequent requests.

`--context-window` defaults to 128000. The initial budget estimates tokens from
serialized request bytes divided by two, reserves 8192 output tokens and 4096
safety tokens, and triggers Core compaction while retaining six recent entries
with tool-call closure. Summaries have a 4096-token output budget.

Sessions, inputs, approvals, and execution records survive daemon restarts.
Recovery retries while a crashed process's lease remains live. Core replay
policies govern ambiguous interrupted effects. Submitted input IDs support
idempotent retries.

## Validation and performance

```sh
go test -race ./agent/...
go test ./agentcore/... ./provider/openai/... ./provider/anthropic/...
cargo test --release --manifest-path agent/cli/Cargo.toml -- --nocapture
cargo clippy --manifest-path agent/cli/Cargo.toml --all-targets -- -D warnings
(cd agent && mise exec buf@1.74.0 -- buf lint)
TWILIGHT_AGENT_TEST_CLI="$PWD/agent/cli/target/release/twilight-agent" \
  go test ./agent/server/localapp -run TestProviderStreamOverConnect -v
TWILIGHT_AGENT_TEST_CLI="$PWD/agent/cli/target/release/twilight-agent" \
  go test -race ./agent/cmd/agentd -run TestLoginAndConfiguration -v
```

Feature tests cover RPC-to-provider streaming, tool execution and approval,
rejection, concurrent inputs, input deduplication, cancellation, durable restart,
process-kill recovery, context compaction, workspace boundaries, and output
paging, model selection, reasoning settings, and session-setting persistence.
The CLI/daemon login feature check covers private credential persistence,
configuration-based startup and RPC routing, provider authentication,
environment overrides, restart, endpoint isolation, and logout.
Ratatui feature checks exercise slash selectors, live theme previews, Unicode
editing, and rendering at multiple terminal sizes. Durable adapters also run
Core's storage contract suites.

The Rust release test loads 300,000 transcript lines and reports initial layout,
1,000 viewport-render timings, and p50/p95. It renders an 80×24 Ratatui buffer.
Terminal I/O, model latency, and coding-task success require separate
measurements. Codex-level harness performance remains a target for measured
iteration.

Further iterations include tokenizer-backed budgeting, nested workspace
instructions, dynamic discovery for larger tool catalogs and MCP, Markdown and
diff rendering, external-editor integration, daemon startup
management, and directory-list pagination.
