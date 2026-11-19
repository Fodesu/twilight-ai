# Local Agent

A local coding agent built on Twilight Agent Core, with a Go daemon and a Rust
CLI/TUI. The terminal client uses ratatui. Connect RPC carries commands,
recoverable transcript pages, and provisional execution progress.

## Domain boundaries

| Directory | Responsibility |
| --- | --- |
| `cmd/agentd` | Provider configuration, process lifecycle, local listener |
| `server/localapp` | Workspace, session activation, prompt assembly, tools, application commands |
| `server/connectrpc` | Connect procedure handlers and transport conversion |
| `server/storage` | Durable artifact bindings, execution leases, versioned presets |
| `proto/twilight/agent/v1` | Client/server service contract |
| `cli` | CLI commands, stream reconnect, terminal interaction, viewport rendering |

Agent Core owns session facts, turn transitions, approval decisions, execution
fencing, and context compaction. Presentation state stays in the client. The
application reuses Core's filestore and the executable adapters currently in
`agentcore/testutil/local` and `agentcore/testutil/sdkconv`.

The initial service uses `google.protobuf.Struct` payloads and the Connect Go
library. Rust implements the Connect JSON envelope, including fragmented stream
frames. The proto declares the service paths. Requests carry camelCase fields.
Payload fields currently rely on server validation and feature tests. Typed
protobuf messages and generated clients are a follow-up protocol improvement.

## Build and start

Use the Go version required by the repository and a Rust toolchain supporting
edition 2024 and let chains. Install `ast-grep` and `rg` on the daemon's PATH.
The local process and file-lock adapters target macOS and Linux.

```sh
go build -o /tmp/twilight-agentd ./agent/cmd/agentd
cargo build --release --manifest-path agent/cli/Cargo.toml

export TWILIGHT_AGENT_PROVIDER=openai-responses
export TWILIGHT_AGENT_MODEL=your-model-id
export OPENAI_API_KEY=your-api-key
/tmp/twilight-agentd --workspace .
```

In another terminal, from the repository root, start the TUI.

```sh
agent/cli/target/release/twilight-agent
```

The listener defaults to `127.0.0.1:7337`. Use `agentd --listen` and client
`--rpc` or `TWILIGHT_AGENT_RPC` to change it. The client connects directly,
bypassing HTTP proxy settings. Keep the listener on a trusted local interface.

The daemon stores state under the OS user configuration directory at
`twilight/agent`. `--data-dir` or `TWILIGHT_AGENT_HOME` overrides it. A data
directory binds to one canonical workspace when provider execution is enabled.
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

## CLI

```sh
agent/cli/target/release/twilight-agent status
agent/cli/target/release/twilight-agent new
agent/cli/target/release/twilight-agent sessions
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

Transcript pages carry up to 4 MiB of entries, with a maximum of 1,000 entries
per unary request and 200 per stream page. Clients continue with `nextOffset`.

A run awaiting approval exits with the session ID, request details, and approval
command. Approving it lets the daemon continue the session. `--yes` approves
all requested tools during that invocation.

## TUI

| Input | Action |
| --- | --- |
| Enter | Submit a message |
| Alt+Enter, Shift+Enter | Insert a newline when supported by the terminal |
| Bracketed paste | Insert multiline text |
| Left/Right, Home/End, Backspace/Delete | Edit Unicode text |
| Ctrl+P / Ctrl+N | Navigate input history |
| Up/Down, PgUp/PgDn, mouse wheel | Scroll transcript |
| Ctrl+Home / Ctrl+End | Jump to beginning / follow latest output |
| `y` / `n` with an empty editor | Approve / reject the first pending tool |
| Esc, Ctrl+C | Cancel active work and withdraw queued inputs |
| Ctrl+Q | Exit |
| `/` followed by text | Preview and filter slash commands |
| Up/Down with a selector open | Navigate matching choices |
| Tab / Enter / Esc with a selector open | Complete / select / dismiss |
| `/theme` | Preview and choose a color theme |
| `/model` | Discover, search, and choose a provider model |
| `/effort` | Choose model reasoning intensity |
| `/new`, `/sessions`, `/resume SESSION_ID` | Create, list, resume sessions |
| `/steer MESSAGE` | Deliver input to the active turn |
| `/cancel`, `/help`, `/quit`, `/exit` | Session and interface commands |

`/theme` previews the highlighted theme across the interface. Enter applies and
saves it. Esc restores the current theme. Available themes are `twilight`
(default), `catppuccin`, `tokyo-night`, `gruvbox`, `paper`, and `terminal`.
`TWILIGHT_AGENT_THEME` overrides the saved startup preference. Preferences live
in the OS user configuration directory under `twilight/agent-ui/theme`.
`TWILIGHT_AGENT_UI_CONFIG` overrides the preference directory.

`/model MODEL_ID` also accepts model IDs entered directly. Discovery uses the
daemon's configured provider connection. Model and reasoning selections are
stored per session, survive daemon restarts, and apply to the next turn.
Changing models resets reasoning to its provider default. `/effort` offers
`default`, `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, and `max`.
The provider determines which levels each model supports. `/effort default`
restores provider defaults.

Approval details are retained in scrollback. Scrolling up holds the viewport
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
```

Feature tests cover RPC-to-provider streaming, tool execution and approval,
rejection, concurrent inputs, input deduplication, cancellation, durable restart,
process-kill recovery, context compaction, workspace boundaries, and output
paging, model selection, reasoning settings, and session-setting persistence.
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
