# Local Agent

Twilight runs on your machine. A Go daemon manages model requests, workspace
actions, and sessions. The Rust client connects to the daemon over Connect RPC.
Workspace tools run with the daemon user's permissions; model requests go to the
provider you configure.

## Start the Agent

Install the repository's Go version, Rust 1.89 or newer, and `protoc`. Search
commands also need `rg` and `ast-grep`. From the repository root, build the
agent and connect a model:

```sh
go build -o /tmp/twilight-agentd ./agent/cmd/agentd
cargo build --release --manifest-path agent/cli/Cargo.toml
export PATH="$PWD/agent/cli/target/release:$PATH"
twilight-agent login --provider openai-responses --model MODEL_ID
# Enter the API key at the hidden prompt.
```

Start the daemon in one terminal:

```sh
/tmp/twilight-agentd --workspace .
```

Open the client in another terminal:

```sh
agent/cli/target/release/twilight-agent
```

The daemon listens on `127.0.0.1:7337`. Use `--workspace PATH` to choose the
project it can access. Keep the listener on a trusted local interface.

## Use Another Provider

The first-run example uses OpenAI Responses. To switch providers, run `login`
while the daemon is stopped. It saves the connection locally; the provider
checks the key on the next request.

For Anthropic Messages:

```sh
twilight-agent login --provider anthropic --model MODEL_ID
```

For an OpenAI-compatible Chat Completions service, set its endpoint:

```sh
twilight-agent login --provider openai-completions \
  --model MODEL_ID --base-url https://example.com/v1
```

`openai` is an alias for `openai-responses`. If `OPENAI_API_KEY` or
`ANTHROPIC_API_KEY` is set for the daemon, it takes precedence over the saved
login. Check the active connection with `login --status`; remove it with
`logout`. Restart the daemon after changing the provider or key.

## Work With Sessions

The client opens the interactive terminal interface. Enter a request, review
each proposed tool action, and approve it when appropriate. Use `/new` to start
another session and `/resume` to search saved sessions.

For a single prompt without opening the interactive interface, use:

```sh
twilight-agent run 'Explain the main packages in this repository'
```

`run --yes` approves requested tools for that invocation. `--json` streams
newline-delimited events for scripts. `status` shows the active model, session,
workspace, and context information.

To inspect model cache usage across repeated, comparable requests, run the
Connect benchmark:

```sh
go run ./agent/cmd/agentbench --runs 5 --warmup 1 \
  'Inspect this repository and summarize its top-level packages.'
```

The JSON report includes per-request input, cache-read, cache-write, cache-miss,
and uncached-input token counts, plus cache-read fractions. Warm-up samples are
shown individually but excluded from aggregate values. Cache misses equal input
tokens minus cache reads; uncached input excludes tokens written into cache.

## Local Settings

The default config file is `~/.config/twilight/config.json`, or
`$XDG_CONFIG_HOME/twilight/config.json` when set. Use `config init`, `config
path`, and `config show` to create or inspect it. `TWILIGHT_AGENT_CONFIG` or
`--config PATH` selects another file. CLI flags take precedence over environment
variables, which take precedence over config values.

Common settings include `TWILIGHT_AGENT_PROVIDER`, `TWILIGHT_AGENT_MODEL`,
`TWILIGHT_AGENT_BASE_URL`, `TWILIGHT_AGENT_KEY`, `TWILIGHT_AGENT_WORKSPACE`,
`TWILIGHT_AGENT_DATA_DIR`, and `TWILIGHT_AGENT_CONTEXT_WINDOW`. A config key can
reference an environment variable, for example `"key": "${MODEL_API_KEY}"`.
`config show` redacts keys.

Sessions are saved under `~/.config/twilight/session/` or the XDG config
directory. When provider execution is enabled, each data directory belongs to
one workspace. Use a separate data directory for each concurrently open project.

## Add MCP Tools

MCP servers use stdio and start with the daemon. Add a server to `config.json`:

```json
{
  "mcp_servers": [
    {"name": "example", "command": "npx", "args": ["-y", "@example/mcp-server"]}
  ]
}
```

The agent discovers MCP tools when needed. Each call requires approval, and
read-only permission mode blocks MCP calls. Restart the daemon after editing
the config.
