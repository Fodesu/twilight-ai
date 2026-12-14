# Harbor adapter

The custom adapter runs the workspace-built Twilight CLI and daemon inside a
Harbor task environment. The smoke task asks the agent to identify the Go
daemon entry point and Rust CLI directory, then validates its output file.

From the repository root, run:

```sh
docker build -t environment-main:latest -f agent/harbor/Dockerfile .
read -s 'TWILIGHT_AGENT_KEY?TokenFlux API key: '
export TWILIGHT_AGENT_KEY
PYTHONPATH=agent/harbor harbor trial start \
  --path agent/harbor/tasks/twilight-smoke \
  --agent twilight_agent:TwilightAgent \
  --model openai/deepseek-flash \
  --api-key-name TWILIGHT_AGENT_KEY \
  --base-url https://tokenflux.com/v1 \
  --api-format openai_chat_completions \
  --no-delete
```

Harbor reads `TWILIGHT_AGENT_KEY` on the host and passes it to the trial agent
as an environment variable. The local Docker backend passes it through
`docker compose exec -e`, so it can briefly appear in process arguments.

`--path` selects one task, whose `instruction.md` defines the problem and whose
verifier checks the result. The provider is the prefix in `--model`, such as
`openai/deepseek-flash`. `--api-key-name` selects the key environment variable;
`--base-url` and `--api-format` configure a compatible endpoint.

For a dataset, use `harbor run --path DATASET`. It can filter tasks with
`--include-task-name` and compare models by repeating `--model`. This repository
currently contains one task, `twilight-smoke`.
