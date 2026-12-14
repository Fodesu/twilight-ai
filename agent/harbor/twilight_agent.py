"""Harbor adapter for running Twilight's local agent in a task container."""

from __future__ import annotations

import json
import shlex
from pathlib import Path
from typing import override

from harbor.agents.agent_auth_resolution import (
    ModelConnectionSpec,
    ProviderAccess,
    require_model_api_key,
)
from harbor.agents.capabilities import AgentCapabilities
from harbor.agents.installed.base import BaseInstalledAgent, with_prompt_template
from harbor.environments.base import BaseEnvironment
from harbor.models.agent.context import AgentContext, ModelUsage
from harbor.models.model_api_format import ModelApiFormat


class TwilightAgent(BaseInstalledAgent):
    """Run the Twilight CLI against an isolated local agentd process."""

    capabilities = AgentCapabilities(base_url=True)
    MODEL_CONNECTION = ModelConnectionSpec(
        default_provider="openai",
        agent_provider_access=ProviderAccess(
            api_key_candidate_names=["OPENAI_API_KEY", "TWILIGHT_AGENT_KEY"],
            base_url_candidate_names=["OPENAI_BASE_URL"],
        ),
        api_key_destination_names={"default": "OPENAI_API_KEY"},
        base_url_destination_names={"default": "OPENAI_BASE_URL"},
        supported_api_formats=[
            ModelApiFormat.OPENAI_CHAT_COMPLETIONS,
            ModelApiFormat.ANTHROPIC_MESSAGES,
        ],
        default_api_format_by_provider={
            "default": ModelApiFormat.OPENAI_CHAT_COMPLETIONS,
            "anthropic": ModelApiFormat.ANTHROPIC_MESSAGES,
        },
    )

    @staticmethod
    @override
    def name() -> str:
        return "twilight"

    @override
    def version(self) -> str | None:
        return "workspace"

    @classmethod
    @override
    def check_model_credentials(cls, connection, *, kwargs, env, explicit_env=None):
        require_model_api_key(connection, cls.name())

    @override
    async def install(self, environment: BaseEnvironment) -> None:
        await self.exec_as_agent(
            environment,
            command="command -v agentd && command -v twilight-agent",
        )

    @override
    def populate_context_post_run(self, context: AgentContext) -> None:
        usage_by_entry: dict[str, dict[str, object]] = {}
        usage_path = self.logs_dir / "twilight.jsonl"
        try:
            with usage_path.open(encoding="utf-8") as usage_file:
                for line in usage_file:
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(event, dict) or event.get("type") != "snapshot":
                        continue
                    entries = event.get("entries", [])
                    if not isinstance(entries, list):
                        continue
                    for entry in entries:
                        if (
                            isinstance(entry, dict)
                            and entry.get("kind") == "assistant"
                            and isinstance(entry.get("id"), str)
                            and isinstance(entry.get("usage"), dict)
                        ):
                            usage_by_entry[entry["id"]] = entry["usage"]
        except OSError:
            return

        if not usage_by_entry:
            return

        input_tokens = 0
        cache_tokens = 0
        output_tokens = 0
        for usage in usage_by_entry.values():
            input_value = usage.get("inputTokens", 0)
            token_details = usage.get("inputTokenDetails")
            if isinstance(token_details, dict):
                cache_value = token_details.get("cacheReadTokens", 0)
            else:
                cache_value = usage.get("cachedInputTokens", 0)
            output_value = usage.get("outputTokens", 0)
            if isinstance(input_value, (int, float)):
                input_tokens += int(input_value)
            if isinstance(cache_value, (int, float)):
                cache_tokens += int(cache_value)
            if isinstance(output_value, (int, float)):
                output_tokens += int(output_value)

        model_name = self.model_name or "unknown"
        if "/" in model_name:
            model_name = model_name.partition("/")[2]
        context.n_input_tokens = input_tokens
        context.n_cache_tokens = cache_tokens
        context.n_output_tokens = output_tokens
        context.model_usage = {
            model_name: ModelUsage(
                n_input_tokens=input_tokens,
                n_cache_tokens=cache_tokens,
                n_output_tokens=output_tokens,
            )
        }

    @override
    @with_prompt_template
    async def run(
        self,
        instruction: str,
        environment: BaseEnvironment,
        context: AgentContext,
    ) -> None:
        if not self.model_name:
            raise ValueError("A model name is required")

        connection = self.model_connection
        api_format = connection.model_api_format
        provider = (
            "anthropic"
            if api_format == ModelApiFormat.ANTHROPIC_MESSAGES
            else "openai-completions"
        )
        model = connection.model_id or self.model_name.partition("/")[2]
        if not model:
            raise ValueError("Model name must include a model identifier")

        env = {**self.extra_env, **connection.env}
        env.update(
            {
                "TWILIGHT_AGENT_PROVIDER": provider,
                "TWILIGHT_AGENT_MODEL": model,
                "TWILIGHT_AGENT_WORKSPACE": "$PWD",
                "TWILIGHT_AGENT_DATA_DIR": "/tmp/twilight-agent-data",
                "TWILIGHT_AGENT_LISTEN": "127.0.0.1:7337",
                "TWILIGHT_AGENT_RPC": "http://127.0.0.1:7337",
            }
        )

        if connection.execution_base_url:
            env["TWILIGHT_AGENT_BASE_URL"] = connection.execution_base_url
            env[
                "ANTHROPIC_BASE_URL"
                if provider == "anthropic"
                else "OPENAI_BASE_URL"
            ] = connection.execution_base_url

        command = (
            "set -euo pipefail; "
            "agentd --workspace \"$PWD\" --data-dir /tmp/twilight-agent-data "
            "--listen 127.0.0.1:7337 >/tmp/twilight-agentd.log 2>&1 & "
            "daemon_pid=$!; "
            "trap 'kill \"$daemon_pid\" 2>/dev/null || true; "
            "wait \"$daemon_pid\" 2>/dev/null || true' EXIT; "
            "for attempt in $(seq 1 40); do "
            "if twilight-agent status >/dev/null 2>&1; then break; fi; "
            "if ! kill -0 \"$daemon_pid\" 2>/dev/null; then "
            "cat /tmp/twilight-agentd.log >&2; exit 1; fi; "
            "sleep 0.25; done; "
            "twilight-agent status >/dev/null; "
            f"twilight-agent run --yes --json {shlex.quote(instruction)} "
            "2>&1 | tee /logs/agent/twilight.jsonl"
        )
        await self.exec_as_agent(environment, command=command, env=env)
