from __future__ import annotations

import importlib.util
import json
import sys
import tempfile
import types
import unittest
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import patch


@dataclass
class ModelUsage:
    n_input_tokens: int
    n_cache_tokens: int
    n_output_tokens: int


class Stub:
    def __init__(self, *args, **kwargs):
        pass


def with_prompt_template(function):
    return function


def load_adapter():
    names = [
        "harbor",
        "harbor.agents",
        "harbor.agents.agent_auth_resolution",
        "harbor.agents.capabilities",
        "harbor.agents.installed",
        "harbor.agents.installed.base",
        "harbor.environments",
        "harbor.environments.base",
        "harbor.models",
        "harbor.models.agent",
        "harbor.models.agent.context",
        "harbor.models.model_api_format",
    ]
    modules = {name: types.ModuleType(name) for name in names}
    modules["harbor.agents.agent_auth_resolution"].ModelConnectionSpec = Stub
    modules["harbor.agents.agent_auth_resolution"].ProviderAccess = Stub
    modules["harbor.agents.agent_auth_resolution"].require_model_api_key = lambda *args: None
    modules["harbor.agents.capabilities"].AgentCapabilities = Stub
    modules["harbor.agents.installed.base"].BaseInstalledAgent = object
    modules["harbor.agents.installed.base"].with_prompt_template = with_prompt_template
    modules["harbor.environments.base"].BaseEnvironment = object
    modules["harbor.models.agent.context"].AgentContext = object
    modules["harbor.models.agent.context"].ModelUsage = ModelUsage
    modules["harbor.models.model_api_format"].ModelApiFormat = types.SimpleNamespace(
        OPENAI_CHAT_COMPLETIONS="openai_chat_completions",
        ANTHROPIC_MESSAGES="anthropic_messages",
    )
    path = Path(__file__).with_name("twilight_agent.py")
    spec = importlib.util.spec_from_file_location("twilight_agent_under_test", path)
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, modules):
        spec.loader.exec_module(module)
    return module


TwilightAgent = load_adapter().TwilightAgent


class PopulateContextPostRunTest(unittest.TestCase):
    def populate(self, events):
        with tempfile.TemporaryDirectory() as directory:
            logs_dir = Path(directory)
            with (logs_dir / "twilight.jsonl").open("w", encoding="utf-8") as output:
                for event in events:
                    output.write(json.dumps(event) + "\n")
            agent = types.SimpleNamespace(logs_dir=logs_dir, model_name="openai/test-model")
            context = types.SimpleNamespace()
            TwilightAgent.populate_context_post_run(agent, context)
            return context

    def test_cache_token_formats(self):
        cases = {
            "nested": (
                {"inputTokenDetails": {"cacheReadTokens": 60}, "cachedInputTokens": 7},
                60,
            ),
            "legacy": ({"cachedInputTokens": 20}, 20),
            "nested_without_legacy": ({"inputTokenDetails": {"cacheReadTokens": 15}}, 15),
            "nested_details_take_precedence": (
                {"inputTokenDetails": {}, "cachedInputTokens": 20},
                0,
            ),
        }
        for name, (usage, expected) in cases.items():
            with self.subTest(name=name):
                context = self.populate([
                    {
                        "type": "snapshot",
                        "entries": [
                            {
                                "kind": "assistant",
                                "id": "entry-1",
                                "usage": {"inputTokens": 100, "outputTokens": 10, **usage},
                            }
                        ],
                    }
                ])
                self.assertEqual(context.n_input_tokens, 100)
                self.assertEqual(context.n_cache_tokens, expected)
                self.assertEqual(context.n_output_tokens, 10)
                self.assertEqual(
                    context.model_usage,
                    {
                        "test-model": ModelUsage(
                            n_input_tokens=100,
                            n_cache_tokens=expected,
                            n_output_tokens=10,
                        )
                    },
                )

    def test_repeated_snapshots_count_each_entry_once(self):
        entry = {
            "kind": "assistant",
            "id": "entry-1",
            "usage": {
                "inputTokens": 100,
                "inputTokenDetails": {"cacheReadTokens": 60},
                "outputTokens": 10,
            },
        }
        context = self.populate([
            {"type": "snapshot", "entries": [entry]},
            {"type": "snapshot", "entries": [entry]},
        ])
        self.assertEqual(context.n_input_tokens, 100)
        self.assertEqual(context.n_cache_tokens, 60)
        self.assertEqual(context.n_output_tokens, 10)


if __name__ == "__main__":
    unittest.main()
