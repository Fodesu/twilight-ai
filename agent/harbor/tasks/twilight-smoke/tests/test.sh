#!/bin/bash
set -euo pipefail

expected=$(printf 'agent/cmd/agentd\nagent/cli')
actual=$(cat /app/bench-result.txt 2>/dev/null || true)
if [[ "$actual" == "$expected" ]]; then
  echo 1 > /logs/verifier/reward.txt
else
  printf 'Expected:\n%s\nActual:\n%s\n' "$expected" "$actual"
  echo 0 > /logs/verifier/reward.txt
fi
