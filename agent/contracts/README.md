# Distributed service contracts

The versioned Connect RPC contracts are defined under `agent/proto/twilight/agent/`.
Go messages are generated under `agent/gen/`; the CLI generates its Rust types
from the same files. This package contains the corresponding Go service
interfaces, validation and public error mapping.

## Boundaries

- `AgentMachineCommandService` accepts commands. A receipt confirms durable
  acceptance, not physical completion.
- `AgentQueryService` reads projections. Results can lag behind receipts.
- `EffectExecutorService` executes sealed assignments. Dispatch, Abort and
  Cancel are distinct operations.

## Identity and idempotency

- Session, command, turn, approval and effect IDs are non-empty strings without
  whitespace or control characters.
- A generation is positive after Session start. Stop and Resume each create a
  new generation. A stale generation is rejected with `failed_precondition`.
- Repeating a request ID with the same payload returns the original receipt.
  Reusing it with a different payload is `already_exists`.
- Approval responses name both the Turn and approval ID. Closed or withdrawn
  approvals reject late decisions with `failed_precondition`.
- Command completion and its domain event are committed together.
- Event sequence is contiguous and monotonic within one Session. A query caller
  resumes with `after_sequence` equal to the previous page's `next_sequence`.

## Effect rules

- Missing to Accepted and Missing to Aborted are atomic alternatives.
- Duplicate Dispatch returns the current execution without another start.
- Cancel prevents new attempts, including replay after a lost backend.
- Outcome reads return `outcome_not_ready` until settlement.
- Settled and Aborted outcomes never change.
- Settlement notices contain no outcome. Readers fetch the outcome after a
  notice and recover a lost cursor by rescanning pending effects.
- Progress frames are transient and are never required for recovery.

## Public error mapping

| Meaning | Connect code |
|---|---|
| Invalid identity, generation, payload or policy | `invalid_argument` |
| Session, command, approval or effect not found | `not_found` |
| Duplicate ID with a different payload | `already_exists` |
| Stale generation, stopped Session, closed approval, unready or unavailable outcome | `failed_precondition` |
| Retryable dispatch refusal | `unavailable` |
| Dispatch crossed the boundary but its result is unknown | `unknown` |
| Lease or ownership lost | `aborted` |
| Payload or resource budget exceeded | `resource_exhausted` |
| Unsupported operation | `unimplemented` |
| Unclassified failure | `internal` |

Transport timeout or disconnect does not prove that a command or effect was not
accepted. Callers retry with the same stable ID and read the resulting record.

## Regenerate

From the repository root, with the managed Go toolchain active:

```sh
go generate ./agent/contracts
cargo build --manifest-path agent/cli/Cargo.toml
```
