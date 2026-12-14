# Effect executor formal model

`EffectExecution.tla` models two effects with different replay declarations,
two executor workers and one physical backend execution per attempt. It is
independent of transport and broker implementations.

The model covers:

- duplicate Dispatch and Dispatch/Abort races at the initial record state;
- Abort before acceptance permanently preventing physical execution;
- cancellation before start and cancellation of a running physical execution;
- executor ownership, fencing tokens, stale workers and worker crashes;
- physical completion before the durable outcome is read;
- physical execution becoming Missing before or after completion;
- first start for every effect, restart only for Replayable effects;
- Unknown settlement when replay is forbidden, cancelled or exhausted;
- stable, unique terminal outcomes and eventual settlement under bounded faults.

The durable queue and the backend are separate variables. Worker crash releases
record ownership without changing the backend. Losing a backend leaves the
record Accepted until a leased worker adopts, restarts or settles it.

## Implementation obligations

- Missing to Accepted and Missing to Aborted are atomic alternatives. Dispatch
  after Aborted cannot create a record or start physical work.
- Duplicate Dispatch does not replace ownership, attempts or outcomes.
- Claim increases a fencing token. Start and every settlement require the
  caller to own the current token.
- Cancellation records the current attempt count. No later physical start is
  allowed, including while cancellation is waiting for the backend.
- Attempt zero is the first start for every effect. Missing after an attempted
  start requires replay permission, cancellation handling or Unknown settlement.
- Terminal outcomes are written once. Settled and Aborted records never change
  their state or outcome.

Backend observations are accurate and atomic in this model. Missing means a
proof of physical loss, not a transient network failure. Retry backoff,
Attach-Unknown responses, resource quotas and sandbox recovery are outside this
model and require separate assumptions or specifications.

## Baseline result

Checked on 2026-12-14 with two effects (one Replayable), two workers, three
lease generations, two physical attempts, one worker failure and one backend
loss: 23,360 distinct states, maximum depth 18, with no safety or liveness
violation. Terminal stability was also checked. Deadlock checking is disabled
because bounded terminal states are expected. This is an exhaustive result for
the finite model, not a proof for unbounded executions or an implementation.

Run from the repository root:

```sh
java -jar /path/to/tla2tools.jar \
  -config formal/effect-executor/EffectExecution.cfg \
  -metadir /tmp/twilight-tla/effect-executor \
  -teSpecOutDir /tmp/twilight-tla \
  formal/effect-executor/EffectExecution.tla
```
