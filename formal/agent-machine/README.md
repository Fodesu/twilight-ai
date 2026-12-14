# Agent machine formal model

`AgentMachine.tla` models one logical Session with multiple possible machine
processes, durable normal commands and an independent Cancel control action.
It is client- and broker-independent.

Checked safety properties:

- at most one process belongs to the current generation;
- a stopped Session has no process in its current generation;
- an effect is completed only in the command's assigned generation;
- Cancel and effect completion cannot both win;
- normal commands are unique in the durable FIFO;
- a current machine's in-flight command remains recoverable in that FIFO.

Checked temporal properties:

- Stop eventually terminates stale processes, unless a newer generation
  supersedes that Stop first;
- while the Session remains Running, queued work eventually completes unless
  the Session is Stopped first.

Crashes and generation changes are bounded to make exhaustive checking finite.
Message delivery is represented by enabled actions and weak fairness, not by a
specific MQ implementation. The final protocol does not require strong
fairness.

The command queue remains durable until Complete, which makes an in-flight
command recoverable after a crash. Executor deduplication is represented by a
set of unique effect IDs. Start is an atomic compare-and-set on the current
generation. IdleTerminate requires no current command and an empty queue.
StaleTerminate is always allowed when the process generation is older than the
Session generation, including after a new command restarts a stopped Session.
These are implementation obligations established by the model.

## Baseline result

Checked on 2026-12-14 with three commands, two machines, six generations and
two crashes: 113,479 distinct states, maximum depth 23, with no safety or
liveness violation. Deadlock checking is disabled because bounded terminal
states are expected. This is an exhaustive result for the finite model, not a
proof for unbounded Sessions or an implementation.

Run from the repository root:

```sh
java -jar /path/to/tla2tools.jar \
  -config formal/agent-machine/AgentMachine.cfg \
  -metadir /tmp/twilight-tla/agent-machine \
  -teSpecOutDir /tmp/twilight-tla \
  formal/agent-machine/AgentMachine.tla
```
