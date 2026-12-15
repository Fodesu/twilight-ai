# Session isolation model

`SessionIsolation.tla` checks whether control and execution state for one
Session can affect another Session. It uses two Sessions, two machines and one
Turn per Session, without repeating outbox or executor internals.

Checked boundaries:

- CancelTurn and StopSession update only their target Session.
- ResumeSession changes only the target Session's generation.
- a machine is assigned to one Session and one generation;
- stale machines cannot dispatch or finish work for a newer generation;
- TerminateMachine leaves every effect unchanged;
- events and query projections carry their owning Session;
- one Session's projection cannot contain another Session's event;
- ClientDisconnect has no protocol effect.

The baseline allows one total machine stop or projection failure. Crash and
operational Terminate share the machine-stop budget. The final check uses no
symmetry reduction.

## Baseline result

Checked on 2026-12-15 with two Sessions, two machines and three generations:
997,112 distinct states, maximum depth 28, with no safety or liveness violation.
The run completed in 14 minutes 4 seconds without symmetry reduction.

The first model allowed FinishTurn on an already terminal Turn, changing a
Cancelled result to Failed. The final model requires an Active or Cancelling
Turn for every FinishTurn. Terminal Turns and effect outcomes cannot change.

Deadlock checking is disabled because bounded terminal states are expected.
This is an exhaustive result for the finite model, not a proof for unbounded
Sessions or an implementation.

Run from the repository root:

```sh
java -jar /path/to/tla2tools.jar \
  -config formal/session-isolation/SessionIsolation.cfg \
  -metadir /tmp/twilight-tla/session-isolation \
  -teSpecOutDir /tmp/twilight-tla \
  formal/session-isolation/SessionIsolation.tla
```
