# Stop, Cancel and Resume control semantics

`ControlSemantics.tla` isolates user-level cancellation from operational machine
termination. It deliberately excludes outbox, executor leases, provider calls,
domain events and query projection.

The model defines:

- `CancelTurn`: only the target Active Turn enters Cancelling. Missing effects
  are aborted, accepted effects are cancellation-requested, and settled effects
  keep their outcome.
- `StopSession`: the Session enters Stopped and a new generation. Every
  unfinished Turn enters Cancelling, and no new Turn can start while stopped.
- `ResumeSession`: explicitly starts a new generation. It does not revive any
  terminal Turn. Old cancellation cleanup may finish.
- `TerminateMachine`: stops only the process and leaves effect state unchanged.
- `ClientDisconnect`: leaves all protocol state unchanged.

Two configurations are provided:

- `ControlSemantics-Safety.cfg`: two Turns, two machines and three generations;
  checks all safety invariants and terminal stability.
- `ControlSemantics-Liveness.cfg`: one Turn, one machine and two generations;
  checks effect settlement, Turn progress and Stop settlement without symmetry.

## Baseline result

Checked on 2026-12-15:

- Safety: 111,612 distinct states, maximum depth 24, no violation.
- Liveness: 257 distinct states, maximum depth 12, no violation and no symmetry
  reduction.

The first liveness model allowed unlimited Start/Terminate alternation, which
could prevent Begin forever. The final model shares a bounded machine-stop
budget between crashes and operational Terminate actions. This encodes the
required eventual-stability assumption: after a finite number of process stops,
the scheduler allows continuous work. Safety checks cover both stop kinds;
Terminate still leaves effect state unchanged.

The verified boundaries are:

- CancelTurn affects only its target Turn and preserves other Turn states.
- StopSession prevents new Turns until ResumeSession.
- ResumeSession does not revive terminal Turns.
- Cancel and Stop prevent new Missing-to-Accepted transitions.
- Settled effect outcomes are preserved even when their Turn is cancelled.
- TerminateMachine does not change effect or cancellation state.
- ClientDisconnect does not change protocol state.
- Terminal Turns and terminal effects never change their results.

Approval withdrawal, multiple Sessions, broker delivery, executor attempts,
query projection and real-time cancellation deadlines are outside this model.
They remain covered by component models or require separate specifications.

Run from the repository root, substituting either config file:

```sh
java -jar /path/to/tla2tools.jar \
  -config formal/control-semantics/ControlSemantics-Safety.cfg \
  -metadir /tmp/twilight-tla/control-safety \
  -teSpecOutDir /tmp/twilight-tla \
  formal/control-semantics/ControlSemantics.tla
```
