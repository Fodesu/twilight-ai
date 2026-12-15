# Distributed agent end-to-end model

`DistributedAgent.tla` composes the command store, outbox wakeups, agent-machine
lifecycle, effect execution, domain events and query projection for one
Session. It is client- and broker-independent.

The model's central ordering is:

```text
Submit
  -> Publish or Scan
  -> machine Start and Begin
  -> effect Accepted and Settled
  -> command Completed and event appended
  -> query projection advanced
```

StopSession fences the machine generation and prevents all unaccepted effects
from starting. Accepted effects settle through the executor before the command
can finish. ResumeSession explicitly creates a new generation and never revives
a completed command. TerminateMachine stops a process without changing effect
state. CancelTurn affects only its target command, including when its effect
has settled but the command has not finished. Duplicate Dispatch has no effect.

Checked safety obligations:

- one current machine generation;
- no effect dispatch for a stale or cancelled command;
- no new command generation while the Session is Stopped;
- command completion only after a stable effect outcome;
- domain events in durable submission order;
- query projection always a prefix of the domain-event log;
- terminal commands and effect outcomes never change.

Checked liveness obligations:

- queued work completes while the Session remains Running, or the Session stops;
- every accepted effect eventually settles;
- outbox rows eventually become Marked;
- submitted commands eventually project or the Session stops;
- Stop retires stale machines unless a newer generation supersedes it.

The model abstracts real time, message payloads, tenant quotas, multiple
Sessions, sandbox recovery and performance. Weak fairness is used for internal
publishers, schedulers, executors and projectors. Only cross-component interface
states are included: executor leases, physical attempts, replay mechanics and
duplicate broker delivery are checked by the component models. The baseline
allows at most one failure across publishing, machine stops and projection.
Crashes and operational TerminateMachine actions share the same finite stop
budget, encoding eventual process stability.

## Baseline result

Checked on 2026-12-15 with two commands, two machines, three generations and
one total failure: 2,307,560 distinct states, maximum depth 28, with no safety
or liveness violation. The final run used no symmetry reduction because TLC
warns that symmetry can hide liveness violations. It completed in 38 minutes 31
seconds. Deadlock checking is disabled because bounded terminal states are
expected. This is an exhaustive result for the finite model, not a proof for
unbounded Sessions or an implementation.

Run from the repository root:

```sh
java -jar /path/to/tla2tools.jar \
  -config formal/distributed-agent/DistributedAgent.cfg \
  -metadir /tmp/twilight-tla/distributed-agent \
  -teSpecOutDir /tmp/twilight-tla \
  formal/distributed-agent/DistributedAgent.tla
```
