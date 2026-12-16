# Durable suspend control

`SuspendControl.tla` models approval and ask_user as durable waits rather than
process-local blocking calls. A Pending wait requires no active machine.
Answers, rejection, cancellation and expiration create work that can wake a new
machine.

Checked properties:

- Pending wait implies WaitingForUser and no dispatched effect.
- Approval can dispatch only after a matching Answer.
- Question answers settle exactly once.
- Rejected, Withdrawn and Expired waits cannot dispatch.
- a machine may stop during a Pending wait without changing its state;
- crash or operational termination does not alter wait or effect state;
- a stopped Session rejects new Turns until ResumeSession;
- wait and effect results cannot change without a fresh Turn ID;
- one Session cannot resolve another Session's wait.

The liveness properties assume users eventually answer pending requests and
machine crashes/terminations are bounded. No symmetry reduction is used.

## Baseline result

Checked on 2026-12-16 with separate safety and liveness configurations:

- Two-Session safety: 7,592,380 distinct states, maximum depth 31, no violation.
- Single-Session liveness: 383 distinct states, maximum depth 12, no violation.

The first model allowed a Cancelling Turn to finish while its effect was still
Accepted. The final model requires Settled or Aborted before finishing, so an
accepted effect must still settle after cancellation. A Pending wait remains
safe for machine suspension and later recovery.

`SuspendControl-Safety.cfg` checks cross-Session invariants without temporal
branches. `SuspendControl-Liveness.cfg` checks one Session without symmetry.
The larger combined configuration is retained for later targeted checks.

Run from the repository root, substituting either config file:

```sh
java -jar /path/to/tla2tools.jar \
  -config formal/suspend-control/SuspendControl-Safety.cfg \
  -metadir /tmp/twilight-tla/suspend-safety \
  -teSpecOutDir /tmp/twilight-tla \
  formal/suspend-control/SuspendControl.tla
```
