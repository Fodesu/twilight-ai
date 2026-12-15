# Approval and cancellation control

`ApprovalControl.tla` models approval-scoped tool calls for two Sessions with
sequential Turns. Approval and effect records carry a fresh Turn ID. Approve and
Reject must name the current ID, preventing delayed answers from approving a
later Turn.

Checked behavior:

- Pending to Approved to Dispatch.
- Pending to Rejected without Dispatch.
- CancelTurn withdraws pending and approved-but-undispatched calls.
- StopSession withdraws all undispatched calls and rejects new Turns.
- Withdrawn or Rejected calls never Dispatch.
- already-dispatched calls use effect cancellation;
- a delayed Approval cannot approve a later Turn or another Session;
- terminal Turn and effect results change only when a fresh Turn starts.

The liveness properties assume approvers eventually answer Pending requests.
Turns without a tool call use a separate direct-completion action, so they do
not block behind approval logic. No symmetry reduction is used.

## Baseline result

Checked on 2026-12-15 with two Sessions, three generations and two Turns per
Session: 59,536 distinct states, maximum depth 25, with no safety or liveness
violation. The run completed in 12 seconds without symmetry reduction.

The first model had no completion path for a Turn that never requested tool
approval. Adding direct no-effect completion resolved that liveness violation.
The final model checks approval identity, withdrawal, Rejected/Withdrawn
non-dispatch, cross-Session isolation, direct completion, effect settlement and
terminal stability.

Deadlock checking is disabled because bounded terminal states are expected.
This is an exhaustive result for the finite model, not a proof for unbounded
Turns or an implementation.

Run from the repository root:

```sh
java -jar /path/to/tla2tools.jar \
  -config formal/approval-control/ApprovalControl.cfg \
  -metadir /tmp/twilight-tla/approval-control \
  -teSpecOutDir /tmp/twilight-tla \
  formal/approval-control/ApprovalControl.tla
```
