# Command Store, Outbox and query projection

`CommandOutbox.tla` models a single Session's totally ordered commands, an
at-least-once publisher and command broker, two idempotent handlers and a query
projection rebuilt from the domain-event log.

Atomic boundaries established by the model:

- Submit creates the command, its position and its outbox row together.
- PublishSend appends to the broker. MarkPublished is a later action, so a
  publisher crash after Send produces a duplicate on retry.
- Apply changes Accepted to Completed and appends the domain event together.
  Duplicate deliveries of a Completed command have no additional effect.
- Projection applies the next event and advances its cursor together. A crash
  resets both before replay.

Later commands can arrive before their predecessors. Apply checks the durable
position instead of assuming broker arrival order. Handler crash returns the
in-flight command to the broker. Query results are prefixes of the event log,
so they can lag but cannot contain uncommitted or reordered events.

## Baseline result

Checked on 2026-12-14 with three commands, two handlers, and one failure each
for the publisher, a handler and the projection: 199,372 distinct states,
maximum depth 28, with no safety or liveness violation. Duplicate client
submission, duplicate broker delivery, command completion, outbox marking,
projection catch-up and terminal command stability were checked.

The verified implementation obligations are:

- assign each accepted Command ID exactly one durable position and outbox row;
- make command completion and domain-event append atomic;
- reject duplicate effects when an already Completed command is delivered again;
- check the predecessor's durable state instead of relying on broker order;
- update the query model and its cursor atomically;
- rebuild a lost projection from the event-log prefix.

Command completion can become visible before its query projection. Clients
that require read-your-writes need a command-status query or a cursor-wait
protocol; the model does not assert synchronous read consistency. Multiple
Sessions, poison-message policy, retention, schema evolution and authorization
are outside this model. Deadlock checking is disabled because bounded terminal
states are expected.

Run from the repository root:

```sh
java -jar /path/to/tla2tools.jar \
  -config formal/command-outbox/CommandOutbox.cfg \
  -metadir /tmp/twilight-tla/command-outbox \
  -teSpecOutDir /tmp/twilight-tla \
  formal/command-outbox/CommandOutbox.tla
```
