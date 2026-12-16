# PostgreSQL storage

This package implements the distributed command, outbox, event-projection and
effect contracts with PostgreSQL transactions and sqlc-generated data access.

## Files

- `migrations/000001_init.sql`: authoritative schema.
- `queries.sql`: all service queries. Go code does not carry handwritten copies.
- `sqlc.yaml`: pgx/v5 generation configuration.
- `gen/`: generated models and query methods; do not edit.
- `commands.go` and `effects.go`: transaction boundaries, state checks and
  conversion to `agent/store` domain types.
- `approvals.go`: approval identity, response idempotency and withdrawal events.
- `waits.go`: durable ask_user waits, answers, rejection, expiry and scanner reads.

Command acceptance creates its outbox row and domain event in one transaction.
Command completion and its event are atomic. Projection updates and cursor
advance are atomic. Effect start and settlement check owner, lease token,
cancellation and replay policy. Crash recovery releases the old owner before a
new worker claims the effect. Approval-required tools dispatch only with a
current Approved response. Cancel and Stop withdraw undispatched approvals and
waits, then append their resolution events. ask_user answers and expirations
are durable, so a machine need not remain active while waiting for a user.

## Regenerate

From the repository root:

```sh
mise x sqlc@1.30.0 -- sqlc generate -f agent/store/postgres/sqlc.yaml
```

`go generate ./agent/store/postgres` runs the same generator when `sqlc` is on
`PATH`.

## Integration tests

Tests start a real PostgreSQL 16 container, apply migrations twice and cover:

- command idempotency and outbox redelivery;
- command completion, ordered events and projection rebuild;
- cancel-before-dispatch, running cancellation and Stop/Resume;
- Session isolation;
- approval, rejection, withdrawal, duplicate response and late-decision handling;
- ask_user answers, cancellation, stop, expiration and projection recovery;
- executor ownership release, stale-writer rejection, replay and Unknown outcome.

Run with Docker available:

```sh
go test -count=1 -v ./agent/store/postgres
```
