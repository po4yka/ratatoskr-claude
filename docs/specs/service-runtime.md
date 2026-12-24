# Service runtime

How the `ratatoskr-claude-archive` process starts, what it reports about its health, and what it may log.

## Configuration

- All configuration comes from `RATATOSKR__` environment keys into one typed structure. Optional values have
  documented defaults.
- A missing required value, an invalid value or an unknown key stops startup before any listener is bound. The
  error names every offending key and the broken rule, never the value.
- `RATATOSKR__STORAGE__BLOB_ROOT` and `RATATOSKR__STORAGE__DATABASE_URL` are required. A Platform account mapping
  also requires the event bus URL, and an event bus URL requires the NKey seed path.
- Telemetry follows the configured log filter: an event below the level is not emitted.

| Key | Default | Accepted |
|---|---|---|
| `RATATOSKR__ADMIN__LISTEN_ADDRESS` | `127.0.0.1:9086` | A loopback address with a port |
| `RATATOSKR__RECEIPT__LISTEN_ADDRESS` | `127.0.0.1:8097` | The same, and different from the operator address |
| `RATATOSKR__TOMBSTONE__RESEND_AFTER_SECONDS` | 600 | 30 to 86400 |
| `RATATOSKR__TOMBSTONE__RESEND_CAP_SECONDS` | 21600 | At least the value above, at most 604800 |

## Listeners

- The receipt listener serves only the [receipt and capability routes](archive-receipt.md) and the
  [read routes](read-routes.md). The operator listener
  serves only `/health/live`, `/health/ready`, `/metrics` and `/version`. Each answers `404` for the other's
  routes.

## Health

- `/health/live` answers `200` with `{"state":"live","role":"archive"}` while the process runs. It consults no
  dependency.
- `/health/ready` answers `200` with state `ready`, or `503` with state `not_ready`. Its check list names what
  failed: `startup`, `drain`, `database`, `blob_store`, `initial_import_worker`, `operation_report_publisher`,
  `deletion_ack_consumer` and `operation_cancel_consumer`.
- A configured consumer must be attached to its durable.
- The import worker must have completed its last pass. A configured publisher must have authenticated authority
  on its subjects: a failed or denied publication keeps the outbox row and keeps readiness false until a later
  pass publishes.
- An undeliverable row and an unanswered tombstone do not change readiness. The backlog is in
  `claude_archive_unacknowledged_tombstones` and
  `claude_archive_oldest_unacknowledged_tombstone_age_seconds` on the operator listener. Both are zero when
  nothing waits.

## Broker identity

Publication needs a readable NATS NKey seed file and never falls back to an anonymous connection. Without the
seed path the process does not start or serve the receipt route. A seed file that cannot be read keeps readiness
false and the outbox rows pending.

## What may be logged

Errors and logs carry a failure class, field names, identifiers and counts. They never carry stored bytes,
message bodies, titles, filenames or raw provider payloads, or any part of input that failed.

## Shipped files

- `deploy/postgres/role.sql` creates the role that the example's database URL names, on database `ratatoskr` and
  port 5432.
- `deploy/systemd/claude.conf.example` names every key the receipt flow needs, with absolute secret paths and only
  the ports of the workspace table. It loads through `Config::from_environment` and turns the account mapping, the
  event bus URL and the seed path on.

Tests: `crates/claude-archive/tests/config.rs`, `crates/claude-archive/tests/telemetry.rs`,
`services/claude-archive/tests/admin.rs`, `services/claude-archive/tests/boot.rs`.
