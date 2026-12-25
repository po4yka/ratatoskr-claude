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
- `/health/ready` answers `200` with state `ready`, or `503` with state `not_ready`. Its check list has `startup`,
  `drain` and one check for each task. A check that fails has a fixed `reason`.

| Check | Passes while | Reasons of its own |
|---|---|---|
| `database` | The last probe answered. One runs every 5 seconds | `unreachable` |
| `blob_store` | The last probe could write. One runs every 5 seconds | `not_writable` |
| `initial_import_worker` | The last pass of the import worker succeeded | `import_failed` |
| `blob_sweep` | The task runs. A failed pass is logged and changes nothing | |
| `outbox` | The last pass that needed the broker published | `publish_failed` |
| `bus` | The first connection of the consumers was made | `disconnected` |
| `ratatoskr_claude_deletion_acks` | The consumer reads its durable | `message_overdue` |
| `ratatoskr_claude_operation_cancels` | The consumer reads its durable | `message_overdue` |

- Every task can also be `starting`, `restarting` or `stopped`. The last four checks exist only with a configured
  event bus, and the two consumers only after the first connection.
- A failed or denied publication keeps the outbox row, and `outbox` fails until a later pass publishes.
- An undeliverable row and an unanswered tombstone do not change readiness. The backlog is in
  `claude_archive_unacknowledged_tombstones` and
  `claude_archive_oldest_unacknowledged_tombstone_age_seconds` on the operator listener. Both are zero when
  nothing waits.

## Tasks

- `ratatoskr-service-runtime` supervises the tasks. One that fails, returns or panics is logged and starts again after
  1 second, then after twice as long each time, up to 30 seconds. The process goes on, and readiness is false meanwhile.
- So a missing or changed durable, a lost broker and an outbox row that can never be published make the process not
  ready and do not end it. It is ready again when the cause is gone.
- The two consumers share one connection and take one message at a time. A message is applied in one transaction with
  its row in `inbox`, so a redelivery changes nothing. Inbox rows are deleted after 8 days.
- The relay of the outbox is this service's own and not the one of the crate. An erasure needs the stream sequence of
  every published copy of a fact and has to wait for a publication in flight, and a tombstone is sent again until
  Knowledge answers. The relay deletes no published row by age. ADR-0012 of `ratatoskr-contracts` records this.

- `blob_sweep` erases [what no row names](blob-store.md#blobs-that-no-row-names), at the start and then every 24 hours.

## Shutdown

- After SIGTERM or SIGINT readiness is false at once. The listeners finish the requests in flight, and then the tasks
  finish their message or their pass. Each of the two steps has `RATATOSKR__LIMITS__SHUTDOWN_TIMEOUT_MS`.
- A running import is dropped. It is one transaction, so nothing of it stays, and the next start runs it again.
- The process ends with 0, or with 1 when something did not finish in time.

## Broker identity

Publication needs a readable NATS NKey seed file and never falls back to an anonymous connection. Without the
seed path the process does not start or serve the receipt route. A seed file that cannot be read keeps readiness
false and the outbox rows pending. The relay reads the seed again after a failed pass. The consumers keep the seed
of their first connection, so a rotated seed needs a restart.

## What may be logged

Errors and logs carry a failure class, field names, identifiers and counts. They never carry stored bytes,
message bodies, titles, filenames or raw provider payloads, or any part of input that failed.

## Shipped files

- `deploy/postgres/role.sql` creates the role that the example's database URL names, on database `ratatoskr` and
  port 5432.
- `deploy/systemd/claude.conf.example` names every key the receipt flow needs, with absolute secret paths and only
  the ports of the workspace table. It loads through `Config::from_environment` and turns the account mapping, the
  event bus URL and the seed path on.
- `deploy/systemd/ratatoskr-claude.service` runs `/usr/local/bin/ratatoskr-claude-archive` as the user
  `ratatoskr-claude`, after `check-config`, as a part of `ratatoskr.target`. It reads `/etc/ratatoskr/claude.conf`,
  writes its log to `/mnt/nvme/ratatoskr/logs/claude.log`, and can write only there and below the blob root, which must
  exist. The limits of memory and CPU are starting values.
- `deploy/sysusers.d/ratatoskr-claude.conf` declares that user.

## Release artifact

- Every commit on `main` whose gate and arm64 smoke test passed has one artifact,
  `ghcr.io/po4yka/ratatoskr-claude:sha-<full commit SHA>`. It holds the `linux/arm64` binary
  `ratatoskr-claude-archive`, `SHA256SUMS` and an SPDX SBOM. The
  [spec of the workspace](https://github.com/po4yka/ratatoskr-workspace/blob/main/docs/specs/release-artifacts.md)
  has the rules for all repositories.
- `Dockerfile` builds the binary on Debian 12 with glibc 2.36. Its `export` stage holds this binary and nothing else.
- The smoke test, the job `artifact` of `ci.yml`, prepares a database with `deploy/postgres/role.sql`, starts the
  binary on `aarch64`, waits until `/health/ready` answers `200`, compares the commit in `/version`, sends SIGTERM and
  expects exit code 0. It has no event bus, so it shows nothing about the relay and the consumers.

Tests: `crates/claude-archive/tests/config.rs`, `crates/claude-archive/tests/telemetry.rs`,
`services/claude-archive/tests/admin.rs`, `services/claude-archive/tests/boot.rs`,
`services/claude-archive/tests/supervision.rs`, `services/claude-archive/tests/unit_file.rs`.
