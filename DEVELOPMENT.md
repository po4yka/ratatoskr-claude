# Developing Ratatoskr Claude Archive

Status: Implemented for the publicly described consumer export; no real export was read. Last reviewed: 2026-12-24.

The service receives, imports, publishes, reparses, exports and deletes archives, verified against hand-written fixtures of the publicly described consumer export and of the synthetic export schema `claude-export-2026-08-synthetic`: typed strict configuration, structured telemetry, operator health routes, typed errors, a content-addressed BlobStore adapter with capped streaming ingest, and the first-version `claude_archive` schema applied at startup. The Platform receipt authenticates by the configured user mapping (creating the archive account on first use), hashes and counts the stream under `RATATOSKR__LIMITS__MAX_ARCHIVE_BYTES`, lands raw bytes write-once, reports a re-delivered digest as an explicit duplicate, and starts a durable crash-resumable import run driven by guarded state transitions. The import inspects the container with bounded, non-executing ZIP checks, extracts directly to the BlobStore with raw-digest provenance, quarantines active media conservatively, selects an exact-match versioned parser, and runs the first consumer-export parser (projects, conversations, messages, ordered text and Markdown parts, parser stamps, inert unknown evidence, first-class Artifacts with immutable version chains, and Project Knowledge files, whose supplied bytes the import ingests and verifies) covered by committed golden tests. Artifact bytes render only as verified `text/plain` and `text/markdown`; every other Artifact type stays normalized JSON evidence with an explicit `unrenderable` reason. Completed imports and reparses publish the `ai_archive.*` facts and the operation report through one JetStream pump; the operator commands are `check-config`, `reparse`, `parser-migrate`, `portable-export`, `privacy-delete` and `fixture-admit`. The first import of a real export is the open proof; the Enterprise organization-export and Compliance API adapters, and a complete project-export writer are not implemented.

## Facts and deletion

An initial import and every reparse that changes a row enqueue the `ai_archive.*` facts for it through `crates/claude-archive/src/contract_projection.rs`, built from the persisted rows and owned by the Platform user of the account. Privacy deletion is rows first, bytes second, complete last: `privacy_deletion/rows.rs` removes the scope rows and their dependents in one transaction and records `rows_removed_at`, `execution.rs` erases the bytes and completes the request, and `tombstones.rs` writes the contract tombstones: one per deleted archive, per deleted conversation and project (linked to Knowledge or not), and per Knowledge-linked Artifact. A conversation, project or Artifact that a retained export also observed survives and is not tombstoned by itself. A project or conversation is one shared row per account that holds the content of the export imported last, so the same transaction first restores every survivor whose row holds content no retained export presented (`privacy_deletion/restore.rs`, below). Its facts were announced under the deleted archive, so the archive tombstone would drop it from Knowledge; the transaction therefore enqueues an `updated` fact built from the restored rows under the earliest retained export that presented that content, stamped after the tombstone (`contract_projection/reannounce.rs`). A survivor fact identical to a stored one replaces that row with a new event, because the unique payload key would otherwise keep the row Knowledge already consumed. The deleted archives' import heads and the facts of a deleted archive that remain under a retained subject leave the outbox with the rest of their facts, in every scope. The added, updated or unchanged decision of a fact compares only with the facts of the same tenant, and an Artifact only with those of its own conversation and project scope. A test queries `pg_constraint` and fails when a foreign key into a deletion root is neither cascading nor listed in `HANDLED_REFERENCES`.

Erasure and registration share one blob reference protocol (`blob_protocol.rs`, XR-021 CONTRACTS.md R2-07). The blob store is content-addressed, so an import of identical bytes can land between the row-removal commit and the byte erase. The eraser therefore handles one blob per transaction: the tenant lock, then the digest lock (`pg_advisory_xact_lock(hashtextextended('blob:' || digest_hex, 0))`), then the same reference check the row phase used, then it keeps the blob (`retain_shared`) or erases it (`purged`), committing while it holds the lock. The registrars (the receipt, the import and reparse evidence, the Artifact payloads) take the tenant lock, then the digest locks in ascending order, before the first row that references a digest, and check the blob is present. A streamed import registers more blobs than the lock table of PostgreSQL holds, so it shares one erasure gate (`pg_advisory_xact_lock_shared(hashtextextended('blob-erasure', 0))`) instead of the digest locks, and the eraser takes that gate alone between the tenant lock and the digest lock. A missing blob is stored again from the bytes the registrar still holds; the receipt holds none and fails with the retryable `Erased` class, registering nothing. No committed row references a missing blob.

A project or conversation is one shared row per account however many cumulative exports contain it (XR-021 CONTRACTS.md R4-03). Each export records the digest of the version it presented in `export_observations.content_digest`, `entity_versions` keeps one snapshot per distinct version while some export names it, and `projects.content_digest` and `conversations.content_digest` name the content the shared row holds. The import writes the version that the provider changed last into the row, and an older one becomes history ([which content is current](docs/specs/import-state.md#which-content-is-current)) (title and project of a conversation included; each message it holds gets exactly its role, model, time, parent and parts, and messages it does not hold stay), and reparse compares the digest its own export presented. The row-removal phase of a deletion rewrites every surviving project and conversation whose row holds content no retained export presented: a project takes the retained version that the provider changed last, and a conversation or an Artifact is written again from the retained versions in export order, through the functions of the import (every one that a deleted export also observed is rebuilt, because messages and versions that the current content does not hold stay), so the row, its parts, its revisions and its snapshots hold only retained content. A survivor whose latest fact differs from the rebuilt conversation is announced again and its earlier facts are dropped from this service's outbox; this service's copy is corrected by that; Knowledge's copy is replaced because the fact names the retained archive and carries that archive's original `imported_at`, the same instant as the stale head, and since XR-021 CONTRACTS.md R5-08 rule 2 Knowledge moves a head on an equal `observed_at` when the incoming event id is later (event ids are time-ordered UUIDv7, so the survivor fact written at deletion time wins; a strictly older fact or an equal one with a smaller event id stays historical). Knowledge pins that rule with a test that replays this service's survivor sequence (a conversation with a part, the tombstone of the deleted archive, the re-announced conversation without the part under the retained archive's `imported_at`); this repository claims no end-to-end proof beyond what the workspace F6 run records. The restore queries run over the accounts the request owns only. A project source no retained export observed is removed and its blob is queued through the erase protocol above; a source a retained export observed stays. A tenant deletion leaves no snapshot. A source row keeps the best evidence any export supplied and is not versioned, so a retained export that only references a file keeps bytes that a deleted export supplied, and a later verified upload with different bytes for the same file id erases the replaced blob after the commit, unless another row names it. A process that stops between that commit and the erasure leaves the blob without a row, and the daily pass over the store erases it ([spec](docs/specs/blob-store.md#blobs-that-no-row-names)).

## Project Knowledge and completeness

Plan item 5 promotes observed project instructions to first-class records and maps exact
synthetic Project Knowledge file references. Matching supplied bytes become verified BlobRefs;
digest or media-type anomalies remain inert quarantined evidence. Per-archive and cumulative
reports count verified, missing, quarantined, and unknown evidence in deterministic order;
reference-only files remain explicitly unbacked up, and absence never proves deletion or coverage.

The import runs this ingest on the production path (XR-021 CONTRACTS.md R4-02): `prepare_initial_import` ingests every knowledge file in file order before the completeness report is built, so an archive whose only knowledge file has correct bytes and a matching digest ends `completed` with a `succeeded` operation. The source row records the outcome: a verified file keeps `blob_ref`, `content_hash`, `byte_size` and `locally_backed_up`, a quarantined file keeps its evidence blob with `locally_backed_up` false, and a reference holds no blob. A later export that carries the bytes upgrades a source an earlier export only referenced, and an export that only references the file leaves better evidence alone. Each source is recorded as observed by the importing export, and `projects.local_backup_status` is `locally_backed_up` exactly when the project has sources and all are verified. A blob store failure while ingesting is retried by the next pass and never fails the import. The knowledge blobs are registered under the digest lock like every other blob the import references.

Plan item 8 publishes immutable import, project, conversation, Artifact, and explicit tombstone
facts through the Claude-owned transactional outbox using the pinned AI-archive contract. Every
subject event carries its raw-export provenance; Knowledge completion envelopes are admitted only
when their owner, subject, archive, and content digest match a previously published revision.

## Toolchain

Rust 1.100.1 (pinned in `rust-toolchain.toml`), Tokio, axum, SQLx/PostgreSQL without the migrate feature, tracing with JSON logs to stderr plus Prometheus metrics, and a local content-addressed BlobStore. The database schema is one file (`schema.sql`) applied under an advisory lock; there are no migrations while the development status holds.

## Code size limits

`clippy.toml` sits beside `Cargo.toml` carrying the fleet thresholds: functions at most 100 lines, signatures at most 7 arguments, block nesting at most depth 5, MSRV-aware suggestions, and `std::env::var`/`var_os` disallowed outside the config module. `.github/workflows/ci.yml` additionally fails any `.rs` file longer than 850 lines. An exception is a site-level `#[expect(...)]` with a reason, never a raised threshold.

### Rust — also the CI gate

```bash
cargo fetch --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo build --workspace --locked
cargo test --workspace --locked
cargo test --workspace --locked --doc
cargo build --workspace --locked --release
```

`cargo deny --locked check` runs in its own `deny` job in `.github/workflows/ci.yml`, separate from
the gate above, so a new RustSec advisory cannot hide a clippy or test failure behind it.

`.github/workflows/ci.yml` runs this list against PostgreSQL 17 (service container in CI,
`compose.yaml` on a laptop: user/password/database `claude`, published on `127.0.0.1:5438`). The
suite creates disposable databases from the embedded schema per test; without the server the suite
fails rather than skips. CI additionally runs the 850-line file ratchet and a guard asserting this
command list is byte-identical to `.github/workflows/ci.yml`.

## Local run

```bash
docker compose up -d
cargo run -p ratatoskr-claude-archive-service
# operator plane on 127.0.0.1:9086: /health/live /health/ready /metrics /version
# Platform receipt on 127.0.0.1:8097: POST /v1/ai-archives/receipt, GET /v1/capabilities, GET /v1/claude/...
```

Configuration comes from `RATATOSKR__*` environment variables; required:
`RATATOSKR__STORAGE__BLOB_ROOT` and `RATATOSKR__STORAGE__DATABASE_URL`. Defaults: operator listener
`127.0.0.1:9086` (`RATATOSKR__ADMIN__LISTEN_ADDRESS`), receipt listener `127.0.0.1:8097`
(`RATATOSKR__RECEIPT__LISTEN_ADDRESS`; both loopback, and configuration refuses the same address for both), log filter `info`, 8 database connections, 5 s acquire timeout, 10 s shutdown
bound, and a 10 GiB maximum accepted archive size (`RATATOSKR__LIMITS__MAX_ARCHIVE_BYTES`).
`<binary> check-config` validates and prints the redacted effective configuration.

Tests use disposable databases created from `schema.sql`; override their location with
`CLAUDE_ARCHIVE_TEST_DATABASE_URL`. The suite never skips when the server is missing — it fails.

The archive event pump is proven against a real JetStream, never a fake: `CLAUDE_ARCHIVE_TEST_NATS_URL` must name a
`nats-server -js` and the pump tests fail, they do not skip, when it is unset. CI starts the broker in the
`Start disposable JetStream` step of `ci.yml`; locally `docker compose up -d postgres nats` starts it on
`127.0.0.1:4238`, so the variable is `nats://127.0.0.1:4238`.

The tests that start a broker of their own (`inbox_prefix.rs`, whose only user is the stanza of `deploy/nats/identity.conf`, `pump_health.rs`, and the connection-count tests of `operation_outbox.rs`; the helper is `Broker` in the `test-support` feature of the library) run the `nats-server` binary found on `PATH`, on ports 57820 to 57839, and fail when it is missing. `ci.yml` copies the binary out of the pinned NATS container in the `Put nats-server on PATH` step; locally `brew install nats-server` provides it. The service sets the inbox prefix `_INBOX_claude` on every connection it opens, because the deployed ACL lets the identity subscribe to that prefix only (XR-021 CONTRACTS.md R3-01): a build without the prefix cannot complete a `JetStream` request, so reload NATS and deploy the services of one snapshot together.

## Platform receipt listener

The process binds two loopback listeners (XR-021 CONTRACTS.md S05). The operator listener
(`RATATOSKR__ADMIN__LISTEN_ADDRESS`, default `127.0.0.1:9086`) serves `/health/live`, `/health/ready`,
`/metrics` and `/version` and nothing else. The receipt listener (`RATATOSKR__RECEIPT__LISTEN_ADDRESS`,
default `127.0.0.1:8097`) serves the private Platform receipt and the read routes (`docs/specs/read-routes.md`) and nothing else, so the operator plane is
never reachable on the port Platform forwards to. Each router refuses the other's routes with `404`, a
test per router proves it, and configuration refuses the same address for both.

`POST /v1/ai-archives/receipt` takes the Edge-minted claims named by
`ratatoskr_ai_archive_contracts::platform_receipt` and answers `202 Accepted` with an empty body. Every other
answer is `application/json` carrying an `ErrorEnvelope` (`claude.auth.unauthenticated` 401 for missing or
malformed claims or an `Authorization` header, `claude.account.unmapped` 403 for a Platform user that is not in the
mapping, `claude.request.invalid` 400, `claude.request.too_large` 413, `claude.request.method_not_allowed` 405,
`claude.server.internal` 500), because Edge replaces any other body with `edge.upstream_invalid_response`.
`GET /v1/capabilities` answers the unauthenticated capability document `{"service":"claude","capabilities":
["ai_archive.receipt"]}` on the receipt listener, where the receipt route is mounted.
`RATATOSKR__RECEIPT__PLATFORM_ACCOUNTS` maps each Platform user to its archive account, one to one (a user or an account that appears twice is refused at startup); the same mapping
decides the Platform owner a new `ai_archive.*` fact carries, and an account without a
mapping emits no fact. The owner of a deletion tombstone is not read from it: it is the owner the ledger
`claude_archive.announced_subjects` recorded when the subject was announced (XR-021 CONTRACTS.md R5-06). The mapping is also the receipt's authentication: the first receipt from a mapped user creates the
archive account row in its own transaction (`platform-account:<account uuid>` as the external id), so nothing is inserted
by hand, and a Platform user outside the mapping is refused with 403, which Edge relays as a refusal of that user and not
of the session or device. The device claim is optional, because an upload in the web client has no device. A tenant-token receipt (the library entry points) still requires an existing account or organization.
Every refused receipt is logged at WARN with a closed `class` (`unauthenticated`, `unmapped_account`, `invalid_request`,
`payload_too_large`, `method_not_allowed`) and the operation id, never an archive path, name or content.

## Event bus, accounts and size limits

The receipt flow is dormant without three keys, and `deploy/systemd/claude.conf.example` sets all of them (the boot test `the_shipped_example_loads` loads it through the loader and through `check-config`): `RATATOSKR__RECEIPT__PLATFORM_ACCOUNTS` (the one-to-one Platform user to archive account mapping), `RATATOSKR__RECEIPT__EVENT_BUS_URL` (the `nats://` or `tls://` endpoint that carries every operation report and `ai_archive.*` fact) and `RATATOSKR__RECEIPT__EVENT_BUS_NKEY_SEED_PATH` (the absolute path of the service identity's seed, `/etc/ratatoskr/claude.nkey` in the example, read at runtime and never logged). The bus URL and the seed path are required together with the accounts.

`RATATOSKR__RECEIPT__MAX_EVENT_BYTES` (default 8000000, accepted 65536 to 8388608) bounds the serialized envelope of every project, conversation and Artifact fact. A fact over it is never truncated or split and is not enqueued: the import head names a `fact_too_large` gap, so the archive is not announced as complete, and the terminal operation report is `partially_succeeded` with the warning `ai_archive.facts.too_large` beside the one `ai_archive.import.incomplete` that applies. The pump is the backstop for a broker whose limit is lower: it reads `max_payload` from the connected server, and a stored envelope larger than that minus 1 KiB is marked `outbox_events.undeliverable_at` with `last_error = payload_too_large`, counted in `claude_archive_outbox_undeliverable_total{class}`, skipped, and never makes readiness false. A transient refusal (an unreachable broker, a missing acknowledgement) only records the attempt and backs off.

## Tombstone acknowledgement

The events stream drops its oldest message at seven days or 1 GiB, and the pump marks a tombstone published at the broker acknowledgement, so a tombstone that Knowledge did not consume in time would be lost silently (XR-021 CONTRACTS.md R5-11 rule 4). The outbox row of an `ai_archive.subject.tombstoned.v1` therefore carries `acknowledged_at`, `ack_outcome`, `resend_count` and `next_resend_at`. When the pump marks it published it sets `next_resend_at = now() + RATATOSKR__TOMBSTONE__RESEND_AFTER_SECONDS`. A published, unacknowledged tombstone whose `next_resend_at` has passed is published again with the stored bytes and the same `Nats-Msg-Id`, and each resend doubles the wait up to `RATATOSKR__TOMBSTONE__RESEND_CAP_SECONDS`. The resend never stops by count; it stops when `acknowledged_at` is set, so the new wait is computed in seconds as a float, clamped to the cap before it becomes an interval, and the exponent is bounded: a row resent for months schedules its next resend at exactly the cap and never overflows the PostgreSQL interval. The stream collapses a repeated `Nats-Msg-Id` inside its 120 second duplicate window, so the 600 second default is deliberate, the 30 second minimum exists for tests, and a native check that wants a second stream copy must set at least 150.

Knowledge's `knowledge.deletion.acknowledged.v1` arrives on the Edge-provisioned durable `ratatoskr_claude_deletion_acks` of `ratatoskr_events` (filter `evt.knowledge.deletion.acknowledged.v1`, `Explicit`, 30 second ack wait). The consumer of `ratatoskr-service-runtime` verifies the durable and never creates it, for this consumer and for the one of the cancels (`operation_cancels.rs`, `docs/specs/import-cancel.md`); `services/claude-archive/src/workers.rs` starts both. `deletion_acks.rs` terminates a message that is not an event envelope, is not produced by `ratatoskr-knowledge`, or carries no tenant equal to the payload owner, and acknowledges to the broker an acknowledgement that names no tombstone of this service. An acknowledgement sets `acknowledged_at` and `ack_outcome` on the row whose event id and owner match; a second one changes nothing; `refused` also ends the resend, logs an ERROR line and raises `claude_archive_tombstone_refused_total`, because the data stays in Knowledge and an operator must look. While the durable is absent or mismatched (Edge starts after this service), and after a consumer stopped, its readiness check fails and it starts again after at most 30 seconds. Readiness is not tied to Knowledge answering: `claude_archive_unacknowledged_tombstones` and `claude_archive_oldest_unacknowledged_tombstone_age_seconds` on the operator listener show the backlog.

A deletion never removes an unacknowledged tombstone, published or not (nor an erasure request that is not published yet, see Stream erasure); an acknowledged one is removed with the rest of the tenant's outbox rows. The state machine is proven by `crates/claude-archive/tests/tombstone_ack.rs` against a real PostgreSQL and JetStream, and the loop end to end, with the deployed ACL, a durable provisioned the way Edge does and a stream whose duplicate window is one second, by `services/claude-archive/tests/tombstone_ack_broker.rs`.

## Stream erasure

A conversation, project or Artifact fact carries message text on the wire and stays in `ratatoskr_events` for up to seven days after a deletion removed this service's outbox row, and no producer may remove a stream message (XR-021 CONTRACTS.md R5-12). The pump therefore records the stream sequence of every broker acknowledgement it receives for a row in `outbox_events.published_stream_seqs`, a `bigint[]` that is ascending and holds no duplicate (R6-03 rule 1). A duplicate acknowledgement inside the stream's 120 second duplicate window carries the original sequence and adds nothing; a republish after the window is a second stream copy and adds its own sequence. Every code path that deletes a published content-bearing fact row from the outbox calls the one function `drop_published_fact_rows` (`crates/claude-archive/src/stream_erasure.rs`): the inventory removal of phase A, the removal of the facts of a deleted archive that stay under a retained subject, the removal of the earlier facts of a rebuilt conversation, and the replacement of an identical fact when a survivor is announced again. It is one `delete ... returning event_type, tenant_ref, published_stream_seqs`, so it reads the sequences in the statement that removes the rows, and in the same transaction it enqueues one `platform.stream_erasure.requested.v1` per distinct owner with ascending sequences, at most 500 in a command, naming the request as `privacy_request:<request id>`. A row that was never published adds nothing, and a tombstone or an operation report is never listed.

The command row stores the complete `CommandEnvelope`; the pump publishes it to `cmd.platform.stream_erasure.requested.v1` (stream `ratatoskr_commands`) like any other row. Edge erases a message only when its subject is one of the seven content-bearing fact subjects and its envelope names the producer `ratatoskr-claude` and the owner the command names. Phase C does not wait for Edge: the erasure is eventual, like the tombstone publication. A command that the pump has not published yet (the broker is down, or the pump has not run) is the only record of the sequences it names, so a later tenant-scope deletion keeps it in the outbox until it is published and removes it afterwards like any published row.

A fact row in flight is serialized with its deletion by a row lock (R6-03 rules 2 to 5). The pump chooses its candidates without a lock, then publishes each unpublished row in one short transaction: `select ... for update skip locked` (no row means the row was deleted, is held by a deletion or was published, and nothing is published), publish, await the acknowledgement, one `update` that sets `published_at` and merges the acknowledged sequence into `published_stream_seqs`, commit. The update must affect exactly one row; anything else is `OutboxError::MarkLost`, counted in `claude_archive_outbox_mark_lost_total`, and the publisher stays unhealthy until a later pass publishes cleanly. The pump never waits on a lock, so it cannot take part in a deadlock. A deletion that meets the lock waits for the pump and then deletes the committed row version, whose array already names the acknowledged copy, so a deletion inside the window between the acknowledgement and the commit still erases it. The wait is bounded by the request timeout of the `JetStream` context, which the pump sets explicitly to 5 seconds (`PUBLISH_REQUEST_TIMEOUT`). The cost is that the pump holds one pool connection while a publish is in flight; a pass is sequential, so it never holds more than one for this, and the pool must have room for it beside the importer and the deletion. The resend of a published tombstone takes no lock. The transaction has been open since the lock, so the pump stamps `published_at`, the first resend and a refusal's delay with `clock_timestamp()`, not `now()`.

An acknowledgement whose commit failed is kept in memory (a map from row to owner and sequences, never held across an await) and merged into the next successful mark of that row. At the start of each pass the pump checks every carried copy against the table. A row that still exists keeps its entry, and a row that is published drops it. A row that no longer exists was deleted while its copy had no recorded sequence, so no deletion knew about the copy: the pump itself enqueues the erasure command in the owner's name, through the same function and the same `(event_type, payload_digest)` deduplication a deletion uses, and drops the entry. That command names `privacy_request:<the event id of the orphaned row>` as its request. No such deletion request exists; the reference only gives the command a stable, unique name and an `aggregate_id` that Edge validates, and it is the one place where a `privacy_request` reference does not name a row of `privacy_deletion_requests`. Only a content-bearing fact of a known owner is carried.

The one residual that remains is documented, not hidden: a process crash (or a database that stays down until the process restarts) between the broker's acknowledgement and the commit of its sequence, followed by a republish after the 120 second duplicate window, leaves one stream copy that no record names. The carried sequence lived in memory, so nothing remembers it; the copy ages out of the stream at seven days or 1 GiB. Closing it needs Edge to find a message by its `Nats-Msg-Id`, a new field on `platform.stream_erasure.requested.v1`, which is a contract addition and is not done (XR-021 CONTRACTS.md R6-05). A crash and restart inside 120 seconds is covered: the republish is a duplicate acknowledgement with the original sequence. `crates/claude-archive/tests/stream_erasure_request.rs` proves every removal path against a real PostgreSQL, and its last case drives the pump and a stand-in for Edge against a real JetStream. `crates/claude-archive/tests/stream_erasure_in_flight.rs` replays each race with the `PublishProbe` test seam (`AfterCandidates`, `AfterPubAck`, `FailCommitOnce`; production never installs one) against a private broker: a row deleted before the lock is never published, a deletion inside the acknowledgement window waits and names the sequence, a republish after the duplicate window records both sequences, and a carried copy whose row was deleted is erased by the pump.

## Facts, gaps and identity

A subject the projection cannot announce (a row with no parser stamp, a message with no usable provider id,
an Artifact with no verified bytes) is named on the `ai_archive.archive.imported.v1` head as an
`unprojected_project`, `unprojected_conversation` or `unprojected_artifact` gap with the number of subjects
lost, and an archive that lost one is never announced as `complete`. A reparse re-announces the head under
the same archive id with the status, counts and warnings of the export's first persisted report, so a
reparse never changes what Knowledge was told about completeness. The operation report of an import agrees
with its head; the one exception is a duplicate delivery of an archive that is already imported, whose
report is rebuilt from the persisted completeness report alone and does not count omissions.

An Artifact is identified by its account, its scope (message, conversation, project, or none) and its
provider id, each backed by a unique index, so a later export of the same account observes the existing row.
The same provider id in a different scope is a different Artifact.

## Privacy deletion owner and correlation

A deletion takes the owner of each tombstone from the ledger `claude_archive.announced_subjects`, never
from `RATATOSKR__RECEIPT__PLATFORM_ACCOUNTS`. A mapping that was removed or changed since the import
therefore changes nothing: the tombstone still names the user the subject was announced to. An account
that never announced a subject is deleted without a tombstone. Planning answers `conflict` only when a
request key is used again with a different scope or correlation.

The operator records `privacy-delete:<request id>` as the request correlation id and every tombstone
envelope carries exactly that. The correlation id is free text in the request row, so a request recorded
under a value that is not a namespaced reference is correlated to `privacy_request:<request id>` instead
and execution never stalls on a label.

## Workflow

1. Persist the immutable raw personal/organization export before parsing.
2. Detect acquisition/schema and select a versioned parser.
3. Preserve unknown records and produce evidence-based completeness.
4. Reconcile projects, instructions, project knowledge, conversation graphs, files, Artifacts/versions, and external references without overwriting history.
5. Test archive limits, graph/version integrity, missing assets, interruption, privacy deletion, Compliance cursors, and portable export.

CI uses synthetic fixtures and never Claude session cookies or personal exports.

## Consumer-export parser validation boundary

The parser of the Claude consumer export claims the shape that public sources
describe, and is verified against fixtures written by hand from them
(`docs/specs/claude-consumer-export.md`). No real export was read. The first
import of the owner is the proof: its completeness report names every field, block
and file that the descriptions missed. The older parser reads only the synthetic
schema `claude-export-2026-08-synthetic`.

`crates/claude-archive/tests/import_memory.rs` measures the peak memory of an
import. To repeat it at the size of a large export:

```bash
CLAUDE_ARCHIVE_TEST_EXPORT_MIB=452 CLAUDE_ARCHIVE_TEST_CONVERSATION_MIB=65 \
  cargo test --release -p ratatoskr-claude-archive --test import_memory -- --nocapture
```

## After you clone

Turn on the pre-commit hook, which refuses a private key or a credential in a URL. Git cannot turn it on
for you, so each clone does it once:

```bash
git config core.hooksPath .githooks
```

## The Rust skills in this repository

`.agents/skills/` holds eighteen Rust skills vendored from `po4yka/rust-skills`, and
`.claude/skills/` symlinks to them. Unlike the steps above this needs nothing from your machine: the
files are in the tree, so a fresh clone already has them.

Update them with the catalogue and never by hand:

```bash
npx skills update
```

That rewrites `.agents/skills/` and `skills-lock.json` from the catalogue. Run it in one repository,
read the diff, then apply the same change to every Ratatoskr repository whose stack is Rust.
`ratatoskr-workspace/.github/workflows/drift.yml` fails when one copy differs from the others.
