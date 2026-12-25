# Ratatoskr Claude

`ratatoskr-claude` is the Claude archive bounded context for Ratatoskr. It preserves official Claude exports and supported Compliance data as immutable evidence, normalizes projects, project knowledge, conversation graphs, files, and Artifacts, and publishes searchable local projections without relying on a live Claude browser session.

> **Status:** implemented and tested against synthetic fixtures: a Rust service runs locally against PostgreSQL with typed strict configuration, structured telemetry, operator health routes (`/health/live`, `/health/ready`, `/metrics`, `/version`), typed errors, a content-addressed BlobStore adapter with capped streaming ingest, and the first-version `claude_archive` schema applied at startup. Authenticated tenant-scoped archive receipt exists: claims are verified before storage, archives are hashed and counted while streaming under a configured byte cap, raw bytes land write-once behind fleet-shaped `BlobRef`s, re-delivered digests report an explicit duplicate outcome, and every accepted receipt starts a durable, crash-resumable import run. Plan item 3 adds bounded, non-executing ZIP inspection, bounded direct extraction to content-addressed BlobRefs with raw-digest provenance, active-media quarantine, and a versioned exact-match parser-declaration registry. Plan item 4 adds one exact consumer-export parser for the documented synthetic schema: it maps projects, conversations, messages, ordered text/Markdown parts, and Artifacts; stamps records with parser provenance; retains unknown fields and content variants as inert JSON evidence; and has committed deterministic golden tests. Plan item 5 promotes project instructions to first-class records, maps synthetic Project Knowledge references, classifies available bytes as verified or quarantined BlobRef evidence, and emits deterministic per-archive and cumulative completeness reports. Plan item 6 reconciles immutable Artifact-version chains across repeated exports, retains verified version payloads as BlobRefs, and produces a deterministic safe Artifact representation. A second parser streams the consumer export in the shape that public sources describe. No real export was read, so the first import of the owner is the proof. The service also publishes `ai_archive.*` facts, reparses, exports, and deletes with tombstones. Compliance adapters and a complete project export are still planned; the Project status section below holds the full list.

> [!IMPORTANT]
> **Ratatoskr is in development.** No database holds data that has to survive a schema change.
> While this status holds, these two rules replace what the documents below plan:
>
> - the API and the database keep their first version. There is no `v2` and no later major
>   version.
> - the database has no migrations. `schema.sql` is the one schema definition, and a schema change
>   edits it in place.
>
> Only the repository owner changes this status.

## Product boundary

This repository archives data from the Claude product. It is not an Anthropic Messages API inference client and does not treat API requests made by unrelated applications as the user's claude.ai history.

It owns:

- Claude account and workspace archive identity;
- immutable official export snapshots;
- projects and discovered project instructions;
- project knowledge and source references;
- conversations and message graphs;
- uploaded files;
- Artifacts and discovered versions;
- collaboration and visibility metadata when present;
- provider-specific raw records and unknown variants;
- completeness reports;
- optional Enterprise Compliance ingestion;
- portable local Markdown/JSON project exports.

It does not call Claude models, store Claude passwords or cookies, automate the consumer web interface, or own semantic search.

## Acquisition modes

```rust
pub enum AcquisitionMode {
    ConsumerExport,
    OrganizationExport,
    ComplianceApi,
    ManualConversationCapture,
}
```

### Personal account export

For Claude Free, Pro, or Max the supported workflow is periodic and snapshot-based:

```text
Claude Settings > Privacy > Export data
  -> download official archive
  -> ratatoskr-export-agent, or an upload in the web client
  -> immutable BlobStore
  -> ratatoskr-claude importer
```

The service preserves what the export contains and reports what it cannot prove. It does not claim a continuous replica of the user's account.

### Team and Enterprise

No adapter exists yet for either source. Organization exports and a configured Enterprise Compliance API may provide broader coverage, including chats, uploaded files, projects, and activity data. The connector records actual granted capabilities and observed fields rather than assuming all workspace plans expose the same surface.

Continuous Compliance ingestion and periodic full exports are complementary: incremental events reduce archive latency, while snapshots reconcile structure and assets.

## Raw-first archive model

Every provider archive is stored before normalization:

```text
<blob root>/sha256/<first 2 hex digits>/<remaining 62 hex digits>
```

The immutable archive, acquisition method, detected schema, parser version, warnings, and normalized record set form one provider snapshot. Parser upgrades replay existing raw evidence instead of requiring another export.

## Data model

The service owns the `claude_archive` PostgreSQL schema and creates it from `schema.sql` at startup. That file is the only definition of the tables; `docs/DATA_MODEL.md` groups them by purpose. No table for Compliance cursors exists, because no Compliance adapter exists.

Archives, files, Artifact payloads and project knowledge bytes use the content-addressed BlobStore, and a row refers to them by blob reference.

## Projects and project knowledge

A Claude project may include:

- title and description;
- project instructions;
- isolated conversation history;
- uploaded documents, text, or code;
- project knowledge entries;
- external GitHub or Google Drive references;
- Artifacts;
- membership, visibility, and collaboration metadata;
- first and last observed snapshots.

Consumer export documentation does not guarantee that every project knowledge file or setting is reconstructable. The importer therefore records discovered coverage and emits a completeness report instead of assuming that parsed conversations equal a complete project backup.

External project sources are modeled as references:

```text
provider_reference
original_url
original_provider
observed_title
observed_version
locally_backed_up
local_blob_ref
```

A GitHub repository referenced by a Claude project is fully preserved only when `ratatoskr-github` and `ratatoskr-vault` have archived it. A linked cloud document likewise requires its own connector before `locally_backed_up` can be true.

## Conversation graph

Claude conversations are normalized as graphs and revision histories rather than flat arrays. The model supports:

- message edits or regenerated responses when represented;
- branches;
- tool calls and results;
- citations;
- attachments;
- Artifacts;
- interrupted responses;
- hidden or provider-specific content parts;
- changes observed across exports.

```rust
pub struct ArchivedMessage {
    pub id: Uuid,
    pub conversation_id: Uuid,
    pub external_id: Option<String>,
    pub parent_message_id: Option<Uuid>,
    pub role: MessageRole,
    pub content: Vec<ContentPart>,
    pub model: Option<String>,
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
    pub provider_metadata: serde_json::Value,
}
```

Normalized revisions are immutable. A changed provider record creates a new observation and revision rather than destroying previous evidence.

## Artifacts

Artifacts are first-class archived records, separate from plain assistant text. The archive model may preserve:

- Artifact identity and title;
- type or language;
- source conversation and message;
- content or blob reference;
- provider metadata;
- observed version lineage;
- creation and update timestamps;
- related downloaded files.

Unknown Artifact forms are preserved as raw records until a parser version understands them.

The current safe portable representation is an in-memory deterministic Artifact subtree: it
contains normalized JSON for each Artifact and version, including provenance, original inert
provider records, BlobRef availability, unknown fields, predecessor evidence, and rendering status. Only verified `text/plain` and
`text/markdown` Artifact payloads get inert `.txt` or `.md` derivatives. HTML, code, canvas,
images, malformed bytes, unverified payloads, and unknown Artifact types are not rendered; their
normalized JSON reports an explicit `unrenderable` reason instead.

## Content parts

```rust
pub enum ContentPart {
    Text(String),
    Markdown(String),
    Image(BlobRef),
    File(AttachmentRef),
    Code(CodeBlock),
    Citation(Citation),
    ToolCall(ToolCall),
    ToolResult(ToolResult),
    Artifact(ArtifactRef),
    Unknown(serde_json::Value),
}
```

`Unknown` is mandatory to keep provider changes forward-compatible.

## Safe import pipeline

```text
1. Receive archive
2. Compute SHA-256
3. Store the original archive immutably
4. Enforce path, count, size, and compression limits
5. Detect Claude export schema
6. Stream accepted entries directly into quarantined or candidate BlobRefs under cumulative limits
7. Preserve manifests and raw records
8. Parse with the selected versioned parser
9. Validate project, conversation, file, and Artifact relationships
10. Store attachments by content hash
11. Reconcile immutable revisions
12. Produce completeness report
13. Publish archive events
14. Queue optional Knowledge indexing
```

The importer rejects path traversal and absolute paths, bounds decompressed size, detects suspicious compression, sniffs MIME types, never executes archive files, and never renders active HTML during import.

Malformed or unknown records become warnings and preserved raw blobs whenever safe, rather than disappearing silently.

## Snapshot and upstream-state semantics

Every provider export remains independently addressable:

```text
snapshot-2026-08
snapshot-2026-09
snapshot-2026-10
```

Conservative upstream states:

```rust
pub enum UpstreamState {
    Present,
    MissingFromLatestSnapshot,
    ExplicitlyDeleted,
    AccessLost,
    Unknown,
}
```

Absence from one snapshot is not sufficient evidence for deletion. A shared project may disappear because access changed, the owner removed the user, export scope differed, or the parser could not associate a record.

Local hard deletion is controlled by explicit Ratatoskr retention policy, not by one provider snapshot.

## Completeness reporting

An import reports both discovered content and gaps:

```text
Projects discovered:              12
Conversations discovered:        418
Messages discovered:           6,904
Project knowledge items:          73
Attachments referenced:          161
Attachments archived:            158
Artifacts discovered:             96
Missing assets:                     3
Unknown record variants:            5
Completeness: ASSETS_PARTIAL
```

`schema.sql` allows these six statuses:

```rust
pub enum ExportCompleteness {
    Complete,
    ConversationsComplete,
    StructurallyPartial,
    AssetsPartial,
    Unknown,
    FailedValidation,
}
```

`Complete` requires positive evidence from a known schema and validation rules. It is not the default for personal exports.

## Compliance API mode

This mode is planned; no adapter exists. A configured Enterprise adapter may:

- maintain durable cursors;
- fetch chats, projects, files, and activity records available to the organization;
- preserve raw API responses;
- emit immutable revisions;
- detect cursor age and retention risk;
- reconcile against periodic organization exports;
- report capability and permission gaps.

Compliance credentials remain inside this service. Incremental ingestion never deletes data merely because one API page or capability is unavailable.

## Portable local representation

The `portable-export` command writes one deterministic ZIP for an account, with optional project and time filters:

```text
projects/<id>.json, projects/<id>.md
knowledge/<id>.json
conversations/<id>.json, conversations/<id>.md
artifacts/<id>.json, artifacts/<id>.md
assets/<id>
manifest.json
```

The export is not complete yet. A project member holds the identifier and title, not the description or instructions. A conversation member holds the message graph (identifier, role, parent), not the message text, and it carries no project, so a project filter selects no conversation. The raw archive stays the recovery source.

This representation supplements, but never replaces, the immutable provider archive.

## Search and analysis integration

`ratatoskr-knowledge` consumes normalized project and conversation events to provide:

- full-text and semantic search;
- cross-provider topic clustering;
- project digests;
- decision and action-item extraction;
- linking to repositories, articles, and other conversations;
- duplicate and related-discussion detection.

Knowledge cannot mutate the source archive and never receives Claude credentials.

## Commands and events

The service publishes the nine `evt.` subjects and the one `cmd.` subject that `deploy/nats/identity.conf` allows: the operation report, the eight `ai_archive.*` facts and `platform.stream_erasure.requested.v1`. It consumes `knowledge.deletion.acknowledged.v1` and `platform.operation.cancel_requested.v1`, which stops an import ([spec](docs/specs/import-cancel.md)). An import starts from the Platform receipt, not from a bus command, and no Compliance command or event exists.

Archive hashes and provider identities make import replay idempotent.

## Security and privacy invariants

1. Raw provider exports are immutable and hash-addressed.
2. No Claude password, session cookie, or undocumented browser token is collected.
3. Archives and files are treated as untrusted input.
4. Unknown records are preserved losslessly where safe.
5. Tenant and workspace ownership is checked on every record.
6. Conversation content and files never enter logs or traces.
7. External analysis follows explicit Knowledge provider and redaction policy.
8. Shared-project access loss is not treated as user-requested local deletion.
9. Incognito content is not claimed as backed up unless present in an authoritative organization export or Compliance source.
10. Missing records do not trigger destructive retention actions.

## Observability

The operator listener exports these metrics:

```text
claude_archive_outbox_mark_lost_total
claude_archive_outbox_undeliverable_total
claude_archive_tombstone_refused_total
claude_archive_unacknowledged_tombstones
claude_archive_oldest_unacknowledged_tombstone_age_seconds
```

Counts of projects, conversations, messages, knowledge entries, Artifacts, missing assets and unknown variants are in the persisted completeness report, not in a metric.

Every import records acquisition method, archive hash, detected schema, parser version, counts, warnings, completeness, and operation correlation.

## Non-goals

- Anthropic model inference or Messages API gateway behavior.
- Browser automation of claude.ai.
- Storing passwords, cookies, or MFA secrets.
- Claiming a live personal-account replica from periodic exports.
- Assuming all project knowledge is present without evidence.
- Owning search or generated analyses.
- Replacing raw evidence with portable Markdown.
- Treating API traffic from unrelated applications as Claude product history.

## Initial milestones

1. Define export, project, knowledge, conversation-graph, Artifact, asset, and completeness schemas.
2. Implement safe immutable archive ingestion.
3. Discover and version the first real personal Claude export schema.
4. Import conversations and revisions.
5. Import projects, knowledge, files, Artifacts, and unknown records where present.
6. Produce completeness reports and portable exports.
7. Integrate the macOS export agent and the upload in the web client.
8. Publish normalized events for Knowledge indexing.
9. Add Enterprise organization-export and Compliance adapters.
10. Add replay tests across multiple sanitized historical fixtures.

## Workspace integration

`ratatoskr-workspace` pins this repository as `repos/ai-archive/claude` beside the rest of the fleet and checks the pinned snapshot with its harness: the receipt and operator ports of `deploy/systemd/claude.conf.example` (8097 and 9086) against the Edge upstream table, and the `CLAUDE` stanza of Platform's `deploy/nats/ratatoskr.conf` against the identity table. `deploy/nats/identity.conf` is this repository's byte-equal copy of that stanza, which its own authorized-broker tests run against: it holds the three publish allows of the Edge-provisioned durable `ratatoskr_claude_deletion_acks` and the command allow `cmd.platform.stream_erasure.requested.v1`, and no stream-management permission. The native flows of `ratatoskr-workspace` (`integration/native/README.md`) run this service against the real Edge and Platform binaries with synthetic archives: F1 covers the upload and F6 the privacy deletion. That file records each run and the revisions it used. The composed `export-agent-product` profile also builds this service, but `integration/evidence/XPA-020.md` records no run of it. Real exports remain private test data; public CI uses synthetic archives and redacted structural fixtures.

## Project status

Implemented, and verified against synthetic fixtures only: configuration, telemetry, operator health, the content-addressed blob store and the owned `claude_archive` schema (`schema.sql` is the single editable definition of that first version); the Platform archive receipt with capped streaming hashing, write-once raw storage and explicit duplicate outcomes; the durable import-run state machine; bounded non-executing ZIP inspection and the exact-match parser registry; the parser of the publicly described consumer export, which streams one conversation at a time ([spec](docs/specs/claude-consumer-export.md)), and the parser of the synthetic export schema, both for projects, conversations, messages, Project Knowledge files and Artifacts with version chains, with the import ingesting each knowledge file so that verified bytes are kept as blobs and an archive whose files verify imports complete; completeness reports; the `ai_archive.*` facts and operation reports, published from a transactional outbox by one JetStream pump; reparse and parser migration; privacy deletion with tombstones; and a deterministic portable export. The operator commands are `check-config`, `reparse`, `parser-migrate`, `portable-export`, `privacy-delete` and `fixture-admit`. Not implemented: validation against a real Claude export (the first import of the owner is the proof), the Enterprise organization-export and Compliance API adapters (the acquisition modes exist, no adapter does), and a complete project export (see Portable local representation). `DEVELOPMENT.md` records the exact local and CI gate commands.

### Platform receipt, archive facts and privacy deletion

The service answers the Platform archive receipt on `POST /v1/ai-archives/receipt` and advertises it on the unauthenticated `GET /v1/capabilities`; every refusal is a JSON `ErrorEnvelope`, because Edge discards any other body. A Platform user outside the configured mapping is answered `403 claude.account.unmapped` (the session or device is not at fault), and the first receipt from a mapped user creates the archive account row itself, so an operator inserts nothing by hand. The receipt is served on its own loopback listener, which defaults to `127.0.0.1:8097`, and the operator plane on `127.0.0.1:9086`; neither serves the other's routes. The receipt listener also serves the read routes under `/v1/claude`, with which Edge shows users their conversations, projects, Artifacts and imports ([spec](docs/specs/read-routes.md)).

Configuration for the receipt flow is `RATATOSKR__RECEIPT__PLATFORM_ACCOUNTS`, `RATATOSKR__RECEIPT__EVENT_BUS_URL` and `RATATOSKR__RECEIPT__EVENT_BUS_NKEY_SEED_PATH`, and `RATATOSKR__RECEIPT__MAX_EVENT_BYTES` (default 8000000, accepted 65536 to 8388608) for the size of one published fact; `deploy/systemd/claude.conf.example` sets them all and is loaded by a test. A fact over the size limit is not enqueued and the import is reported as `partially_succeeded` with the warning `ai_archive.facts.too_large`; an outbox row larger than the broker accepts is marked undeliverable and skipped instead of wedging the pump. Deletion erases bytes under a per-digest lock after re-checking references, and imports take the same lock before they register a reference, so an import of identical bytes can never leave a row that points at an erased blob.

A completed import or an applied reparse enqueues, in the transaction that persists it, an `ai_archive.archive.imported.v1` fact and the project, conversation and Artifact facts it changed, owned by the Platform user that `RATATOSKR__RECEIPT__PLATFORM_ACCOUNTS` maps to the archive account. One pump publishes every archive event type, in order, and marks a row published only after the broker acknowledged it. An import that is not complete is reported as `partially_succeeded` with the `ai_archive.import.incomplete` warning.

Privacy deletion removes the scope rows and every dependent in one transaction, then erases the bytes no remaining row references, then completes the request. It enqueues an `ai_archive.subject.tombstoned.v1` envelope with reason `user_requested` for each deleted archive, each deleted conversation and project, and each Knowledge-linked Artifact, once for every Platform user the subject was announced to. The owner is read from the ledger `claude_archive.announced_subjects`, which records the owner of every `ai_archive.*` fact in the transaction that enqueues it; a deletion never reads `RATATOSKR__RECEIPT__PLATFORM_ACCOUNTS`, so a mapping that changed between the import and the deletion, or between the plan and the execute, changes nothing, and a deletion request is recorded under the account reference its operator supplied. A subject that was never announced has no ledger row and gets no tombstone. A conversation, project or Artifact that a retained export also observed is kept, a project or conversation is first restored to the content a retained export presented (the shared row never keeps text that only the deleted export held), and it is announced again as an update carrying that content under the earliest retained export that presented it, after the tombstone, so Knowledge does not drop what the deletion kept. A project source that no retained export observed is removed with its blob. These behaviours are verified against the synthetic export schema only; no claim is made about a real Claude export.

A tombstone stays in the outbox after it is published and is published again, unchanged and with the same `Nats-Msg-Id`, until Knowledge acknowledges it: `RATATOSKR__TOMBSTONE__RESEND_AFTER_SECONDS` (default 600, 30 to 86400) after the publish, then doubling up to `RATATOSKR__TOMBSTONE__RESEND_CAP_SECONDS` (default 21600, at most 604800). The acknowledgement `knowledge.deletion.acknowledged.v1` is consumed from the Edge-provisioned durable `ratatoskr_claude_deletion_acks`; a `refused` one stops the resend and is counted in `claude_archive_tombstone_refused_total`. The gauges `claude_archive_unacknowledged_tombstones` and `claude_archive_oldest_unacknowledged_tombstone_age_seconds` show the backlog and readiness does not depend on it. A deletion keeps every tombstone that is not acknowledged yet, and every erasure request that is not published yet.

A deletion also asks Edge to erase the stream copy of the published facts it removes: the pump records the stream sequence of every acknowledgement in `published_stream_seqs`, and the deletion reads them in the statement that removes the rows and enqueues one `platform.stream_erasure.requested.v1` per owner (at most 500 sequences each), published to `cmd.platform.stream_erasure.requested.v1`. The first publication of a row holds a row lock until its sequence is recorded, so a deletion that meets a fact in flight waits for the pump and still names the copy. The erasure is eventual and a deletion does not wait for it.

### Deployment

`deploy/systemd/ratatoskr-claude.service` is the unit, `deploy/systemd/claude.conf.example` its configuration and `deploy/sysusers.d/ratatoskr-claude.conf` its user ([spec](docs/specs/service-runtime.md)).

CI publishes the binary for the Raspberry Pi as `ghcr.io/po4yka/ratatoskr-claude:sha-<full commit SHA>` for each commit on `main`. Nothing on the host builds it. To check an artifact before you install it:

```bash
commit=<full commit SHA>
gh attestation verify "oci://ghcr.io/po4yka/ratatoskr-claude:sha-$commit" \
  --repo po4yka/ratatoskr-claude --source-digest "$commit" \
  --signer-workflow po4yka/ratatoskr-workspace/.github/workflows/reusable-release-artifact.yml
oras pull "ghcr.io/po4yka/ratatoskr-claude:sha-$commit" --output artifact
(cd artifact && sha256sum --check SHA256SUMS)
```

The service connects as the PostgreSQL role `ratatoskr_claude` to the shared `ratatoskr` database on port 5432 and applies `schema.sql` itself at startup, which creates the `claude_archive` schema. Provision in this order: Platform's `deploy/postgres/01-database-and-roles.sql`, the first Edge start, Platform's `02-grants.sql`, then `deploy/postgres/role.sql` of this repository before the first start of this service, run by a PostgreSQL administrator, followed by `\password ratatoskr_claude` and the same password in `RATATOSKR__STORAGE__DATABASE_URL`. The role has no privilege beyond `connect` and `create` on the database; nothing is seeded by hand, because the first receipt from a mapped Platform user creates the archive account. The event bus identity is the `CLAUDE` stanza of Platform's `deploy/nats/ratatoskr.conf`; its seed is installed at `/etc/ratatoskr/claude.nkey` and is read when the service opens a broker connection: the relay takes a rotated seed after the next failed publish pass, and the consumers take it at the next restart of the process. The stanza lets the identity subscribe only to `_INBOX_claude.>`, so reload NATS and deploy the services of one snapshot together.
