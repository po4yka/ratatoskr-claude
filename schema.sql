-- The Claude Archive database, in one file.
--
-- `ratatoskr-claude-archive` applies this at startup, to a fresh database. There is no migration
-- ledger and no incremental history: no database holds data that has to survive a schema change. A
-- schema change edits this file in place; the next fresh database has it.
--
-- One schema: `claude_archive` — everything the Claude bounded context owns. The table inventory
-- follows the conceptual data list in AGENTS.md: accounts, organizations, exports, import runs,
-- projects and project sources, conversation graphs (messages, relations, content parts),
-- Artifacts and their versions, assets, revisions, tombstones, completeness reports, and the
-- outbox/inbox event machinery. Compliance cursors join when a Compliance adapter does.
--
-- Conventions, applied uniformly and stated once here:
--
--   * Identifiers are UUIDv7 minted by the application, never by the database. A database default
--     would produce v4, so there is deliberately no DEFAULT on any id column: a missing id is an
--     insert error rather than a silently wrong version.
--
--   * Closed vocabularies are `text` with a named CHECK, not a PostgreSQL enum: adding a value to
--     an enum cannot run inside one transaction and removing one is a table rewrite; a CHECK is
--     altered by one statement.
--
--   * Every timestamp is `timestamptz`. `timestamp` would silently record the server's local time.
--
--   * Hashes are stored in `bytea` and the column is named `*_hash`. No column here holds a
--     credential in a readable form; chat bodies live only as blob references or preserved raw
--     records, never as log-adjacent columns.
--
--   * References to identifiers owned by other services (`*_ref`) or other schemas are plain uuid
--     columns with no REFERENCES clause. No foreign key crosses the schema boundary.
--
--   * Absence is never deletion: upstream state is an observed vocabulary, tombstones require
--     explicit evidence, and every externally identified record scopes its uniqueness to its
--     owning parent so two accounts can hold the same provider id without colliding.
create schema claude_archive;

comment on schema claude_archive is
    'State owned exclusively by ratatoskr-claude. Accounts and organizations, export snapshots, '
    'import runs, projects and project knowledge sources, conversation graphs, Artifacts, assets, '
    'revisions, tombstones, completeness evidence, and the event machinery.';

-- One row: when this definition was applied. A file of the blob store from before that time belongs
-- to an earlier database, whose rows this one does not have.
create table claude_archive.database_origin (
    singleton  boolean     primary key default true check (singleton),
    created_at timestamptz not null default now(),
    -- When the last complete pass of the blob sweep began. In a restored database it is as old as the
    -- backup.
    last_sweep_at timestamptz
);

insert into claude_archive.database_origin default values;

comment on table claude_archive.database_origin is
    'When the database was created. The blob sweep erases no file that is older.';

-- ---------------------------------------------------------------------------------------------
-- accounts
-- ---------------------------------------------------------------------------------------------
--
-- One row per provider account discovered through any acquisition mode. The external identifier is
-- stable; display names are mutable observation data.

create table claude_archive.accounts (
    account_id           uuid        primary key,
    external_account_id  text        not null,
    display_name         text,
    observed_first_at    timestamptz not null default now(),
    observed_last_at     timestamptz not null default now(),
    constraint accounts_external_account_id_key unique (external_account_id)
);

comment on table claude_archive.accounts is
    'Claude accounts as observed across acquisitions. Identity is the provider id, not a name.';

-- ---------------------------------------------------------------------------------------------
-- organizations
-- ---------------------------------------------------------------------------------------------

create table claude_archive.organizations (
    organization_id           uuid        primary key,
    external_organization_id  text        not null,
    name                      text,
    plan                      text,
    observed_first_at         timestamptz not null default now(),
    observed_last_at          timestamptz not null default now(),
    constraint organizations_external_organization_id_key unique (external_organization_id)
);

comment on table claude_archive.organizations is
    'Organizations/workspaces discovered through organization exports or Compliance data.';

-- ---------------------------------------------------------------------------------------------
-- exports
-- ---------------------------------------------------------------------------------------------
--
-- One immutable provider snapshot: the archive hash names the bytes stored content-addressed in
-- the BlobStore. Receiving the same archive twice deduplicates here by hash.

create table claude_archive.exports (
    export_id        uuid        primary key,
    ai_archive_id    uuid        not null,
    account_ref      uuid        references claude_archive.accounts (account_id),
    organization_ref uuid        references claude_archive.organizations (organization_id),
    acquisition      text        not null,
    archive_hash     bytea       not null,
    blob_ref         text        not null,
    byte_size        bigint      not null check (byte_size >= 0),
    detected_schema  text,
    parser_version   text,
    received_at      timestamptz not null,
    constraint exports_scope_check check (num_nonnulls(account_ref, organization_ref) = 1),
    constraint exports_acquisition_check
        check (acquisition in ('consumer_export', 'organization_export', 'compliance_api',
                               'manual_conversation_capture', 'legacy_import'))
);

create unique index exports_account_archive_hash_key
    on claude_archive.exports (account_ref, archive_hash)
    where account_ref is not null;
create unique index exports_organization_archive_hash_key
    on claude_archive.exports (organization_ref, archive_hash)
    where organization_ref is not null;
create index exports_listing_idx
    on claude_archive.exports (account_ref, received_at desc) where account_ref is not null;

comment on table claude_archive.exports is
    'One immutable snapshot of provider evidence: hash, BlobStore reference, acquisition mode.';
comment on constraint exports_acquisition_check on claude_archive.exports is
    'How this snapshot was obtained. Closed vocabulary; authority differs per mode.';

-- ---------------------------------------------------------------------------------------------
-- import_runs
-- ---------------------------------------------------------------------------------------------
--
-- One restartable pass over an export. States follow the documented intake machine; `partial` is a
-- visible terminal class, never folded into success or failure.

create table claude_archive.import_runs (
    run_id         uuid        primary key,
    export_id      uuid        not null references claude_archive.exports (export_id),
    state          text        not null,
    warnings       jsonb,
    started_at     timestamptz not null default now(),
    finished_at    timestamptz,
    attempt_count   integer     not null default 0 check (attempt_count >= 0),
    next_attempt_at timestamptz,
    constraint import_runs_state_check
        check (state in ('received', 'stored', 'inspecting', 'schema_detected', 'extracting',
                         'staging', 'validating', 'reconciling', 'publishing', 'completed',
                         'partial', 'failed', 'quarantined', 'cancelled'))
);

comment on table claude_archive.import_runs is
    'Import progress over one snapshot, with durable warnings for anything dropped or unknown.';
comment on column claude_archive.import_runs.next_attempt_at is
    'Set when an attempt starts, so a run that fails or ends the process goes behind the others.';

-- Platform operation correlation is durable at raw receipt, while terminal
-- reporting waits for the import result. Multiple operations may reuse one
-- immutable export and its import run.
create index import_runs_export_idx on claude_archive.import_runs (export_id);

create table claude_archive.platform_operation_imports (
    operation_id uuid primary key,
    export_id    uuid not null references claude_archive.exports (export_id),
    import_run_id uuid not null references claude_archive.import_runs (run_id),
    created_at   timestamptz not null default now(),
    reported_at  timestamptz
);

create table claude_archive.operation_cancels (
    operation_id uuid        primary key,
    tenant_ref   text        not null,
    requested_at timestamptz not null default now()
);

comment on table claude_archive.operation_cancels is
    'Cancels of Platform that are not applied yet. An operation that never arrives here is dropped '
    'after a day, so there is no foreign key.';

-- ---------------------------------------------------------------------------------------------
-- projects
-- ---------------------------------------------------------------------------------------------

create table claude_archive.projects (
    project_id            uuid        primary key,
    account_id            uuid        not null references claude_archive.accounts (account_id),
    external_project_id   text        not null,
    title                 text,
    description           text,
    instructions          text,
    instructions_blob_ref text,
    parser_name           text,
    parser_version        text,
    upstream_state        text        not null,
    local_backup_status   text        not null default 'reference_only',
    content_digest        text,
    provider_updated_at   timestamptz,
    created_at            timestamptz not null default now(),
    updated_at            timestamptz not null default now(),
    constraint projects_parser_stamp_check
        check ((parser_name is null) = (parser_version is null)),
    constraint projects_account_external_key unique (account_id, external_project_id),
    constraint projects_upstream_state_check
        check (upstream_state in ('present', 'missing_from_latest_snapshot', 'explicitly_deleted',
                                  'access_lost', 'unknown')),
    constraint projects_local_backup_status_check
        check (local_backup_status in ('reference_only', 'locally_backed_up'))
);

comment on table claude_archive.projects is
    'Discovered projects. Upstream state stays conservative: absence is never deletion.';
comment on column claude_archive.projects.instructions_blob_ref is
    'BlobStore reference of the project instructions when the source proved them, else null.';
comment on column claude_archive.projects.local_backup_status is
    'Evidence-derived local preservation result, independent of authorization or connectivity.';
comment on column claude_archive.projects.content_digest is
    'Digest of the content the row holds now, the version the provider changed last. '
    'entity_versions keeps the version each retained export presented (XR-021 CONTRACTS.md R4-03).';
comment on column claude_archive.projects.parser_name is
    'Parser release that last wrote this row; null when the row did not come from a parser. A reparse that reads '
    'unchanged content leaves the stamp alone, so the published content digest stays stable.';

create index projects_listing_idx
    on claude_archive.projects (account_id, created_at desc, project_id desc);

-- ---------------------------------------------------------------------------------------------
-- project_sources
-- ---------------------------------------------------------------------------------------------
--
-- Project knowledge entries: files, pasted text, code, and external references. A reference
-- without local bytes has locally_backed_up false — that flag is the honesty boundary between
-- "we know about it" and "we preserve it".

create table claude_archive.project_sources (
    source_id             uuid        primary key,
    project_id            uuid        not null references claude_archive.projects (project_id),
    external_source_id    text        not null,
    source_kind           text        not null,
    title                 text,
    mime_type             text,
    byte_size             bigint,
    content_hash          bytea,
    blob_ref              text,
    provider_reference    text,
    locally_backed_up     boolean     not null default false,
    first_seen_at         timestamptz not null default now(),
    last_seen_at          timestamptz not null default now(),
    constraint project_sources_project_external_key unique (project_id, external_source_id),
    constraint project_sources_kind_check
        check (source_kind in ('file', 'text', 'code', 'external_reference', 'unknown'))
);

comment on table claude_archive.project_sources is
    'Project knowledge entries with their backup status stated per entry, never implied.';

create index project_sources_blob_idx on claude_archive.project_sources (blob_ref)
    where blob_ref is not null;

-- ---------------------------------------------------------------------------------------------
-- conversations
-- ---------------------------------------------------------------------------------------------

create table claude_archive.conversations (
    conversation_id          uuid        primary key,
    account_id               uuid        not null references claude_archive.accounts (account_id),
    external_conversation_id text        not null,
    project_id               uuid        references claude_archive.projects (project_id)
                                         on delete set null,
    title                    text,
    upstream_state           text        not null,
    local_backup_status      text        not null default 'reference_only',
    external_project_id      text,
    provider_created_at      timestamptz,
    provider_updated_at      timestamptz,
    listed_at                timestamptz not null default now(),
    parser_name              text,
    parser_version           text,
    content_digest           text,
    first_seen_at            timestamptz not null default now(),
    last_seen_at             timestamptz not null default now(),
    constraint conversations_parser_stamp_check
        check ((parser_name is null) = (parser_version is null)),
    constraint conversations_account_external_key unique (account_id, external_conversation_id),
    constraint conversations_upstream_state_check
        check (upstream_state in ('present', 'missing_from_latest_snapshot', 'explicitly_deleted',
                                  'access_lost', 'unknown')),
    constraint conversations_local_backup_status_check
        check (local_backup_status in ('reference_only', 'locally_backed_up'))
);

comment on table claude_archive.conversations is
    'Conversation roots scoped to their account so provider ids stay distinct across accounts.';
comment on column claude_archive.conversations.external_project_id is
    'The project the provider named. project_id follows when that project is imported, which can be '
    'in a later part of the same export.';
comment on column claude_archive.conversations.local_backup_status is
    'Evidence-derived local preservation result, independent of authorization or connectivity.';
comment on column claude_archive.conversations.content_digest is
    'Digest of the content the row holds now, the version the provider changed last. '
    'entity_versions keeps the version each retained export presented (XR-021 CONTRACTS.md R4-03).';

comment on column claude_archive.conversations.listed_at is
    'The place of the conversation in the listing of its owner: the provider creation time at the '
    'first import, or the time of that import. It never changes, so a walk through pages is stable.';

create index conversations_listing_idx
    on claude_archive.conversations (account_id, listed_at desc, conversation_id desc);
create index conversations_project_listing_idx
    on claude_archive.conversations (project_id, listed_at desc, conversation_id desc);
create index conversations_unlinked_project_idx
    on claude_archive.conversations (account_id, external_project_id)
    where project_id is null and external_project_id is not null;

-- ---------------------------------------------------------------------------------------------
-- messages
-- ---------------------------------------------------------------------------------------------
--
-- Nodes of the conversation graph. parent_message_id makes edits, regenerations, and branches
-- edges rather than overwrites; hidden/tool roles are first-class rows.

create table claude_archive.messages (
    message_id          uuid        primary key,
    conversation_id     uuid        not null references claude_archive.conversations (conversation_id),
    external_message_id text,
    parent_message_id   uuid        references claude_archive.messages (message_id),
    role                text        not null,
    model               text,
    provider_created_at timestamptz,
    source_ordinal      integer     check (source_ordinal >= 0),
    parser_name         text,
    parser_version      text,
    first_seen_at       timestamptz not null default now(),
    last_seen_at        timestamptz not null default now(),
    constraint messages_parser_stamp_check
        check ((parser_name is null) = (parser_version is null)),
    constraint messages_conversation_external_key unique (conversation_id, external_message_id),
    constraint messages_role_check
        check (role in ('user', 'assistant', 'system', 'tool', 'internal', 'unknown'))
);

comment on table claude_archive.messages is
    'Graph nodes: one row per observed message revision root, linked through parent edges.';
comment on column claude_archive.messages.parent_message_id is
    'A parent edge must point inside the same conversation. PostgreSQL cannot express that '
    'declaratively (no subqueries in CHECK), so the importer owns the validation.';

create index messages_reading_idx on claude_archive.messages
    (conversation_id, (coalesce(source_ordinal, 2147483647)), message_id);
create index messages_parent_idx on claude_archive.messages (parent_message_id)
    where parent_message_id is not null;

-- ---------------------------------------------------------------------------------------------
-- message_relations
-- ---------------------------------------------------------------------------------------------

create table claude_archive.message_relations (
    relation_id       uuid primary key,
    parent_message_id uuid not null references claude_archive.messages (message_id),
    child_message_id  uuid not null references claude_archive.messages (message_id),
    relation_kind     text not null,
    constraint message_relations_parent_child_kind_key
        unique (parent_message_id, child_message_id, relation_kind),
    constraint message_relations_kind_check
        check (relation_kind in ('edit', 'regeneration', 'branch_continuation', 'tool_response'))
);

comment on table claude_archive.message_relations is
    'Typed graph edges: what replaced, regenerated, branched from, or answered what.';

-- ---------------------------------------------------------------------------------------------
-- content_parts
-- ---------------------------------------------------------------------------------------------
--
-- Typed heterogeneous parts inside one message, order preserved by part_index. Exactly one carrier
-- holds the substance: inline body, blob reference, or preserved unknown payload.

create table claude_archive.content_parts (
    content_part_id uuid        primary key,
    message_id      uuid        not null references claude_archive.messages (message_id),
    part_index      integer     not null check (part_index >= 0),
    part_kind       text        not null,
    body            text,
    blob_ref        text,
    mime_type       text,
    payload         jsonb,
    constraint content_parts_carrier_check
        check (num_nonnulls(body, blob_ref, payload) > 0),
    constraint content_parts_message_index_key unique (message_id, part_index),
    constraint content_parts_kind_check
        check (part_kind in ('text', 'markdown', 'image', 'file', 'code', 'citation',
                             'tool_call', 'tool_result', 'artifact', 'thinking', 'document',
                             'attachment', 'injected_prompt', 'unknown'))
);

comment on table claude_archive.content_parts is
    'Ordered typed parts; Unknown keeps provider changes forward-compatible.';

-- ---------------------------------------------------------------------------------------------
-- artifacts
-- ---------------------------------------------------------------------------------------------
--
-- First-class versioned objects. An observation may name one project, conversation, or message
-- owner; a source that supplies none remains explicitly unscoped rather than invented.

create table claude_archive.artifacts (
    artifact_id          uuid        primary key,
    account_id           uuid        not null references claude_archive.accounts (account_id),
    conversation_id      uuid        references claude_archive.conversations (conversation_id),
    message_id           uuid        references claude_archive.messages (message_id),
    project_id           uuid        references claude_archive.projects (project_id),
    external_artifact_id text        not null,
    artifact_type        text,
    language             text,
    title                text,
    upstream_state       text        not null,
    local_backup_status  text        not null default 'reference_only',
    parser_name          text,
    parser_version       text,
    content_digest       text,
    first_seen_at        timestamptz not null default now(),
    last_seen_at         timestamptz not null default now(),
    constraint artifacts_parser_stamp_check
        check ((parser_name is null) = (parser_version is null)),
    constraint artifacts_single_scope_check
        check (num_nonnulls(conversation_id, message_id, project_id) <= 1),
    constraint artifacts_upstream_state_check
        check (upstream_state in ('present', 'missing_from_latest_snapshot', 'explicitly_deleted',
                                  'access_lost', 'unknown')),
    constraint artifacts_local_backup_status_check
        check (local_backup_status in ('reference_only', 'locally_backed_up'))
);

comment on table claude_archive.artifacts is
    'Artifact identity separate from assistant text; versions carry the contents.';
comment on column claude_archive.artifacts.account_id is
    'The account that owns the Artifact. With the scope (message, conversation, project or none) and the provider id it is the identity of the Artifact, so a later export of the same account observes this row instead of inserting another.';
comment on column claude_archive.artifacts.content_digest is
    'Digest of the title, type, language and list of versions that the row holds now. '
    'entity_versions keeps the ones each retained export presented.';
comment on column claude_archive.artifacts.local_backup_status is
    'Evidence-derived local preservation result, independent of authorization or connectivity.';

create unique index artifacts_conversation_external_key
    on claude_archive.artifacts (conversation_id, external_artifact_id)
    where conversation_id is not null;
create unique index artifacts_project_external_key
    on claude_archive.artifacts (project_id, external_artifact_id)
    where project_id is not null;
create unique index artifacts_message_external_key
    on claude_archive.artifacts (message_id, external_artifact_id)
    where message_id is not null;
create unique index artifacts_unscoped_external_key
    on claude_archive.artifacts (account_id, external_artifact_id)
    where conversation_id is null and message_id is null and project_id is null;
create index artifacts_listing_idx
    on claude_archive.artifacts (account_id, first_seen_at desc, artifact_id desc);

-- ---------------------------------------------------------------------------------------------
-- artifact_versions
-- ---------------------------------------------------------------------------------------------

create table claude_archive.artifact_versions (
    version_id                   uuid        primary key,
    artifact_id                  uuid        not null references claude_archive.artifacts (artifact_id),
    external_version_id          text        not null,
    previous_external_version_id text,
    version_index                bigint      not null check (version_index >= 0),
    blob_ref                     text,
    media_type                   text,
    content_hash                 bytea,
    byte_size                    bigint,
    raw_record                   jsonb,
    observed_at                  timestamptz not null default now(),
    constraint artifact_versions_artifact_index_key unique (artifact_id, version_index),
    constraint artifact_versions_artifact_external_key unique (artifact_id, external_version_id)
);

comment on table claude_archive.artifact_versions is
    'Every observed version, not only the latest; provider lineage and raw evidence stay explicit.';

-- ---------------------------------------------------------------------------------------------
-- external_references and backup_status_audits
-- ---------------------------------------------------------------------------------------------
--
-- A provider reference is not local preservation evidence. The root entity carries the current
-- derived status while this table keeps its opaque upstream reference separate from dashboard
-- surfaces. Audit rows name only stable identifiers and classifications, never private content.

create table claude_archive.external_references (
    reference_id     uuid        primary key,
    project_id       uuid        references claude_archive.projects (project_id),
    conversation_id  uuid        references claude_archive.conversations (conversation_id),
    artifact_id      uuid        references claude_archive.artifacts (artifact_id),
    provider_reference text,
    first_seen_at    timestamptz not null default now(),
    last_seen_at     timestamptz not null default now(),
    constraint external_references_subject_check
        check (num_nonnulls(project_id, conversation_id, artifact_id) = 1)
);

comment on table claude_archive.external_references is
    'Upstream Claude references kept distinct from verified local preservation evidence.';
comment on column claude_archive.external_references.provider_reference is
    'Opaque provider reference; not a local backup claim and never a normal log field.';

create unique index external_references_project_key
    on claude_archive.external_references (project_id) where project_id is not null;
create unique index external_references_conversation_key
    on claude_archive.external_references (conversation_id) where conversation_id is not null;
create unique index external_references_artifact_key
    on claude_archive.external_references (artifact_id) where artifact_id is not null;

create table claude_archive.backup_status_audits (
    audit_id            uuid        primary key,
    reference_id         uuid        not null references claude_archive.external_references (reference_id),
    external_entity_id  text        not null,
    previous_status     text        not null,
    new_status          text        not null,
    evidence_kind       text        not null,
    observed_at         timestamptz not null,
    constraint backup_status_audits_previous_status_check
        check (previous_status in ('reference_only', 'locally_backed_up')),
    constraint backup_status_audits_new_status_check
        check (new_status in ('reference_only', 'locally_backed_up')),
    constraint backup_status_audits_evidence_kind_check
        check (evidence_kind in ('missing', 'verified', 'quarantined'))
);

comment on table claude_archive.backup_status_audits is
    'Append-only content-free transitions of evidence-derived local backup status.';

-- ---------------------------------------------------------------------------------------------
-- assets
-- ---------------------------------------------------------------------------------------------
--
-- Uploaded user files, generated outputs, knowledge files, and Artifact assets. Kind separates
-- provenance classes that must never be conflated in reporting.

create table claude_archive.assets (
    asset_id          uuid        primary key,
    asset_kind        text        not null,
    external_asset_id text,
    filename          text,
    mime_type         text,
    byte_size         bigint,
    content_hash      bytea,
    blob_ref          text,
    message_id        uuid        references claude_archive.messages (message_id),
    source_id         uuid        references claude_archive.project_sources (source_id),
    first_seen_at     timestamptz not null default now(),
    last_seen_at      timestamptz not null default now(),
    constraint assets_kind_check
        check (asset_kind in ('upload', 'generated_output', 'knowledge_file', 'artifact_asset',
                              'unknown')),
    constraint assets_content_or_reference_check
        check (blob_ref is not null or content_hash is null)
);

comment on table claude_archive.assets is
    'Referenced files with their archival status; a URL alone is not a backed-up asset.';

create unique index assets_content_hash_key
    on claude_archive.assets (content_hash)
    where content_hash is not null;
create index assets_blob_idx on claude_archive.assets (blob_ref) where blob_ref is not null;

-- ---------------------------------------------------------------------------------------------
-- revisions
-- ---------------------------------------------------------------------------------------------
--
-- Immutable observations: a changed provider record adds a revision, never overwrites history.

create table claude_archive.revisions (
    revision_id    uuid        primary key,
    subject_kind   text        not null,
    subject_id     uuid        not null,
    export_id      uuid        references claude_archive.exports (export_id),
    revision_index bigint      not null check (revision_index >= 0),
    observed_at    timestamptz not null default now(),
    raw_record     jsonb,
    constraint revisions_subject_kind_check
        check (subject_kind in ('project', 'conversation', 'message', 'content_part',
                                'artifact', 'artifact_version', 'asset')),
    constraint revisions_subject_revision_key unique (subject_kind, subject_id, revision_index)
);

comment on table claude_archive.revisions is
    'Per-subject observation history anchored to the snapshot that proved each state.';

-- ---------------------------------------------------------------------------------------------
-- tombstones
-- ---------------------------------------------------------------------------------------------
--
-- Explicit end-of-life records. Every reason requires evidence; absence from one snapshot can
-- never create a row here.

create table claude_archive.tombstones (
    tombstone_id       uuid        primary key,
    subject_kind       text        not null,
    subject_id         uuid        not null,
    reason             text        not null,
    evidence_export_id uuid        references claude_archive.exports (export_id),
    recorded_at        timestamptz not null default now(),
    constraint tombstones_subject_kind_check
        check (subject_kind in ('project', 'conversation', 'message', 'content_part',
                                'artifact', 'artifact_version', 'asset')),
    constraint tombstones_reason_check
        check (reason in ('provider_deletion', 'compliance_request', 'retention_policy',
                          'access_loss', 'owner_removal', 'unknown'))
);

comment on table claude_archive.tombstones is
    'Evidence-carrying deletion/access-loss records; access loss is distinct from deletion.';
comment on constraint tombstones_reason_check on claude_archive.tombstones is
    'Why the record ended or became unreachable. Never inferred from mere absence.';

-- ---------------------------------------------------------------------------------------------
-- completeness_reports
-- ---------------------------------------------------------------------------------------------

create table claude_archive.completeness_reports (
    report_id         uuid        primary key,
    run_id            uuid        not null references claude_archive.import_runs (run_id),
    status            text        not null,
    discovered_counts jsonb       not null default '{}',
    missing_assets    integer     not null default 0 check (missing_assets >= 0),
    unknown_variants  integer     not null default 0 check (unknown_variants >= 0),
    warnings          jsonb,
    created_at        timestamptz not null default now(),
    constraint completeness_reports_status_check
        check (status in ('complete', 'conversations_complete', 'structurally_partial',
                          'assets_partial', 'unknown', 'failed_validation'))
);

create unique index completeness_reports_run_key
    on claude_archive.completeness_reports (run_id);

comment on table claude_archive.completeness_reports is
    'The durable honesty receipt of one import: what exists, what is missing, what is unknown.';
comment on constraint completeness_reports_status_check on claude_archive.completeness_reports is
    '`complete` requires positive evidence from a known schema; it is never the default.';

-- ---------------------------------------------------------------------------------------------
-- export observations and extracted artifacts
-- ---------------------------------------------------------------------------------------------
--
-- First/last-seen projection columns cannot prove which retained raw export evidenced a subject.
-- These explicit edges are the authority for scoped deletion and reparse comparison.

create table claude_archive.export_observations (
    export_id    uuid        not null references claude_archive.exports (export_id) on delete cascade,
    subject_kind text        not null,
    subject_id   uuid        not null,
    observed_at  timestamptz not null default now(),
    content_digest text,
    constraint export_observations_pkey primary key (export_id, subject_kind, subject_id),
    constraint export_observations_subject_kind_check
        check (subject_kind in ('project', 'project_source', 'conversation', 'message',
                                'content_part', 'artifact', 'artifact_version', 'asset',
                                'external_reference')),
    constraint export_observation_identity_unique unique (export_id, subject_kind, subject_id)
);

comment on table claude_archive.export_observations is
    'Explicit raw-export provenance for every normalized subject observation.';
comment on column claude_archive.export_observations.content_digest is
    'The digest of the version of a project, project document, conversation or Artifact this export presented, naming a row of '
    'entity_versions. Null for every other subject kind.';

-- The content each export presented for a project or conversation, the name and text blob of a
-- project document, and the names and version list of an Artifact, one row per distinct version. The shared row holds only the current version, so
-- this is what a privacy deletion restores a record from when the export that wrote the current
-- version is deleted (XR-021 CONTRACTS.md R4-03). A version lives exactly as long as some export
-- names its digest; the deletion removes the rest, so no content of a deleted export survives here.
-- There is no foreign key: entity_id names a project, a document, a conversation or an Artifact by kind, and
-- deletion removes the versions of records that no longer exist.
create table claude_archive.entity_versions (
    entity_kind    text        not null,
    entity_id      uuid        not null,
    content_digest text        not null,
    snapshot       jsonb       not null,
    blob_refs      text[]      not null default '{}',
    recorded_at    timestamptz not null default now(),
    constraint entity_versions_pkey primary key (entity_kind, entity_id, content_digest),
    constraint entity_versions_kind_check check (entity_kind in ('project', 'project_source', 'conversation', 'artifact'))
);

create index entity_versions_blob_refs_idx on claude_archive.entity_versions using gin (blob_refs);

comment on table claude_archive.entity_versions is
    'One snapshot per distinct version of a project, document, conversation or Artifact while some export names it.';
comment on column claude_archive.entity_versions.blob_refs is
    'The blobs that the snapshot names: the text of a document or of the versions of an Artifact. A row names them, so they stay.';

create table claude_archive.extracted_artifacts (
    extracted_artifact_id uuid        primary key,
    export_id              uuid        not null references claude_archive.exports (export_id) on delete cascade,
    artifact_index         integer     not null check (artifact_index >= 0),
    artifact_kind          text        not null,
    blob_ref               text        not null,
    content_hash           bytea       not null,
    byte_size              bigint      not null check (byte_size >= 0),
    recorded_at            timestamptz not null default now(),
    constraint extracted_artifacts_kind_check
        check (artifact_kind in ('entry', 'asset', 'manifest', 'unknown')),
    constraint extracted_artifact_identity_unique unique (export_id, artifact_index)
);

comment on table claude_archive.extracted_artifacts is
    'Bounded extraction outputs whose storage keys never derive from provider filenames.';

-- ---------------------------------------------------------------------------------------------
-- portable export operations
-- ---------------------------------------------------------------------------------------------

create table claude_archive.portable_exports (
    portable_export_id uuid        primary key,
    tenant_ref         text        not null,
    state              text        not null,
    filters            jsonb       not null default '{}',
    manifest_hash      bytea,
    output_blob_ref    text,
    correlation_id     text        not null,
    started_at         timestamptz not null default now(),
    completed_at       timestamptz,
    constraint portable_exports_state_check
        check (state in ('requested', 'rendering', 'completed', 'failed')),
    constraint portable_exports_filters_object_check check (jsonb_typeof(filters) = 'object'),
    constraint portable_exports_operation_unique unique (tenant_ref, correlation_id)
);

comment on table claude_archive.portable_exports is
    'Content-free operation state for tenant-scoped deterministic local exports.';

-- ---------------------------------------------------------------------------------------------
-- privacy deletion
-- ---------------------------------------------------------------------------------------------
--
-- The tenant reference is an opaque internal contract reference, not a provider account id. Audit
-- rows deliberately carry no tenant or source identifier because they survive tenant erasure.

create table claude_archive.privacy_deletion_requests (
    request_id        uuid        primary key,
    tenant_ref        text        not null,
    -- The archive account of the scope. No foreign key: the request outlives the account.
    account_id        uuid        not null,
    request_key       text        not null,
    scope_kind        text        not null,
    scope_id          uuid,
    state             text        not null,
    completion_report jsonb,
    error_code        text,
    correlation_id    text        not null,
    evidence_blob_ref text,
    rows_removed_at   timestamptz,
    requested_at      timestamptz not null default now(),
    completed_at      timestamptz,
    constraint privacy_deletion_scope_kind_check
        check (scope_kind in ('raw_export', 'conversation', 'tenant')),
    constraint privacy_deletion_scope_shape check (
        (scope_kind = 'tenant' and scope_id is null)
        or (scope_kind in ('raw_export', 'conversation') and scope_id is not null)
    ),
    constraint privacy_deletion_state_check
        check (state in ('planned', 'purging', 'completed', 'failed')),
    constraint privacy_deletion_request_identity_unique unique (tenant_ref, request_key)
);

create table claude_archive.privacy_deletion_items (
    request_id    uuid    not null references claude_archive.privacy_deletion_requests (request_id) on delete cascade,
    item_index    integer not null check (item_index >= 0),
    item_kind     text    not null,
    subject_id    text    not null,
    action        text    not null,
    state         text    not null default 'planned',
    blob_ref      text,
    error_code    text,
    constraint privacy_deletion_items_pkey primary key (request_id, item_index),
    constraint privacy_deletion_items_kind_check
        check (item_kind in ('raw_archive', 'extracted_artifact', 'import_run',
                             'completeness_report', 'unknown_record', 'project',
                             'project_source', 'conversation', 'message', 'message_relation',
                             'content_part', 'artifact', 'artifact_version', 'asset',
                             'external_reference', 'revision', 'analysis_link', 'inbox',
                             'outbox', 'downstream_tombstone', 'shared_blob')),
    constraint privacy_deletion_items_action_check
        check (action in ('erase_blob', 'remove_record', 'retain_shared',
                          'retain_evidenced', 'emit_tombstone')),
    constraint privacy_deletion_items_state_check
        check (state in ('planned', 'purged', 'retained', 'finalized', 'failed')),
    constraint privacy_deletion_request_item_identity_unique
        unique (request_id, item_kind, subject_id, action)
);

create table claude_archive.privacy_deletion_audits (
    request_id        uuid        primary key references claude_archive.privacy_deletion_requests (request_id),
    scope_kind        text        not null,
    category_counts   jsonb       not null,
    correlation_id    text        not null,
    outcome           text        not null,
    evidence_blob_ref text        not null,
    completed_at      timestamptz not null,
    constraint privacy_deletion_audits_scope_kind_check
        check (scope_kind in ('raw_export', 'conversation', 'tenant')),
    constraint privacy_deletion_audits_counts_object_check
        check (jsonb_typeof(category_counts) = 'object'),
    constraint privacy_deletion_audits_outcome_check
        check (outcome in ('completed', 'failed')),
    constraint privacy_deletion_audit_request_unique unique (request_id)
);

comment on table claude_archive.privacy_deletion_audits is
    'Content-free terminal privacy evidence: opaque operation id, counts, outcome, and audit blob.';

-- ---------------------------------------------------------------------------------------------
-- reparse and parser-version migration
-- ---------------------------------------------------------------------------------------------

create table claude_archive.reparse_runs (
    reparse_run_id        uuid        primary key,
    tenant_ref            text        not null,
    export_id             uuid        not null references claude_archive.exports (export_id),
    parser_name           text        not null,
    parser_version        text        not null,
    raw_fingerprint       bytea       not null,
    registry_fingerprint  bytea       not null,
    projection_fingerprint bytea      not null,
    plan_fingerprint      bytea       not null,
    dry_run               boolean     not null default false,
    state                 text        not null,
    report                jsonb       not null,
    correlation_id        text        not null,
    started_at            timestamptz not null default now(),
    completed_at          timestamptz,
    constraint reparse_runs_applied_only_check check (not dry_run),
    constraint reparse_runs_state_check check (state in ('applied', 'unchanged', 'failed')),
    constraint reparse_runs_report_object_check check (jsonb_typeof(report) = 'object'),
    constraint reparse_execution_identity_unique unique (
        export_id, parser_name, parser_version, raw_fingerprint,
        registry_fingerprint, projection_fingerprint
    )
);

create table claude_archive.parser_migration_reports (
    migration_report_id uuid        primary key,
    tenant_ref          text        not null,
    operation_key       text        not null,
    parser_name         text        not null,
    parser_version      text        not null,
    plan_fingerprint    bytea       not null,
    dry_run             boolean     not null default false,
    state               text        not null,
    report              jsonb       not null,
    correlation_id      text        not null,
    started_at          timestamptz not null default now(),
    completed_at        timestamptz,
    constraint parser_migration_reports_state_check
        check (state in ('planned', 'completed', 'partial', 'failed')),
    constraint parser_migration_reports_report_object_check check (jsonb_typeof(report) = 'object'),
    constraint parser_migration_operation_identity_unique unique (tenant_ref, operation_key)
);

-- ---------------------------------------------------------------------------------------------
-- outbox_events
-- ---------------------------------------------------------------------------------------------

create table claude_archive.outbox_events (
    event_id        uuid        primary key,
    event_type      text        not null,
    aggregate_type  text        not null,
    aggregate_id    text        not null,
    envelope        jsonb       not null,
    payload_digest  bytea       not null,
    correlation_id  text        not null,
    causation_id    text,
    tenant_ref      text,
    occurred_at     timestamptz not null,
    published_at    timestamptz,
    attempt_count   integer     not null default 0,
    next_attempt_at timestamptz,
    last_error      text,
    undeliverable_at timestamptz,
    published_stream_seqs bigint[] not null default '{}',
    acknowledged_at timestamptz,
    ack_outcome     text,
    resend_count    integer     not null default 0,
    next_resend_at  timestamptz,
    constraint outbox_events_ack_outcome_check
        check (ack_outcome in ('applied', 'refused')),
    constraint outbox_events_event_type_check
        check (event_type in ('platform.operation.reported.v1',
                              'ai_archive.archive.imported.v1',
                              'ai_archive.conversation.added.v1',
                              'ai_archive.conversation.updated.v1',
                              'ai_archive.project.added.v1',
                              'ai_archive.project.updated.v1',
                              'ai_archive.artifact.added.v1',
                              'ai_archive.artifact.updated.v1',
                              'ai_archive.subject.tombstoned.v1',
                              'platform.stream_erasure.requested.v1')),
    constraint outbox_events_aggregate_type_check
        check (aggregate_type in ('operation', 'export', 'import_run', 'project', 'conversation', 'message',
                                  'artifact', 'asset', 'archive', 'tombstone', 'privacy_request')),
    constraint outbox_events_envelope_object_check check (jsonb_typeof(envelope) = 'object'),
    constraint outbox_events_event_payload_key unique (event_type, payload_digest)
);

comment on table claude_archive.outbox_events is
    'Transactional outbox storing the complete published EventEnvelope. Rows become at-least-once publications; replay converges without rebuilding private payloads.';

comment on column claude_archive.outbox_events.undeliverable_at is
    'Set when the stored envelope is larger than the connected broker accepts, so retrying can never help. The pump skips the row, records last_error = payload_too_large, and the row never makes readiness false.';

comment on column claude_archive.outbox_events.published_stream_seqs is
    'The stream sequence of every broker acknowledgement the pump received for the row, ascending and without duplicates (XR-021 CONTRACTS.md R6-03 rule 1). A duplicate acknowledgement adds nothing; a republish after the duplicate window adds the new copy. A deletion that removes a published fact row reads this array in the statement that deletes the row and asks Edge to erase every message it names.';

comment on column claude_archive.outbox_events.next_resend_at is
    'Only rows of ai_archive.subject.tombstoned.v1 use the four acknowledgement columns (XR-021 CONTRACTS.md R5-11). The pump publishes a published, unacknowledged tombstone again when this time has passed, and stops when acknowledged_at is set.';

create index outbox_events_resend_idx
    on claude_archive.outbox_events (next_resend_at)
    where event_type = 'ai_archive.subject.tombstoned.v1' and published_at is not null
      and acknowledged_at is null;

create index outbox_events_unpublished_idx
    on claude_archive.outbox_events (next_attempt_at)
    where published_at is null and undeliverable_at is null;

-- The projection reads the latest fact of every subject it announces; this is that lookup.
create index outbox_events_subject_latest_idx
    on claude_archive.outbox_events (tenant_ref, aggregate_type, aggregate_id, occurred_at desc);

create unique index outbox_operation_report_once
    on claude_archive.outbox_events (event_type, aggregate_id)
    where event_type = 'platform.operation.reported.v1';

create unique index outbox_privacy_tombstone_once
    on claude_archive.outbox_events (event_type, aggregate_id, tenant_ref)
    where event_type = 'ai_archive.subject.tombstoned.v1';

-- The owner every subject was announced under (XR-021 CONTRACTS.md R5-06). A row is written in the
-- transaction that enqueues each ai_archive fact, so a deletion addresses a tombstone to the owner
-- Knowledge holds the subject under without reading the configured account mapping. There is no
-- foreign key: no export or account deletion cascades it, and a deletion removes its rows itself.
create table claude_archive.announced_subjects (
    subject_kind  text        not null,
    subject_id    text        not null,
    ai_archive_id uuid        not null,
    owner_ref     text        not null,
    account_id    uuid,
    announced_at  timestamptz not null default now(),
    constraint announced_subjects_pkey primary key (subject_kind, subject_id, owner_ref),
    constraint announced_subjects_kind_check
        check (subject_kind in ('archive', 'conversation', 'project', 'artifact')),
    constraint announced_subjects_owner_check
        check (owner_ref ~ '^user:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
);

comment on table claude_archive.announced_subjects is
    'The Platform user each archive, project, conversation and Artifact was announced under. account_id is the archive account of the announcing export, null when no export row exists.';

create index announced_subjects_account_idx on claude_archive.announced_subjects (account_id);
create index announced_subjects_archive_idx on claude_archive.announced_subjects (ai_archive_id);

-- Knowledge-derived interpretations remain links, never replacements for archive evidence.
create table claude_archive.knowledge_analysis_links (
    completion_event_id uuid primary key,
    ai_archive_id uuid not null,
    subject_kind text not null,
    subject_id text not null,
    content_digest_hex text not null,
    completed_at timestamptz not null,
    constraint knowledge_analysis_links_subject_check
        check (subject_kind in ('conversation', 'artifact')),
    constraint knowledge_analysis_links_digest_check
        check (content_digest_hex ~ '^[0-9a-f]{64}$'),
    constraint knowledge_analysis_links_revision_key unique (
        ai_archive_id, subject_kind, subject_id, content_digest_hex
    )
);

comment on table claude_archive.knowledge_analysis_links is
    'Validated Knowledge completion links. Every row names one already-published immutable archive revision.';

-- ---------------------------------------------------------------------------------------------
-- inbox: the definition of ratatoskr-service-runtime, which reads and writes it
-- ---------------------------------------------------------------------------------------------

create table claude_archive.inbox (
    consumer    text        not null,
    message_id  uuid        not null,
    subject     text        not null,
    outcome     text        not null,
    consumed_at timestamptz not null default clock_timestamp(),

    constraint inbox_message_is_consumed_once
        primary key (consumer, message_id),
    constraint inbox_outcome_is_known
        check (outcome in ('applied', 'skipped', 'rejected'))
);

comment on table claude_archive.inbox is
    'The messages that a consumer has finished, so that a redelivery changes nothing. Rows are deleted after 8 days.';
