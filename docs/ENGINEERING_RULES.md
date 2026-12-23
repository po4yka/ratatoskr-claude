# Claude archive engineering rules

> Last reviewed: 2026-12-23

This file holds the detailed rules that `AGENTS.md` points to. Read the section for the subsystem you
change. `docs/ARCHITECTURE.md` describes the target model; this file says what must stay true.

## Intake and import

### Acquisition

The modes in `receipt.rs` are `ConsumerExport`, `OrganizationExport`, `ComplianceApi`,
`ManualConversationCapture` and `LegacyImport`.

- Record the account, organization or workspace identity where it is available.
- Record the requested, received, imported and provider-event times separately, because they answer
  different questions.
- Record the archive hash, or the Compliance cursor and event identifier.
- A consumer export is a snapshot. Do not call it a live replica.
- Do not claim full project-knowledge coverage unless the actual export or API proves it.
- Organization data stays inside the owning organization and its authorization policy.

### Raw storage

- Compute SHA-256 while the bytes stream, and count them under the configured cap.
- Use content-addressed keys. A provider file name never becomes a storage path.
- Record the byte size, acquisition mode, account or workspace metadata and receive time.
- Check that the stored bytes can be read back and match the expected hash.
- Deduplicate an identical archive by hash, and keep the import and audit records of each delivery.
- Keep raw storage behind access control and out of ordinary logs.

### Archive inspection and extraction

A provider download is hostile input too, because the user's files are inside it.

- Reject an absolute path, a `..` segment, and two entries that normalize to the same name.
- Cap the archive size, the entry count, the nesting, the size of one entry, the total decompressed size
  and the compression ratio. Check the declared sizes first, and count the real bytes again while they
  stream, because a declared size can lie.
- Reject symlinks, hard links, devices and other special files.
- Detect the media type from content. Do not trust an extension.
- Extraction streams straight into the BlobStore. Any temporary directory is isolated, has restrictive
  permissions, and is removed only when this service created it.
- Treat file names, URLs, Markdown, code and Artifact content as untrusted data.
- A parse failure keeps the raw archive and a durable `failed` or `quarantined` run.

### Schema detection and parsers

- Give each detected schema a stable identifier, and give each parser a version and fixtures.
- Do not treat an unofficial sample as a permanent provider schema. A claim of support for a real export
  needs the admission process in [`testing/OWNER_FIXTURE_DISCOVERY.md`](testing/OWNER_FIXTURE_DISCOVERY.md).
- Keep unknown files, sections and record variants as raw references where that is safe.
- A parser upgrade creates a new normalized revision through a reprocessing run. It does not rewrite an
  earlier interpretation without evidence.
- Record parse warnings, missing relationships, unknown fields and variants, and asset mismatches.
- Keep personal and organization export variants explicit.
- Do not build one permissive `serde_json::Value` pipeline that reports success without a structural check.

### Import runs

`ImportState` in `import_state.rs` and the CHECK in `schema.sql` hold the states: `received`, `stored`,
`inspecting`, `schema_detected`, `extracting`, `staging`, `validating`, `reconciling`, `publishing`, and
the terminal states `completed`, `partial`, `failed` and `quarantined`. Change both together.

- A retry resumes from safe evidence or restarts a documented phase.
- Completion needs the relationship and asset checks, not only a successful JSON parse.
- `partial` is a successful terminal class with warnings. Do not hide it as `completed`.
- A run keeps its correlation, acquisition mode, parser version, and archive or event identity.

## Archive model

### Projects

[Architecture section 10](ARCHITECTURE.md#10-project-architecture) lists the components of a project,
and [section 11](ARCHITECTURE.md#11-project-knowledge) those of a knowledge entry. Keep each observed
component separately, with its own completeness.

- Missing instructions or knowledge in one export do not prove that the project had none.
- For each knowledge entry keep, where available, the provider source identifier, kind, title or file
  name, media type, size and hash evidence, provider reference, blob reference, first and last snapshot,
  parse status, version, and its relationship to the project and its conversations.
- Deduplicate knowledge bytes by hash, but keep each provider relationship record.
- Report missing knowledge in the completeness output.
- `ratatoskr-github` and `ratatoskr-vault` back up a linked GitHub repository, not this service. A Drive
  document is not a local backup unless its bytes are here or another service confirms them.
- Losing access to a shared project is not a deletion of it.

### Conversations and content parts

[Architecture section 12](ARCHITECTURE.md#12-conversation-graph) describes the graph. A list ordered by
position is not enough.

- Keep stable external identifiers, parent relations, edits, regenerated answers, branches, system, tool
  and internal roles, citations, tool calls and results, interrupted answers, file and Artifact
  relationships, and model metadata.
- Do not drop an alternate branch or a hidden or tool record because the provider interface omits it.
- Detect cycles, orphans, missing parents and duplicate identifiers, and report them.
- Keep the order of parts within a message, and keep unknown part and message variants.
- Separate a file reference from bytes that are stored here. Check size, media type, hash and owner.
- Do not execute code or a tool call, and do not render unsafe HTML.
- Do not infer model or tool activity that the provider record does not show.

### Artifacts

An Artifact is a versioned archive object of its own, not message text.

- Keep, where available, its external identifier, type, title, language, owning project, conversation and
  message, version graph, content and hash, timestamps, provider metadata, assets, and raw provenance.
- Keep every observed version, not only the latest.
- Render only verified `text/plain` and `text/markdown` bytes. Every other type stays normalized JSON with
  an explicit `unrenderable` reason. A client that shows active code needs its own sandbox policy.
- Report missing content or assets.

### Files and assets

- Record the provider file name, the media type evidence, the size, the external identifier and the
  relationships of each asset.
- A referenced file without bytes is a completeness gap.
- Keep uploaded files, generated files, project knowledge and Artifact assets distinguishable.
- Clean a file name before you display it.
- Apply the configured size limits, and a malware or active-content policy where one is configured.

### Snapshots and revisions

- Each export stays an independent, identifiable snapshot. A later one never overwrites it.
- A changed project, conversation, message, knowledge entry or Artifact creates a new observation or
  revision.
- A current projection names the first and last snapshot that showed the record.
- A tombstone comes from a provider deletion, a compliance event, a defined reconciliation policy, or a
  user request. Local hard deletion follows its own retention and user policy.
- Lost access, removal from an organization, and deletion by the owner stay distinct states.
- Keep the upstream state as a vocabulary (present, missing from the latest snapshot, explicitly deleted,
  access lost, unknown). Do not reduce it to one `deleted` boolean.
- An incognito chat can be absent from a personal export, and the completeness report must not hide that
  limit.

### Completeness

Every import stores a report. Include, where the evidence exists: the archive, schema and parser
identity; the accounts, organizations and workspaces found; projects and instructions; knowledge that is
referenced, archived, missing or unknown; conversations, messages and graph warnings; files and assets
that are referenced, archived or missing; Artifacts and versions; collaborators and visibility; unknown
variants and categories; and the limits of the acquisition mode.

The [README](../README.md#completeness-reporting) lists the statuses.

## Export, connectors and facts

### Portable export

[Architecture section 19](ARCHITECTURE.md#19-portable-local-export) shows the target layout, and the
[README](../README.md#portable-local-representation) shows what the command writes today.

- The manifest holds the source snapshot identifiers, hashes, completeness, missing references and the
  exporter version. Never leave out a missing asset or reference.
- Keep the graph as JSON even when Markdown gives a linear view, and keep Artifact version metadata.
- Clean paths and prevent collisions. The same selected state gives byte-identical output.
- Do not include secrets or data of another account or organization.
- Mark which bytes are the provider's originals and which Markdown or JSON was generated.
- Exports are private by default and are written atomically. Check the output against the manifest hashes
  where that is practical.
- Do not claim that Claude can import the result.

### Compliance adapter

No adapter exists today. If one is added:

- Use the official authentication with least privilege. The credential never enters an export, a client,
  an event or a log.
- Advance a durable cursor only after its records and files are stored.
- Poll continuously inside the provider retention window, and make the lag observable.
- Keep raw Compliance events immutable or append-only, and deduplicate events and file content.
- Keep activity and audit data apart from content projections.
- Classify revocation, scope, rate-limit and schema failures separately.
- Reconcile with periodic organization exports where they are available.
- Do not collect beyond the authorized organization or workspace, and isolate the credentials and the
  ownership of each one.

### Facts and Knowledge

- Use the contract types from `ratatoskr-contracts`, the transactional outbox, inbox deduplication, and
  correlation and causation identifiers.
- A fact carries provider, account, organization, project, conversation, message and Artifact identities,
  snapshot and revision identity, content hashes, typed content, asset references, completeness, and
  provenance to the export.
- A conversation fact carries message text, because Knowledge indexes it. This is why a deletion must
  also name every published copy for erasure. Do not put a whole raw archive in an event.
- A Knowledge result never replaces archive evidence.

### Schema

- Constrain stable provider identities and the uniqueness of snapshots and revisions.
- An edit to `schema.sql` keeps the raw links, the graph, source and Artifact relationships, and the
  completeness history.
- Cleanup never removes the only evidence behind a normalized record.

## Privacy and telemetry

- Check the account, organization and project on every read, import and export endpoint.
- Encrypt credentials and sensitive storage where the deployment configures it.
- Do not log chat bodies, titles, file names or Artifact content. Redact an error before a user
  sees it.
- Limit access to raw archives and how long they are kept.
- Audit imports, raw access, portable exports, retention actions and hard deletion.
- Give the database, network and BlobStore roles the least privilege that works.

Telemetry should answer these questions without private content: how many archives were received,
deduplicated and stored; which schema and parser were chosen; how long each phase took and how it
ended; how many organizations, projects, conversations, messages, sources, Artifacts and assets were
found, with their graph warnings, unknown variants and gaps; which completeness class resulted; how
reprocessing and exports went; how far the outbox and the inbox lag; and, once an adapter exists,
its cursor lag, rate limits and need for new authentication. Put the correlation, archive,
import-run, project, conversation and Artifact identifiers in logs or traces in a non-sensitive
form, not in metric labels.
