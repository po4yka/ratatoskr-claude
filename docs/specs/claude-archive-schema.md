# Claude archive schema

The PostgreSQL schema `claude_archive`, which only this service owns. It exists in one version, created from
the root `schema.sql`.

## One definition

- `schema.sql` creates the whole schema on an empty database. It depends on no earlier state. A change edits
  the file in place; there is no migration tooling. Applying it again to the same database changes nothing.
- Every object and every foreign key stays inside `claude_archive`.
- It holds accounts, organizations, exports, import runs, Platform operation bindings, operation cancels, projects, project
  sources, conversations, messages, message relations, content parts, Artifacts and versions, assets,
  external references, backup-status audits, revisions, tombstones, completeness reports, export
  observations, entity versions, extracted artifacts, portable exports, privacy deletion requests, items and
  audits, reparse runs, parser migration reports, announced subjects, Knowledge analysis links, outbox events,
  the inbox and the times when the database was created and when its blobs were last swept.
- `inbox` is the table of `ratatoskr-service-runtime`, copied without a change. The `outbox_events` table is this
  service's own.
- Projects, conversations and Artifacts carry an explicit local backup status.

## Constraints

- One archive digest exists once per account or organization. An external id is unique inside its parent
  scope, for example a conversation id inside one account. A second insert fails.
- Portable exports, privacy deletions, reparse runs and parser migration reports each have a tenant, an
  idempotency key, a closed set of states and a correlation id.

## What a deletion audit may hold

Internal request or subject ids, the scope class, the parser identity, category counts, timestamps,
correlation ids, the terminal outcome, non-sensitive error codes and the blob reference of the content-free
evidence document. It never holds a message body, a title, a filename, a raw payload, an external account or
organization reference, a source archive digest or a reference to source content.

## Schema lock

Applying the schema holds one advisory-lock key that no other Ratatoskr service uses in the shared database.
It never waits while another service holds its own keys.

Tests: `crates/claude-archive/tests/schema.rs`, `crates/claude-archive/tests/messaging_tables.rs`.
