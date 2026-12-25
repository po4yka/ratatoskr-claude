# Archive reparse

The `reparse` operator command reads a stored raw export again with a newer parser. The archive then holds what a new
import of that export with that parser would leave: projects, their documents, Artifacts and conversations. It previews
the exact effect first and converges when it is repeated.

## What it needs

- `--tenant`, `--archive` and an exact registered parser, `--parser NAME@VERSION`; `--dry-run` only previews.
- The stored raw bytes are verified against their reference and inspected again under the current limits.
- The target parser must support the archive's acquisition mode and detected schema, and be newer than the
  parser recorded for the archive. The recorded parser does not have to be registered any more.
- A missing or corrupt raw blob, an incompatible or older parser and an unfinished privacy deletion of the
  tenant all fail the command with a content-free error code. No parser runs on refused input, and rows,
  revisions, blobs and outbox stay as they were.

## Dry run and apply

- Both follow the same path: verify, inspect, resolve the parser, take the account lock, read and store. A dry run
  rolls the transaction back and erases the blobs that it stored, so rows, blobs, revisions, audits and outbox facts are
  unchanged. It takes as long as an apply, and an import of the same account waits meanwhile.
- The command always plans first, so an apply reads the archive twice.
- A streaming parser is read one record at a time, as in an import. No whole archive is in memory.
- The report names the exact target parser, the raw digest, every added, changed, unchanged and proposed
  removed `project`, `project_source`, `artifact` and `conversation`, warnings, completeness and the downstream event
  subjects. A document has the id `<project>/<document>`, and its event subject is its project.
- An apply right after a dry run, with the same raw digest, parser registry and current projection, reports
  the same content. An apply whose projection changed since the plan is refused.

## Apply

- One transaction writes the reprocessing run, the changed records, the completeness report and the parser version of
  the archive, with the functions of the import. A record that the
  database refuses is counted as unreadable, as in an import.
- A record with the content that this archive showed before writes nothing and keeps its parser stamp.
- What only this archive has is corrected also when it is history. What another archive has too follows the current
  content. The new reading replaces the version of this archive, and the current content is then looked for among all
  archives, so a corrected time can make another archive the current one.
- A document keeps its stored bytes when the newer reading has none.
- A blob that a corrected row named is erased after the commit, unless another row names it.
- A conversation whose current content the provider changed later stays as it is, and the new reading is kept as
  history ([which content is current](import-state.md#which-content-is-current)). The report still names it `changed` and
  lists it as an event subject, because it compares what this archive showed before. A fact is sent only when the
  current record changed, for example a message that no other archive has.
- The same raw digest, target parser and projection applied again return the first report. No revision,
  report, asset or outbox fact is duplicated.
- When the newer parser reads identical content, the run is recorded as `unchanged` with the newer parser
  and no update fact is created. The archive-imported fact is sent again only when its completeness or gaps changed.

## Absence is not deletion

A record that the newer parser does not produce is reported as `proposed_removal` with a
`coverage_omission` warning, and the completeness is then at most `structurally_partial`. It stays, and no tombstone is
sent. A message that is no longer read stays in the version of its conversation, which gives the same warning with the
id of the conversation. A version of an Artifact that is no longer read goes before the others, so it is not the latest one. Only
[privacy deletion](privacy-deletion.md) erases locally.

Tests: `crates/claude-archive/tests/reparse.rs`, `crates/claude-archive/tests/reparse_everything.rs`,
`crates/claude-archive/tests/one_rule.rs`,
`crates/claude-archive/tests/artifact_text.rs`, `crates/claude-archive/tests/message_text.rs`, `services/claude-archive/tests/reparse_command.rs`.
