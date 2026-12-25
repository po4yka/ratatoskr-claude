# Archive reparse

The `reparse` operator command replays a preserved raw export through a newer parser. It previews the exact
effect first and converges when it is repeated.

## What it needs

- `--tenant`, `--archive` and an exact registered parser, `--parser NAME@VERSION`; `--dry-run` only previews.
- The stored raw bytes are verified against their reference and inspected again under the current limits.
- The target parser must support the archive's acquisition mode and detected schema, and be newer than the
  parser recorded for the archive.
- A missing or corrupt raw blob, an incompatible or older parser and an unfinished privacy deletion of the
  tenant all fail the command with a content-free error code. No parser runs on refused input, and rows,
  revisions, blobs and outbox stay as they were.

## Dry run and apply

- Both follow the same path: verify, inspect, resolve the parser, parse, compare. A dry run stops before it
  writes, and leaves rows, blobs, revisions, audits and outbox facts unchanged.
- The report names the exact target parser, the raw digest, every added, changed, unchanged and proposed
  removed conversation, warnings, completeness and the downstream event subjects.
- An apply right after a dry run, with the same raw digest, parser registry and current projection, reports
  the same content. An apply whose projection changed since the plan is refused.

## Apply

- One transaction writes the reprocessing run and parser-stamped revisions, only where the evidence changed.
- A conversation whose current content the provider changed later stays as it is, and the new reading is kept as
  history ([which content is current](import-state.md#which-content-is-current)). The report still names it `changed` and
  lists it as an event subject, because it compares what this archive showed before. No fact is sent.
- The same raw digest, target parser and projection applied again return the first report. No revision,
  report, asset or outbox fact is duplicated.
- When the newer parser reads identical content, the run is recorded as `unchanged` with the newer parser
  and no update fact is created.

## Absence is not deletion

A record that the newer parser does not produce is reported as `proposed_removal` with a
`coverage_omission` warning. It stays, and no tombstone is sent. Only
[privacy deletion](privacy-deletion.md) erases locally.

Tests: `crates/claude-archive/tests/reparse.rs`, `services/claude-archive/tests/reparse_command.rs`.
