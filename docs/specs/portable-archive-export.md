# Portable archive export

The `portable-export` operator command writes a local ZIP of one tenant's normalized Claude archive that anyone
can verify without this service.

## Selection

- It needs `--tenant` and `--output`, and reads only that tenant's evidence. `--project` selects one exact
  project; `--observed-from` and `--observed-to` are inclusive.
- Filters apply before anything is rendered or copied. What they exclude, and what is absent, is never treated
  as deleted.
- The time filter does not cover Artifacts. `--project` leaves out every conversation, because the command does
  not read a conversation's project yet.
- The command does not write its filters into the manifest yet. Planned: the exporter already can.

## Contents

- Canonical JSON and readable Markdown for projects, conversations and Artifacts, JSON for Project Knowledge
  sources, and the bytes of every selected verified asset.
- Last, `manifest.json`: every other member in path order with SHA-256, byte length, media type,
  availability, completeness and provenance (source snapshot ids, raw export digest, parser identity).
- The conversation export holds the message graph and roles. It does not carry message text or the
  conversation's project yet, and knowledge sources carry their availability but not their bytes.
- The same selected state gives byte-identical ZIP files.

## Safety

- Member paths come from sanitized stable ids, never from provider filenames. Traversal, absolute paths,
  control characters and colliding names stay inside their directory, and collisions resolve
  deterministically.
- Active content stays inert. Nothing from the provider is executed.
- An asset is read only through its verified blob reference. If a verified asset cannot be read, or output
  fails, the command fails and no completed archive exists at the destination.

Tests: `crates/claude-archive/tests/portable_export.rs`,
`services/claude-archive/tests/portable_export_command.rs`.
