# Synthetic export parser

Turns the documented synthetic export into normalized records and keeps what it cannot interpret. Tests and
local runs use it. The export that the provider sends is read by the parser of the
[Claude consumer export](claude-consumer-export.md).

## Input

- It accepts only the schema identifier `claude-export-2026-08-synthetic`. A missing or other identifier, a
  wrong structural type, or a missing required provider id is a typed failure that names the source location.
  There is no partial success.

## Records

Each supported source record and relationship appears exactly once, in source order.

- **Project:** provider id, name, description.
- **Project instruction:** a record of its own with the project id, the text and the parser stamp.
- **Project knowledge reference:** provider id, project id, filename, declared media type, optional declared
  digest and optional bytes. It claims no local backup before
  [ingest](project-knowledge-files.md).
- **Conversation:** provider id, optional project, title, messages. A creation time in any RFC 3339 form is
  read; another value is left out and counted.
- **Message:** provider id, optional parent, role, model, timestamp and ordered content parts.
- **Artifact:** provider id, type, optional title and language, version evidence and its project,
  conversation or message. Its content is never flattened into message text.

The result and every record carry the same schema identifier and parser name and version.

## Unknown data

- An unrecognized field is kept with its JSON pointer, its name and its original value.
- An unsupported content part stays in its place as an unknown part with the original object.
- Unknown data is never interpreted, executed or discarded, and supported records still normalize.

## Determinism

The same bytes give equal records and unknown evidence in the same order, and serialize identically. No
identifier depends on time, process or iteration.

Tests: `crates/claude-archive/tests/export_projection.rs`.
