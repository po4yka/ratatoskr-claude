# Project Knowledge files

How the files attached to a Claude project are kept: a file counts as backed up only after its bytes were
verified, and anomalous bytes stay as inert evidence.

## References

Every file reference keeps its provider id, project id, provider filename, declared media type, optional
declared SHA-256, parser stamp and whether bytes were supplied, in source order. A reference without bytes is
never a local backup.

## Ingest

The import ingests every knowledge file before it builds the completeness report.

| Outcome | When | Source row |
|---|---|---|
| Verified | SHA-256 and length match the declared digest and the stored bytes, or the bytes are text of the export itself | `blob_ref`, `content_hash`, `byte_size`, `locally_backed_up` true |
| Quarantined | Digest mismatch, no declared digest for a separate file, or an invalid media type | The evidence blob, `locally_backed_up` false |
| Reference only | No bytes supplied | No blob |

- Text that stands inside the export, such as a document of a Claude project, was not transferred on its own. The
  verified digest of the raw archive covers it, so no digest is expected beside it.
- A quarantined file adds a stable warning without file content, is never exposed as a verified backup and is
  never dropped. It makes the import `assets_partial` and the operation `partially_succeeded`.
- An archive whose knowledge files are all verified, with no other gap, ends `completed` and `complete`, and
  its operation `succeeded` without a warning.
- A blob store failure during ingest never fails the import for good. The next pass ingests again.

## The shared source row

- One row per file serves all exports, and each export is recorded as an observer of it.
- Its evidence only improves: verified over quarantined over reference only. A later export that carries the
  bytes upgrades the row; a later export that only references the file changes no bytes.
- A project is `locally_backed_up` exactly when it has at least one source and all of them are verified.
- Every knowledge blob is registered under its digest lock before the first row that references it. If an
  erasure removed it since ingest, the import stores it again from the bytes it holds, so no committed row
  references a missing blob.
- Each export keeps a version of the file it presented: its name, its type and its blob. When a later upload brings
  different bytes for the same file id, the row points to the new blob, and the earlier one stays until no export
  presents it.

What a deletion does with these rows is in [privacy deletion](privacy-deletion.md).

Tests: `crates/claude-archive/tests/project_knowledge.rs`,
`crates/claude-archive/tests/knowledge_file_import.rs`.
