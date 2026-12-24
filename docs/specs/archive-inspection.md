# Archive inspection

The hostile-input boundary for a received Claude ZIP. It looks at the structure first, extracts only what
it accepted, and never executes, renders or recursively extracts archive content.

## Structure checks

The whole inventory is checked before any entry is extracted. A refusal is typed and creates no entry blob.

- **Paths:** an absolute path, traversal, an ambiguous path (not UTF-8, a backslash, a drive letter, a
  control character) and two paths that normalize to the same portable path are refused.
- **Entries:** links, special files and encrypted entries are refused.
- **Limits:** each has its own outcome.

| Limit | Key | Default |
|---|---|---|
| Entry count | `RATATOSKR__LIMITS__MAX_ARCHIVE_ENTRIES` | 50000 |
| Bytes of one entry | `RATATOSKR__LIMITS__MAX_ENTRY_BYTES` | 1 GiB |
| Total uncompressed bytes | `RATATOSKR__LIMITS__MAX_TOTAL_EXTRACTED_BYTES` | 10 GiB, at least the entry limit |
| Compression ratio | `RATATOSKR__LIMITS__MAX_COMPRESSION_RATIO` | 100 |

The parser has one more limit, for a single record: `RATATOSKR__LIMITS__MAX_RECORD_BYTES`, see
[Claude consumer export](claude-consumer-export.md).

## Extraction

- Extraction streams an accepted inventory into the service's own blob store. The per-entry and
  cumulative limits apply to the bytes actually delivered, not only to the declared sizes.
- An entry that passes a limit returns the typed limit outcome and leaves no complete `BlobRef`.
- Each stored entry has one record: its `BlobRef`, the SHA-256 of the raw archive, the validated entry path
  and a disposition. Reading the `BlobRef` back returns exactly the entry's bytes.
- The import worker extracts no entry of a Claude consumer export: it reads the entries from the raw archive as a
  stream. From a synthetic export it reads the first `.json` entry and keeps it in `extracted_artifacts`.

## Media classes

A conservative byte sniff decides the disposition. JSON is a structured candidate. HTML, executables and
scripts, nested archives and everything unrecognized are quarantined: the bytes stay, with the same
`BlobRef` and provenance, for later authorized handling. They are never parsed, rendered or executed.

Tests: `crates/claude-archive/tests/archive_inspection.rs`.
