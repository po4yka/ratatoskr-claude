# Archive completeness reporting

One conservative, reproducible coverage summary per Claude archive, and one for a set of archives. An
operator sees it in the database, Platform in the operation report and Knowledge in the import fact.
A total never hides missing or anomalous Project Knowledge evidence.

## Report for one archive

- The same parsed archive always gives the same report.
- It counts projects, project instructions, knowledge references, verified, missing and quarantined
  knowledge files, conversations, messages, unknown variants, locally backed-up entities and
  reference-only entities. Its warnings are ordered as their source is and carry a code only. A Claude consumer
  export gives each code once, whatever the number of cases.
- It also counts what was lost on the way, each with a warning and a gap of its own: `unreadable_records`,
  `unreadable_times`, `unknown_files`, `missing_uploads`, `unresolved_artifact_versions`, `unlinked_messages`,
  `replaced_characters` and `unconfirmed_parts`. [Claude consumer export](claude-consumer-export.md) says when.
- The backup counts come from verified local evidence. Authorization, connectivity and upstream
  reachability never change them.

| Status | When |
|---|---|
| `assets_partial` | A knowledge file has no bytes or is quarantined, or an upload is named without its bytes |
| `structurally_partial` | No asset gap, but unknown provider data was retained or another count above is not zero |
| `complete` | Every referenced file is verified and there is no gap or warning |

| Warning | Cause |
|---|---|
| `knowledge_file_missing_bytes` | The export references a file without its bytes |
| `knowledge_file_missing_declared_digest` | Bytes came without a declared digest |
| `knowledge_file_digest_mismatch` | Bytes do not match the declared digest |
| `knowledge_file_invalid_media_type` | The declared media type is malformed |
| `records_unreadable`, `times_unreadable`, `files_unknown`, `uploads_missing` | The count of that name |
| `artifact_versions_unresolved`, `messages_unlinked`, `characters_replaced`, `parts_unconfirmed` | The count of that name |

## Cumulative report

- It sums every count, keeps every warning in input order and takes the most conservative status among
  its inputs. No inputs give `unknown`.
- A category that is absent from one archive never implies a missing file, a deletion or full coverage.

Tests: `crates/claude-archive/tests/completeness.rs`.
