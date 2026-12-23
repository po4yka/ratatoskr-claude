# Import state

The durable progress of one import of a received archive: the states, what a restart does, and why a finished
import stays finished. Operators see the state in `claude_archive.import_runs`.

## States

`received` → `stored` → `inspecting` → `schema_detected` → `extracting` → `staging` → `validating` →
`reconciling` → `publishing` → `completed`. From every non-terminal state a run may also end as `partial`,
`failed` or `quarantined`. Those three and `completed` are terminal and have no way out.

## Guarded transitions

- A transition is one atomic update that applies only from the expected state and only to a documented
  successor. From any other recorded state it fails with a conflict and changes nothing.
- A transition to the state already recorded succeeds without effect, also for a terminal state. A terminal
  run refuses every other target.

## The import worker

- A bounded worker, one run per pass, takes the oldest unfinished import: verify the raw bytes, inspect,
  select the parser, parse, ingest knowledge files, persist, report.
- Durable points are the receipt (`received`) and the final transaction, which writes the records, the
  completeness report, the terminal state, the facts and the operation reports together. The worker records no
  state in between, so after a stop it starts the import again from the preserved bytes, without a new upload.
- Only the real parser and import outcome decides completeness: `complete` ends `completed`, any gap ends
  `partial`. Counts are the observed ones. Missing or malformed evidence stays failed or explicitly
  incomplete.
- Invalid evidence ends `failed` with the warning `claude.archive.invalid`. A storage or database error does
  not: the run keeps its state and the next pass tries again.
- A permanent failure is logged at WARN with the run id and a closed class: `archive_invalid`,
  `parse_failed`, `reparse_conflict`, `encode_failed`, `artifact_conflict`, `blob_invalid` or `import_failed`.

Tests: `crates/claude-archive/tests/import_state.rs`, `crates/claude-archive/tests/import_failure.rs`,
`services/claude-archive/tests/boot.rs`.
