# Import state

The durable progress of one import of a received archive: the states, what a restart does, and why a finished
import stays finished. Operators see the state in `claude_archive.import_runs`.

## States

`received` → `stored` → `inspecting` → `schema_detected` → `extracting` → `staging` → `validating` →
`reconciling` → `publishing` → `completed`. From every non-terminal state a run may also end as `partial`,
`failed`, `quarantined` or [`cancelled`](import-cancel.md). Those four and `completed` are terminal and have no way out.
Nothing ends a run as `quarantined` today.

## Guarded transitions

- A transition is one atomic update that applies only from the expected state and only to a documented
  successor. From any other recorded state it fails with a conflict and changes nothing.
- A transition to the state already recorded succeeds without effect, also for a terminal state. A terminal
  run refuses every other target.

## The import worker

- A bounded worker, one run per pass: verify the raw bytes, inspect, select the parser, parse, ingest knowledge
  files, persist, report.
- It takes the run that waits longest. `attempt_count` and `next_attempt_at` are written before an attempt
  starts, so a run that fails, or ends the process, goes behind the others. It may start again at once after the
  first attempt, then 5 seconds after the start of the last one and twice as long each time, up to 5 minutes.
  One bad archive therefore blocks no other.
- A [Claude consumer export](claude-consumer-export.md) is persisted record by record inside the final
  transaction, and a record that cannot be stored does not end it.
- Durable points are the receipt (`received`) and the final transaction, which writes the records, the
  completeness report, the terminal state, the facts and the operation reports together. The worker records no
  state in between, so after a stop it starts the import again from the preserved bytes, without a new upload.
- Only the real parser and import outcome decides completeness: `complete` ends `completed`, any gap ends
  `partial`. Counts are the observed ones. Missing or malformed evidence stays failed or explicitly
  incomplete.
- Invalid evidence ends `failed` with the warning `claude.archive.invalid`. A storage or database error does
  not: the run keeps its state and a later pass tries again.
- An export that was received for an organization ends `failed`, because no parser reads one yet.
- A permanent failure is logged at WARN with the run id and a closed class: `archive_invalid`,
  `parse_failed`, `reparse_conflict`, `encode_failed`, `artifact_conflict`, `blob_invalid` or `import_failed`.

## An archive that is sent again

| State of the import that the archive has | A new operation |
|---|---|
| Waiting or running | Waits for that import |
| `completed` or `partial` | Gets the result of that import. Nothing is imported again |
| `failed`, `quarantined` or `cancelled` | Gets a new run |

- The new run is a complete import: it uses the parser that the registry selects then, and its first attempt starts at
  once. The ended run and the reports of its operations stay as they are.
- Operations that wait for the same archive share one new run. An operation that is delivered twice counts once, and one
  that already has its result causes nothing.
- Which content is current afterwards does not depend on the order of the archives: see the next section.
- While an unfinished [privacy deletion](privacy-deletion.md) removes the archive, there is no new run and the operation
  is reported `failed`.
- A receipt without a Platform operation starts no new run.

## Which content is current

Several archives can hold one project or conversation. The content that the provider changed last is the current one,
by the `updated_at` of the record. The rule is the same for an import, a [reparse](archive-reparse.md) and the content
that a [privacy deletion](privacy-deletion.md) leaves.

- A record whose `updated_at` is earlier than that of the current content is history. The archive is recorded as having
  shown it, with a snapshot of its version. The title, the project, the instructions, the stored messages with their
  parents and parts, and the name of a stored project document stay as they are.
- The archives count in the order in which they were received, also when an earlier one is read again later. With equal
  times, or when one side has no readable time, the later one wins. The synthetic schema has no `updated_at`, so this
  always holds for it.
- Current content decides each message it holds: role, model, time, parent and parts become exactly its own, and a part
  that it does not have is removed. An equal part keeps its row, and a changed one gets a new id. Messages that it does
  not hold stay. The place of a message in the list stays as its first import gave it.
- What only the older archive has still arrives: a project, a conversation, a message, a project document, and the bytes
  of a document that was only a reference. Such a message keeps its own parent.
- An Artifact and a project document have no time of a change. A document follows its project: current content brings
  its name, its type and its bytes, unless they are worse evidence. An Artifact follows its conversation: current
  content brings its title, type and language. Versions that only the older archive has go before the stored ones, so
  the latest version stays the latest.
- Equal content from another archive changes nothing: no part row, no revision and no fact. A revision is written when
  the current content changes, or for history that no archive had shown.
- A version of an Artifact follows the current content too. Another text under the id of a stored version replaces the
  text, the type and the raw record; content without the bytes of a version keeps the stored text. History replaces
  only a version that no other archive has, and an equal text keeps its row.
- A blob that a replaced document or version named is erased after the commit. It stays while another row, or the
  snapshot of a version that an archive presented, names it. When the erasure fails, the import stands, the service logs
  `blob_kept`, and [the daily pass](blob-store.md#blobs-that-no-row-names) erases the blob later.
- Knowledge gets a fact only when the current record changed. A record that became history alone causes none. When the
  older archive adds a message, the conversation is announced again with its current title and that message.
- The operation ends with the result of its import in every case.
- An archive shows one version of a record. When it holds a record twice, the version is that of the later
  `updated_at`, with the messages, Artifact versions and documents that only the other copy has, and the other copy
  leaves no snapshot. When another parser reads the archive, its reading replaces the earlier one in the same way.
- After such a second copy or reading, and for an archive that is imported after one that was received later, the record
  is written again from the versions of all archives. A part that these archives show differently can get a new id then.
- The archive keeps no list of what was deleted. An archive that is sent after a privacy deletion and holds a deleted
  record brings it back.

Tests: `crates/claude-archive/tests/newer_content.rs`, `crates/claude-archive/tests/one_rule.rs`, `crates/claude-archive/tests/message_text.rs`, `crates/claude-archive/tests/import_state.rs`, `crates/claude-archive/tests/import_again.rs`, `crates/claude-archive/tests/import_failure.rs`,
`crates/claude-archive/tests/claude_export_import.rs`, `services/claude-archive/tests/boot.rs`.
