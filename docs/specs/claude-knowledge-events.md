# Claude knowledge events

The facts this service publishes about its archives, so that Knowledge can analyse them and remove them from
search. Provider evidence and archive retention stay with this service. The wire shapes come from
`ratatoskr-contracts`.

## Subjects

Rows wait in `claude_archive.outbox_events`. The list of types is closed; another type is a fatal error that
stops the publisher and the process.

| Type | Subject |
|---|---|
| `ai_archive.archive.imported.v1` | `evt.` plus the type |
| `ai_archive.conversation.added.v1`, `ai_archive.conversation.updated.v1` | `evt.` plus the type, for example `evt.ai_archive.conversation.added.v1` |
| `ai_archive.project.added.v1`, `ai_archive.project.updated.v1` | `evt.` plus the type |
| `ai_archive.artifact.added.v1`, `ai_archive.artifact.updated.v1` | `evt.` plus the type |
| `ai_archive.subject.tombstoned.v1` | `evt.` plus the type |
| `platform.operation.reported.v1` | `evt.ai-archive.claude.operation.reported.v1`, see [operation report](platform-operation-report.md) |
| `platform.stream_erasure.requested.v1` | `cmd.platform.stream_erasure.requested.v1` |

## Facts of an import

- An import, or a reparse that changed rows, adds its facts in the transaction that persists the rows: the
  archive-imported fact, then one per project, conversation and Artifact. The first observation is `added`, a
  changed record is `updated`, and an unchanged revision adds nothing.
  A [restatement](#restatement) adds an unchanged subject again.
- The owner is the Platform user of the archive account. An account without a mapping emits no fact.
- Every subject fact carries the export digest and the parser name and version, and references instead of raw
  archive bytes.
- A project fact carries the description and the instructions of the project. A control character becomes a space as in
  prose. The contract has one text of at most 65536 bytes for each, so a longer one is cut after the last white space that
  fits, or at a character when it has none. The fact does not say that a text was cut. The archive keeps the whole text.
  An empty text is left out.
- A conversation fact carries the whole prose of its messages. A control character that the contract refuses, so each one
  except a tab or a line break, becomes a space. The archive keeps the text as it came.
- One `text` or `markdown` part holds at most 65536 bytes. Longer prose goes out as consecutive parts of the same kind,
  which together are the whole text. The cut is after the last white space that fits, because Knowledge puts a line break
  between two parts, and in a text without white space it is at a character. An empty text goes out as an unknown part
  `unrepresentable_part`.
- A tool call goes out with its name and a tool result with
  its outcome, both with the provider id when there is one. Any other block goes out as an unknown part
  `withheld_part` with its `source_kind` and `byte_size`. The archive keeps the content, which can be larger than
  a fact may be. An `unknown` part travels verbatim.
- The text of an attachment goes out as a `text` part in the place of the attachment, so after the own text of its message.
  The first line is `Attachment: ` and the file name, or `Attachment without a name`. It tells a document from the
  words of the owner. A control character of the text becomes a space as in prose, and in the name each one does.
  An attachment without text goes out as a `withheld_part`. The text of thinking, tool calls and tool results
  never goes out.
- The part of an attachment holds at most 65536 bytes with its first line. A longer attachment is cut at a character, and a
  `withheld_part` with the size of the rest follows. It is cut and not left out, because the start says what the document
  is. It is not split into more parts, because one document would then outweigh its conversation.
- When the fact is over the event limit, the text of the largest attachment goes first, then of the next one, until the
  fact fits. Of two equal ones the later goes. A `withheld_part` with the size of the whole block takes its place. A fact
  with attachments keeps 4096 bytes free for its envelope. The same conversation therefore gives the same fact in an
  import, in a reparse and after a deletion.
- An operation whose facts miss some text of an attachment warns `ai_archive.attachments.too_large`. The completeness
  and the gaps do not change, because the archive holds the text and the conversation is announced.
- Facts are built one subject at a time, and a conversation whose own text alone is over the event limit is not
  loaded. The text of its attachments does not count there, and no more of it is read than one fact can hold. The
  archive-imported fact is written last and carries the earliest time, so it is published first.
- An Artifact has one identity per account and scope, for message, conversation, project and unscoped
  Artifacts alike. A later export observes the existing row.
- A subject that cannot be projected, for example an Artifact without verified bytes, gets no fact. The import
  fact counts it in a gap of kind `unprojected_project`, `unprojected_conversation` or
  `unprojected_artifact`. The archive is then never announced as complete, and a reparse announces the import
  fact again.
- An import fact announced again after a reparse carries the completeness report of that reparse. A reparse that changed
  no record announces it only when the completeness or the gaps differ from the last one.
- A project, conversation or Artifact fact whose envelope is larger than `RATATOSKR__RECEIPT__MAX_EVENT_BYTES` (default
  8000000, range 65536 to 8388608) is not enqueued. The operation report then warns
  `ai_archive.facts.too_large`.

## Restatement

Knowledge deletes what it holds when a user deletes an item from the library. When the user brings the item back, Edge
first calls `POST /internal/library/returns` of Knowledge and then the route below, because an import of unchanged content
announces nothing.

- `POST /internal/library/restatements` on the receipt listener takes
  `{"owner": "<uuid>", "family": "ai_archive_conversation", "source_id": "<uuid>"}`, or the family `ai_archive_project`.
  The id is the `ai_conversation_id` or the `ai_project_id` of the facts. An unknown member is refused.
- It answers only a loopback peer. Any other peer, and a peer that is not known, gets the answer of an unknown route:
  `404` with an empty body. Edge does not proxy the route.

| Answer | When |
|---|---|
| `200` `{"state": "stated"}` | One `ai_archive.conversation.updated.v1` or `ai_archive.project.updated.v1` with the present content is in the outbox, with a new event id and the present time |
| `200` `{"state": "unavailable"}` | The archive that is the evidence of the content was never announced, or was announced to another user before the mapping changed, or the subject cannot be projected, or its fact is over the event limit |
| `400` `claude.library.invalid_request` | The body, or the family |
| `404` `claude.library.source_not_found` | The source is unknown, of another user or deleted, or the user has no account in the mapping. The answers are equal |
| `503` `claude.archive.unavailable` | The database failed, or an import or a deletion of the account kept the caller waiting for more than 5 s. Nothing was queued |

- Each call adds a fact, also the second one for the same content. The fact is built from the stored rows with the rules
  above and names the earliest archive that shows the present content.
- The outbox stores one payload of a type once. The key of a restated row therefore also covers its event id, and the
  earlier rows stay, so a deletion finds every stream copy and asks Edge to erase it.
- Only the named source goes out. The conversations of a project, the project of a conversation and the archive are not
  announced with it.
- No other content changes, so the next import still compares with the same content.

## Publication

- One pump publishes every row unchanged, with the event id as `Nats-Msg-Id`, and marks it published only after
  the broker acknowledged it.
- The first publication of a row is one short transaction: lock the row with `for update skip locked`, publish,
  mark, commit. A row that is deleted or locked is skipped and never published.
- The mark must affect exactly one row. Otherwise the pass fails and `claude_archive_outbox_mark_lost_total`
  rises.
- Every acknowledged stream sequence is kept in `published_stream_seqs`, ascending and without duplicates. A
  duplicate acknowledgement carries the first sequence and adds nothing.
- When the commit after an acknowledgement fails, the sequence is carried in memory and merged into the next
  successful mark. If the row was deleted meanwhile, the pump enqueues one erasure command for the carried
  sequences itself, in the owner's name.
- A refused publish leaves its row unpublished, counts the attempt, records a safe error class and delays the
  next attempt. The rows behind it go out in the same pass.
- A body larger than the server's `max_payload` minus 1 KiB is marked `undeliverable_at` with `last_error`
  `payload_too_large`, counted in `claude_archive_outbox_undeliverable_total{class}` and skipped. Readiness does
  not change. A transient refusal never marks a row undeliverable.

## Broker connection and health

- The pump opens its connection on first need, with inbox prefix `_INBOX_claude`, and reuses it. The deployed
  ACL allows only `_INBOX_claude.>`. A pass with nothing pending makes no network call.
- It opens a new connection only when the client reports it closed or a pass failed at the broker. It then reads
  the nkey seed file again, so a rotated seed works without a restart.
- The publisher is healthy until a pass that needs the broker fails, stays unhealthy through passes that make
  no network call, and recovers only when a later pass publishes.

## Tombstones

- `ai_archive.subject.tombstoned.v1` goes out only for an explicit provider tombstone or an authorized
  [privacy deletion](privacy-deletion.md) that removes the last retained evidence of a subject. Its provenance
  holds nothing sensitive, and a privacy deletion uses reason `user_requested`. Absence from a later export
  never publishes one.
- Knowledge must acknowledge it. Until then the stored bytes are published again with the same message id, first
  after `RATATOSKR__TOMBSTONE__RESEND_AFTER_SECONDS` and then after a doubling delay, up to
  `RATATOSKR__TOMBSTONE__RESEND_CAP_SECONDS`. This works for any resend count: past the cap, the next one is due
  exactly one cap later.
- `knowledge.deletion.acknowledged.v1` that names the event id and its owner ends the resend and records time
  and outcome, `applied` or `refused`. A refusal is logged at ERROR and counted in
  `claude_archive_tombstone_refused_total`.
- An acknowledgement for an unknown id or another owner changes no row and is acknowledged to the broker.
- A tenant deletion keeps an unacknowledged tombstone and removes an acknowledged one.
- A silent Knowledge never makes the service unready; two gauges show the backlog, see
  [service runtime](service-runtime.md).

## Erasing stream copies

- Facts carry private text and stay on the stream after their outbox row is gone. Every path that deletes a
  published import, conversation, project or Artifact row therefore enqueues
  `platform.stream_erasure.requested.v1` in the same transaction: row removal, tenant removal, the survivor
  path and the replacement of an identical row. Edge does the erasing, and only of the named messages.
- The sequences are read by the statement that deletes the rows. A deletion that meets a row held by the pump
  waits for its commit and then names the new sequence.
- There is one command per owner and at most 500 ascending sequences per command. It names the deletion as
  `privacy_request:<request id>`; a command for a carried copy names
  `privacy_request:<event id of its row>` instead.
- Tombstones and operation reports are never listed. A row that was never published adds nothing.

## Analysis link

A Knowledge analysis-completed fact is linked only when archive, owner, typed subject and content digest match a
revision this service published. The link never replaces evidence and never makes another digest look analysed.
Planned: the store for these links exists, but the process does not consume the fact yet.

Tests: `crates/claude-archive/tests/events.rs`, `crates/claude-archive/tests/contract_projection.rs`,
`crates/claude-archive/tests/projection_subjects.rs`, `crates/claude-archive/tests/attachment_facts.rs`,
`crates/claude-archive/tests/message_text_facts.rs`,
`crates/claude-archive/tests/project_text_facts.rs`,
`crates/claude-archive/tests/artifact_identity.rs`,
`crates/claude-archive/tests/operation_outbox.rs`, `crates/claude-archive/tests/pump_health.rs`,
`crates/claude-archive/tests/inbox_prefix.rs`, `crates/claude-archive/tests/stream_sequence.rs`,
`crates/claude-archive/tests/stream_erasure_in_flight.rs`,
`crates/claude-archive/tests/stream_erasure_request.rs`, `crates/claude-archive/tests/tombstone_ack.rs`,
`services/claude-archive/tests/tombstone_ack_broker.rs`,
`services/claude-archive/tests/library_restatements.rs`.
