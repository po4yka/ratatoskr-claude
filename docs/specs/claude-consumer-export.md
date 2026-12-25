# Claude consumer export

How the official export of a claude.ai account is read: parser `claude-consumer-export` version `2026-12-25`,
schema identifier `claude-consumer-export`, acquisition mode `consumer_export`.

The shape comes from public descriptions, which
[the workspace collects](https://github.com/po4yka/ratatoskr-workspace/blob/main/docs/plans/ai-archive-export-shapes.md).
The fixtures are written by hand from them. No real export was read, so the first import of the owner is the
proof. [Owner fixture discovery](owner-fixture-discovery.md) says how a difference becomes a fixture.

## Files

- Every entry of the ZIP is looked at. A file is known by its base name and a record by its own fields, so a
  folder above the files, or another split of them, changes nothing.
- An archive whose first `.json` entry is one object with a `schema` text goes to the parser of the
  [synthetic export](consumer-export-projection-parser.md) instead.

| Entry | What happens |
|---|---|
| A record with `chat_messages` | A conversation |
| A record with `prompt_template` or `docs` | A project with its instructions and documents |
| A record of a user | Recognized and not projected: it holds the name, address and phone of a person |
| `manifest.json` | The list of the parts, see below |
| Any other JSON record | Counted in `unknown_variants` |
| Any other file | Counted in `unknown_files` |

An archive in which nothing is recognized fails for good, as `reparse_conflict`. What is only counted stays
in the raw archive.

## Memory

- A document is split at the elements of its root array without parsing it whole. One record is parsed, stored
  and dropped before the next one is read.
- A record larger than `RATATOSKR__LIMITS__MAX_RECORD_BYTES` (default 104857600) is skipped without holding it
  and counted in `unreadable_records`. The texts that Artifact updates of one conversation add up to have the
  same limit.
- Measured with a generated archive on 2026-12-24, release build: an export of 452 MiB whose largest conversation
  has 65 MiB raised the peak resident memory of the process by 202 MiB. The largest conversation decides the
  peak, about three times its size, and not the export. `import_memory.rs` fails when a smaller archive takes
  more than its bound.

## Records

A record that is no valid JSON, has no `uuid`, or that PostgreSQL refuses is counted in `unreadable_records`,
and the next one is read. The same holds for a damaged entry: it ends there, and the next entry is read. A
failure of the disk or of the database is no property of the record, and the whole import is tried again.

**Conversation.** `uuid`, `name`, `created_at`, `updated_at` and `project_uuid`. The project can arrive later,
in another file or part. The conversation is linked when it does, and a fact that is already published is not
sent again for that.

**Message.** `uuid`, `created_at`, `parent_message_uuid` and `sender`: `human` is stored as `user`, and another
sender than `human` and `assistant` as `unknown`.

- The parent `00000000-0000-4000-8000-000000000000` marks a first message. Any other parent that is not in the
  conversation is counted in `unlinked_messages`, and the message stays without a parent.
- `content` is read before `text`. `text` is a flat copy in which a block can be replaced by a notice, so it is
  used only when `content` is empty.
- A message without `uuid`, or with one that came before in the conversation, is kept as an unknown field of
  the conversation.

| Block | Stored part |
|---|---|
| `text`, `voice_note` | `text` for a person, `markdown` for the assistant; each citation follows as `citation` |
| `tool_use`, `tool_result`, `thinking` | `tool_call`, `tool_result`, `thinking` |
| `image`, `document`, `injected_prompt_block` | `image`, `document`, `injected_prompt` |
| An entry of `attachments` | `attachment`, with its `extracted_content` |
| An entry of `files` or `files_v2` | `file`; each upload once, counted in `missing_uploads` |
| Anything else | `unknown` |

A part that is not prose keeps the whole block as the provider wrote it.

**Project.** `uuid`, `name`, `description`, `updated_at`, `prompt_template` as the instructions, and each entry of `docs` as a
knowledge file of type `text/plain`.

**Times.** Every RFC 3339 form is read, with any fraction and offset. Another value is left out and counted in
`unreadable_times`.

**Text.** `\u0000` and a lone surrogate have no place in a PostgreSQL text. Each becomes U+FFFD and is counted in
`replaced_characters`.

These fields are known and stay in the raw archive only: `summary`, `account`, `settings`, `is_starred`,
`current_leaf_message_uuid`, `conversation_id`, `model` and `workspace_id` of a conversation; `updated_at`,
`index`, `truncated` and `sync_sources` of a message; the times of a block; `is_private`,
`is_starter_project`, `creator` and `created_at` of a project. A field in no list is kept with its value and
counted in `unknown_variants`.

## Artifacts

- An Artifact belongs to its conversation. The same id in two conversations names two Artifacts.
- A call of the tool `artifacts` makes one version: `create` and `rewrite` bring the whole text, `update`
  replaces `old_str` by `new_str`. An `<antArtifact>` element in an answer brings the whole text too, and the
  answer stays as it was.
- An update applies to the newest version on its own branch: the nearest message upwards that made one. In a
  conversation without any parent the messages are one line.
- A version whose text cannot be rebuilt is kept without bytes and counted in `unresolved_artifact_versions`.
  That is the case when `old_str` is missing or stands more than once, or when the version before it has no
  text.
- The id of a version is the message id and the position of the block, so a later export finds the same version
  again. Versions are numbered in the order of the export, and new ones follow the stored ones. From an archive
  that is [older than the stored content](import-state.md#which-content-is-current) they go before them.

## Parts

- Every uploaded ZIP is an import of its own, with its own operation. No part waits for another, and rows merge
  by `uuid`. Files with one name in two parts are different files.
- The receipt knows no file name, and `manifest.json` is not described beyond being a list of files. So the
  report names every ZIP that the manifest lists, unless the manifest gives a SHA-256 of an archive that this
  account sent. The count is `unconfirmed_parts` and the names are `unconfirmed_part_names`. Only the file name
  of a link is kept, because a link opens the data.
- A manifest that was downloaded beside the ZIP files cannot be uploaded: the receipt takes ZIP archives. Without
  a manifest a missing part does not show. `complete` speaks about the archive that was sent, never about the
  account.
- The report of an import does not change when a later part arrives.

Tests: `crates/claude-archive/tests/claude_export_import.rs`, `crates/claude-archive/tests/import_memory.rs`,
the unit tests in `crates/claude-archive/src/claude_export/`.
