# Read routes

What a user can read from their archive. The receipt listener serves the routes under `/v1/claude` for Platform's
Edge, which proxies the path unchanged. The route in Edge belongs to `ratatoskr-platform`. The listener also has the internal
route of a [restatement](claude-knowledge-events.md#restatement), for a caller on this host.

| Route | Answer | Example |
|---|---|---|
| `GET /v1/claude/conversations` | Conversations, newest first. `project_id` narrows the list | [conversations](../examples/read-routes/conversations.json) |
| `GET /v1/claude/conversations/{source_id}` | One conversation | [conversation](../examples/read-routes/conversation.json) |
| `GET /v1/claude/conversations/{source_id}/messages` | Its messages, in the order of the export | [messages](../examples/read-routes/messages.json) |
| `GET /v1/claude/conversations/{source_id}/messages/{message_id}/parts/{index}` | One part of a message, with its text in pages | [message-part](../examples/read-routes/message-part.json) |
| `GET /v1/claude/projects` | Projects, the newest in the archive first | [projects](../examples/read-routes/projects.json) |
| `GET /v1/claude/projects/{source_id}` | One project, with its instructions in pages | [project](../examples/read-routes/project.json) |
| `GET /v1/claude/artifacts` | Artifacts, the newest in the archive first. `conversation_id` narrows the list | [artifacts](../examples/read-routes/artifacts.json) |
| `GET /v1/claude/artifacts/{artifact_id}` | One Artifact | [artifact](../examples/read-routes/artifact.json) |
| `GET /v1/claude/artifacts/{artifact_id}/versions` | Its versions, newest first, without text | [artifact-versions](../examples/read-routes/artifact-versions.json) |
| `GET /v1/claude/artifacts/{artifact_id}/versions/{version_id}` | One version, with its text in pages | [artifact-version](../examples/read-routes/artifact-version.json) |
| `GET /v1/claude/imports` | Imports, the archive that arrived last first | [imports](../examples/read-routes/imports.json) |
| `GET /v1/claude/imports/{import_id}` | One import with its completeness | [import](../examples/read-routes/import.json) |

Each example is the answer of the real handler to a synthetic export. The test gives identities, times of the import
and cursors a steady spelling, and it fails when an example differs.
`UPDATE_EXAMPLES=1 cargo test --locked -p ratatoskr-claude-archive-service --test read_routes` writes them again.

## Rules for every route

- `x-ratatoskr-user-id` names the user. A missing, repeated or malformed header is `401`, and so is a request with an
  `Authorization` header. The listener is loopback only and trusts the header.
- A user without an archive account gets empty lists. An object of another user and a missing one give the same `404`.
- An unknown or repeated parameter, a value outside its rule and a cursor that does not decode are `400`.
- Every answer has `Cache-Control: no-store`. No answer is larger than 256 KiB.
- A time is a contract `WireTimestamp`. A field without a value is `null`, never absent.
- Every text is plain text of the source and can contain markup. A client escapes it before it shows it.
- A title, a name, a description, a media type or a type that takes more than 1000 bytes in JSON is cut there and
  ends with `…`. The raw archive has the whole one.
- No answer holds a local path, a blob reference, a digest or an error text of the database.

## Lists

- A list is `{"items": [...], "next_cursor": "..."}`. `next_cursor` is `null` on the last page. `limit` is 1 to 100,
  default 25. `cursor` is opaque and belongs to the list that returned it.
- A cursor names the place and the identity of the last row. An import changes neither, so a full walk visits each row
  once, also while an import writes. A row that arrives during the walk appears only if its place is still ahead. There
  are two exceptions: an older archive that brings missing versions of an Artifact moves the stored versions, and a
  privacy deletion can move the messages and versions that it keeps. The client then starts the walk again.
- A conversation has its place by `created_at` as its first import read it, and by the time of that import when the
  export gives none. A later export can correct `created_at`; the place stays.
- A page costs at most three queries, whatever its size. Each starts from an index on its owner and its order.

## Long texts

- A document with a long text has the text or its first page and a `next_cursor`. The same route with `cursor` gives
  the next page, until `next_cursor` is `null`. The other fields repeat.
- The `next_cursor` of a part in a list of messages goes to the route of that part.
- A cursor belongs to the text that it was made from. When the text changed since, it is `400`, and the client reads
  from the start.

## Conversations and messages

- `source_id` is the `ai_conversation_id` of the published facts. Knowledge finds the analysis with it, in the family
  `ai_archive_conversation`.
- `project_id` is the `source_id` of the project, or `null` while the project is not imported.
- `upstream_state` is `present`, `missing_from_latest_snapshot`, `explicitly_deleted`, `access_lost` or `unknown`.
- `parent_message_id` makes the branches: messages with the same parent are alternatives. `role` is `user`,
  `assistant`, `system`, `tool`, `internal` or `unknown`.
- A page of messages ends early when it is full, so it can have fewer messages than `limit` and still have a
  `next_cursor`. Each part brings about 8 KiB of its text at most.
- `part_count` is the number of parts. When a single message fills a page, `parts` has only the first ones, and the
  route of a part gives each of the others by its `index`.
- `kind` of a part is `text`, `markdown`, `thinking`, `tool_call`, `tool_result`, `image`, `document`, `attachment`,
  `file`, `citation`, `injected_prompt`, `code`, `artifact` or `unknown`. `name` is the tool, the file or the title
  that the block names.
- `format` is `plain` for prose, for the text of a `thinking` block and for the extracted text of an `attachment`.
  Everything else is `json`: `text` is the block as the provider wrote it, and it parses once it is read to its end.

## Projects

- `source_id` is the `ai_project_id` of the published facts, in the family `ai_archive_project`.
- `first_seen_at` is the time of the first import. The export gives a time of its own, which stays in the raw archive.
- `instructions` is `null` when the project has none. `document_count` counts the knowledge documents. No route reads
  their text.

## Artifacts

- An Artifact names the conversation it was made in, or its project, or neither. `index` of a version starts at 0 for
  the oldest.
- `text` and `size_bytes` of a version are `null` when the archive has no text for it. `text` alone is `null` when the
  stored bytes are no UTF-8.
- The stored bytes are checked against their digest for each page.

## Imports

- `archive_id` is the `ai_archive_id` of the published facts.
- `state` is `pending` until the import ended, then `completed`, `partial`, `failed`, `quarantined` or `cancelled`. An
  import is one transaction, so no step between is visible.
- `completeness` is `null` until there is a [report](archive-completeness-reporting.md). `counts` has every number of
  the report, `warnings` its codes, and `unconfirmed_part_names` the first 20 names of parts that are not proven to
  have arrived.

## Refusals

| Status | Code |
|---|---|
| `400` | `claude.request.invalid` |
| `401` | `claude.auth.unauthenticated` |
| `404` | `claude.conversation.not_found`, `claude.message_part.not_found`, `claude.project.not_found`, `claude.artifact.not_found`, `claude.artifact_version.not_found`, `claude.import.not_found`, `claude.route.not_found` |
| `405` | `claude.request.method_not_allowed` |
| `503` | `claude.archive.unavailable`, retryable |

Tests: `services/claude-archive/tests/read_routes.rs`.
