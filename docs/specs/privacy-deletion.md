# Privacy deletion

Erases archived Claude data for a tenant that asks for it: rows, bytes, the audit and the message to Knowledge.
Every step can be repeated safely. Operators run it as `privacy-delete plan` and then
`privacy-delete execute --confirm`.

## Scope and authorization

- A deletion needs an authenticated tenant and has one of three scopes: raw export, conversation or tenant.
- An id of another tenant and an unknown id give the same not-found result, and no request is created.
- The request is recorded under the account reference its caller supplied, and executing it compares that
  reference.

| Scope | Removes |
|---|---|
| Raw export | The export and the data whose last retained provenance it is |
| Conversation | Every raw or derived copy that contains it, and normalized state left without raw provenance |
| Tenant | All archive evidence of the tenant |

No scope removes another tenant's rows, or a blob that retained evidence still references.

## Inventory first

- Before anything is erased, a deterministic inventory is stored: every affected raw archive, extracted
  artifact, import run, completeness report, unknown record, project, project source, conversation, message,
  relation, content part, Artifact and version, asset, external reference, revision, analysis link, inbox and
  outbox row, tombstone subject and retained shared blob. For a conversation it lists every raw archive that
  contains it.
- An item holds a category, an opaque identity and an action. It never holds message text, a title, a filename,
  a raw payload, an organization name, an email or an external account reference.
- The inventory also erases the texts of Artifact versions and project documents that only the removed exports presented.
- Each category total equals its number of items, and no row or blob of the scope is missing from the list.

## A plan that no longer matches

- The row transaction makes the inventory again under the locks of the tenant and the account, before it changes a row.
  When a record would now be removed instead of kept, or kept instead of removed, or a record or a blob to erase is
  missing from the plan, `execute` fails with `plan_outdated` and nothing is removed. An import, another deletion or
  a new run between plan and execute can cause it. Outbox, inbox and analysis rows do not count: they are read again.
- `plan` with the same request key and scope makes the inventory of a `planned` request again, under the same request
  id. The inventory is empty when the target is gone, and executing it completes the request. A request that is
  `purging` or `completed` keeps its inventory. The same key with another scope, target or account is a `conflict`.
- An unfinished request blocks a reparse of the account, so an outdated one is planned again and executed.

## Order of work

A request moves `planned` → `purging` → `completed`. A crash at any point converges when it is executed again.

1. **Rows.** One transaction under the tenant lock removes the rows and their dependents, restores survivors,
   enqueues tombstones and erasure commands, and records when the rows left. If it fails, nothing of it
   remains and the request stays `planned`.
2. **Bytes.** Each blob takes one transaction: tenant lock, digest lock, a fresh reference check, then erase
   (`purged`) or keep (`retain_shared`), committed while the digest lock is held.
3. **Completion.** One transaction writes the immutable content-free audit and drops the items. It comes only
   after every exclusive blob is absent and every shared blob is proven reachable.

- No committed row ever references a missing blob.
- Executing a completed request returns its first report and creates no audit, tombstone or other change. An
  interrupted one keeps enough content-free state to resume.
- The audit's category counts match the inventory. What the audit may hold is in
  [the schema spec](claude-archive-schema.md).

- A text that an import had failed to erase before is in no inventory. [The daily pass](blob-store.md#blobs-that-no-row-names)
  erases it.

## Blob registration

Whoever inserts the first row that references a digest takes the tenant lock, then the digest locks in
ascending order, and then checks that the blob is there. A missing blob is stored again from bytes the
registrar still holds. Without them the registration fails with a retryable class and writes no row.

## What goes with a removed row

- The dependents of every removed project, conversation, message and Artifact, and the
  `platform_operation_imports`, `reparse_runs` and `tombstones` of the removed exports, in every scope. A test
  fails when a foreign key into a deletion root neither cascades nor is handled.
- The `ai_archive.archive.imported.v1` outbox rows of the deleted exports, in every scope, because they name
  erased bytes. Those of retained exports stay.
- A project source that no retained export observed, with its blob unless a remaining row references it. A
  source that a retained export observed stays, with the name, type and bytes that retained exports presented.
- A tenant deletion keeps an unpublished `platform.stream_erasure.requested.v1` row, so the stream copies it
  names are still erased.

## Tombstones

- The row transaction enqueues one `ai_archive.subject.tombstoned.v1` envelope with reason `user_requested` per
  deleted archive, per removed conversation and project, and per Knowledge-linked Artifact. A tombstone that
  already exists for the same subject does not abort the deletion.
- Each points to a stored content-free evidence blob and carries the correlation id of the request, or
  `privacy_request:<request id>` when that id is not a namespaced reference.
- `claude_archive.announced_subjects` records, in the transaction that enqueues a fact, the owner it was
  announced to. A deletion sends one tombstone per distinct owner of a subject, to that owner, and never reads
  the configured account mapping. So a mapping change between plan and execute changes nothing.
- A subject that was never announced gets no tombstone and does not fail the request. The ledger rows of the
  tombstoned subjects are removed; other subjects keep theirs.

## Survivors

Several exports share one row per project, conversation and Artifact, so a deletion must not leave the deleted export's
text in a row it keeps.

- Each export records the digest of every project and conversation version it presented, of the name, type and bytes of
  every project document, and of the title, type, language and versions of every Artifact with their texts. An attachment
  is part of a message, so it is in the version of its conversation. `entity_versions` keeps one snapshot per distinct version while an
  export names it. A tenant deletion leaves none.
- Every kept project, conversation or Artifact that a deleted export observed, or whose current digest no retained
  export presented, is written again from the retained versions, in the order in which the exports were received and with
  the [rules of an import](import-state.md#which-content-is-current). A project brings its documents with it. The names,
  messages, parts, documents, Artifact versions, their texts and their order are then those of an import of the retained
  exports alone.
- The remaining facts of a deleted archive are removed from the outbox under retained subjects too.
- Knowledge drops everything announced under a tombstoned archive. Each surviving project, conversation and
  Artifact whose latest fact names a deleted archive is therefore announced again as `updated`, in the same
  transaction and stamped after the tombstone. The fact carries the restored content, and its
  `import_provenance` names the earliest retained export that presented it and that archive's recorded owner.
- A survivor whose latest fact already names a retained archive is not announced again, except when the
  restored record differs from that fact.
- An older archive that adds something announces the current content under its own name. So every earlier fact about a
  record that a deleted export observed goes too when it says something else than the restored record, whichever archive
  it names. The copies of it in the stream are erased like the others.
- Only rows of the accounts the request owns are read or rewritten.

Tests: `crates/claude-archive/tests/privacy_deletion.rs`,
`crates/claude-archive/tests/privacy_deletion_owner.rs`,
`crates/claude-archive/tests/privacy_deletion_survivors.rs`,
`crates/claude-archive/tests/privacy_deletion_survivor_content.rs`,
`crates/claude-archive/tests/one_rule.rs`,
`crates/claude-archive/tests/privacy_deletion_outdated.rs`,
`crates/claude-archive/tests/artifact_text.rs`,
`crates/claude-archive/tests/message_text.rs`,
`crates/claude-archive/tests/privacy_deletion_restore_scope.rs`,
`crates/claude-archive/tests/announced_subjects.rs`,
`services/claude-archive/tests/privacy_delete_command.rs`,
`services/claude-archive/tests/privacy_delete_owner.rs`.
