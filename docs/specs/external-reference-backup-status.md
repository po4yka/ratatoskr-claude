# External reference backup status

Says whether an upstream Claude project, conversation or Artifact is really preserved here, so a reference is
never shown as a backup.

- Each has exactly one status, `reference_only` or `locally_backed_up`. It comes only from verified local
  evidence; missing or quarantined evidence gives `reference_only`. An Artifact is backed up only when every
  required observed payload is verified.
- Without complete local evidence the entity is kept as an external reference.
- Connectivity, credential validity and upstream reachability never contribute. An expired, revoked or
  unavailable authorization is separate acquisition state: it changes no status and creates no transition.
- Each status change appends one content-free audit record: entity kind, stable external id, previous and new
  status, evidence basis and observation time. An unchanged observation adds none. The record never holds
  private content, titles, filenames, credentials or URLs.

An import stores the status of a project from its knowledge files, as
[project knowledge files](project-knowledge-files.md) describes. Planned: the import does not write
`external_references` or `backup_status_audits` rows yet; the ledger in
`crates/claude-archive/src/external_reference.rs` keeps them in memory only.

Tests: `crates/claude-archive/tests/external_reference.rs`.
