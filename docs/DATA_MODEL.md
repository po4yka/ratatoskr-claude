# Claude archive data model

## Owned schema: `claude_archive.*`

`schema.sql` is the definition. Its tables, by purpose:

- identity and intake: `accounts`, `organizations`, `exports`, `import_runs`,
  `platform_operation_imports`, `operation_cancels`;
- the archive: `projects`, `project_sources`, `conversations`, `messages`, `message_relations`,
  `content_parts`, `artifacts`, `artifact_versions`, `assets`, `external_references`;
- evidence and history: `revisions`, `export_observations`, `entity_versions`, `extracted_artifacts`,
  `completeness_reports`, `backup_status_audits`, `tombstones`;
- delivery: `outbox_events`, `announced_subjects`, `knowledge_analysis_links`, `inbox`;
- operator work: `portable_exports`, `privacy_deletion_requests`, `privacy_deletion_items`,
  `privacy_deletion_audits`, `reparse_runs`, `parser_migration_reports`;
- the database itself: `database_origin`.

A Compliance adapter would add its cursors and encrypted credentials. No such table exists today.

## Constraints

Raw hashes/blobs are immutable. Provider IDs are scoped; surrogate derivation is recorded. Graph/version relationships preserve orphans with warnings. External references never imply ownership/content. Completeness is evidence-based. Owner/workspace authorization is mandatory. Cross-schema writes/foreign keys are forbidden.
