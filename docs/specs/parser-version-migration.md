# Parser version migration

The `parser-migrate` operator command moves the retained archives of one tenant to an exact parser version. It
is not a database migration.

## Plan

- It needs `--tenant`, `--operation-key` and `--parser NAME@VERSION`. `--dry-run` returns the plan only.
- Every archive of the tenant appears exactly once with one status: `eligible`, `already_current`,
  `unsupported`, `raw_missing`, `privacy_blocked` or `failed`. The command reports every archive that cannot
  be planned as `unsupported`; it does not tell the causes apart yet.
- Entries are ordered by archive id and each total is the count of entries with that status, so the order of
  database rows never changes the report.

## Apply

- Each eligible archive goes through [reparse](archive-reparse.md) on its own. The others keep their
  classification.
- An applied archive records the new parser version, so the next migration to it reports `already_current`.
- A failure of one archive does not stop or roll back another. Results are `applied`, `unchanged` or
  `failed`.
- The report ends `completed`, or `partial` when any archive failed. A partial result is never shown as full
  success.
- The same tenant and operation key return the first report.

## Boundary

It changes only what a reparse changes, inside the current schema. It creates no
migration file, schema-version ledger, parallel schema, version negotiation or later contract major version.

Tests: `crates/claude-archive/tests/parser_migration.rs`,
`services/claude-archive/tests/parser_migrate_command.rs`.
