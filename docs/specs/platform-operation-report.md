# Platform operation report

The one terminal result each Platform operation gets for its Claude archive. It lets a client tell a preserved
archive from a completely imported one.

## One result per operation

- A bound operation gets exactly one terminal `platform.operation.reported.v1`, and only after the import has a
  durable outcome. A stored raw archive alone reports nothing.
- A retried delivery adds no second report. A second operation bound to the same bytes gets its own report from
  the existing import, without a new import.
- An operation bound to a failed import is reported `failed` once, not again on later passes.
- The result kind is `ai_archive.import`, with provider `claude`, the archive, the observed counts and the
  completeness. It claims no coverage that the import did not observe.

| Import | Status | Diagnostic |
|---|---|---|
| Complete | `succeeded` | No warning |
| Not complete | `partially_succeeded` | Exactly one `ai_archive.import.incomplete` warning, no error |
| A fact was over the size limit | `partially_succeeded` | `ai_archive.facts.too_large`, plus the incomplete warning at most once when it is also incomplete |
| Some text of an attachment was over the size limit | The one without this warning | `ai_archive.attachments.too_large`, next to the others |
| Failed | `failed` | Error `claude.archive.invalid`, not retryable |
| [Cancelled](import-cancel.md) | `cancelled` | No result, no warning, no error |

Every report passes the contract validation, `OperationReported::validate()`.

## Delivery

- The unchanged document goes only to `evt.ai-archive.claude.operation.reported.v1`, from the Claude producer
  identity and with a stable message id.
- The row counts as published only after JetStream acknowledged it. A broker failure keeps it pending for a
  retry, changes nothing in the result and puts no archive content in telemetry.

Tests: `crates/claude-archive/tests/operation_outbox.rs`, `crates/claude-archive/tests/fact_size_guard.rs`,
`crates/claude-archive/tests/attachment_facts.rs`,
`crates/claude-archive/tests/import_failure.rs`.
