//! The terminal operation reports of an import, and its failure record.

use ratatoskr_ai_archive_contracts::platform_receipt::incomplete_import_warning;
use ratatoskr_ai_archive_contracts::{
    AiArchiveCompleteness, AiArchiveOperationSummary, AiProvider,
};
use ratatoskr_error_contracts::{ErrorCode, WarningEnvelope};
use ratatoskr_event_envelope::{EventEnvelope, EventPayload};
use ratatoskr_identifiers::{
    AiArchiveId, EntityRef, EventId, Extensions, OperationId, SafeMessage, WireTimestamp,
};
use ratatoskr_operation_contracts::{
    OperationReported, OperationResultKind, OperationResultRef, OperationStatus,
};
use sha2::{Digest as _, Sha256};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::contract_projection::{GapInput, Omitted, ReportView, gaps_for};
use crate::reparse::ReparseError;

/// The warning code of an import that left facts out because they exceed the event limit.
const FACTS_TOO_LARGE_WARNING_CODE: &str = "ai_archive.facts.too_large";
/// The user-facing text of [`FACTS_TOO_LARGE_WARNING_CODE`].
const FACTS_TOO_LARGE_WARNING_MESSAGE: &str =
    "Some conversations are too large to add to the library.";

/// The warning code of an import that announced conversations without some text of attachments.
const ATTACHMENTS_TOO_LARGE_WARNING_CODE: &str = "ai_archive.attachments.too_large";
/// The user-facing text of [`ATTACHMENTS_TOO_LARGE_WARNING_CODE`].
const ATTACHMENTS_TOO_LARGE_WARNING_MESSAGE: &str =
    "Some attachments are too large to add to the library in full.";

pub(super) async fn mark_permanent_failure(
    pool: &PgPool,
    run_id: Uuid,
    class: &'static str,
) -> Result<(), ReparseError> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "update claude_archive.import_runs
         set state='failed', warnings='[\"claude.archive.invalid\"]'::jsonb, finished_at=now()
         where run_id=$1 and state not in ('completed','partial','failed','cancelled')",
    )
    .bind(run_id)
    .execute(&mut *tx)
    .await?;
    report_failed_operations_in(&mut tx, run_id).await?;
    tx.commit().await?;
    tracing::warn!(class, run_id = %run_id, "an archive import failed permanently");
    Ok(())
}

/// Enqueues the `failed` operation report of every operation bound to a failed run that has not
/// been reported yet, and marks each operation reported.
pub(super) async fn report_failed_operations_in(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_id: Uuid,
) -> Result<(), ReparseError> {
    let operations = lock_unreported(tx, run_id).await?;
    for operation_id in operations {
        let report: OperationReported = serde_json::from_value(serde_json::json!({
            "operation_id": operation_id,
            "status": "failed",
            "error": {
                "code": "claude.archive.invalid",
                "message": "The Claude archive could not be imported.",
                "retryable": false,
                "correlation_id": format!("operation:{operation_id}")
            }
        }))?;
        enqueue_report(tx, operation_id, &report).await?;
    }
    Ok(())
}

/// Reports `operation_id` as `cancelled`. The caller holds the row of the operation and knows that
/// it was not reported yet.
pub(crate) async fn report_cancelled(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    operation_id: Uuid,
) -> Result<(), ReparseError> {
    let report: OperationReported = serde_json::from_value(serde_json::json!({
        "operation_id": operation_id,
        "status": "cancelled",
    }))?;
    enqueue_report(tx, operation_id, &report).await
}

/// Enqueues the terminal report of one operation and marks the operation reported.
async fn enqueue_report(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    operation_id: Uuid,
    report: &OperationReported,
) -> Result<(), ReparseError> {
    let envelope = operation_report_envelope(report)?;
    let payload = serde_json::to_vec(&envelope.payload)?;
    sqlx::query(
        "insert into claude_archive.outbox_events
         (event_id, event_type, aggregate_type, aggregate_id, envelope, payload_digest,
          correlation_id, tenant_ref, occurred_at)
         values ($1, $2, 'operation', $3, $4, $5, $6, null, $7::timestamptz)
         on conflict (event_type, payload_digest) do nothing",
    )
    .bind(envelope.event_id.0)
    .bind(envelope.event_type.to_wire())
    .bind(operation_id.to_string())
    .bind(serde_json::to_value(&envelope)?)
    .bind(Sha256::digest(payload).as_slice())
    .bind(envelope.correlation_id.to_string())
    .bind(envelope.occurred_at.to_string())
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "update claude_archive.platform_operation_imports set reported_at = now()
         where operation_id = $1 and reported_at is null",
    )
    .bind(operation_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ImportSummary {
    completeness: AiArchiveCompleteness,
    conversations: u32,
    messages: u32,
    assets: u32,
    gaps: u32,
    warnings: u32,
    /// Facts the import did not enqueue because they exceed the event limit.
    too_large: bool,
    /// Whether a conversation was announced without some text of its attachments.
    attachments_too_large: bool,
}

impl ImportSummary {
    /// The summary of an import whose projection also lost `omitted` subjects: the operation
    /// report agrees with the archive head about completeness and gaps.
    pub(super) fn with_omitted(self, omitted: Omitted) -> Self {
        Self {
            completeness: omitted.completeness(self.completeness),
            gaps: self
                .gaps
                .saturating_add(u32::try_from(omitted.gaps().len()).unwrap_or(u32::MAX)),
            too_large: omitted.too_large > 0,
            attachments_too_large: omitted.attachments > 0,
            ..self
        }
    }
}

pub(super) fn summary_from(report: &crate::ArchiveCompletenessReport) -> ImportSummary {
    ImportSummary {
        completeness: contract_completeness(report.status),
        conversations: u32::try_from(report.counts.conversations).unwrap_or(u32::MAX),
        messages: u32::try_from(report.counts.messages).unwrap_or(u32::MAX),
        assets: u32::try_from(report.counts.verified_knowledge_files).unwrap_or(u32::MAX),
        gaps: u32::try_from(
            gaps_for(GapInput::from_counts(
                completeness_status(report.status),
                &report.counts.to_json(),
            ))
            .len(),
        )
        .unwrap_or(u32::MAX),
        warnings: u32::try_from(report.warnings.len()).unwrap_or(u32::MAX),
        too_large: false,
        attachments_too_large: false,
    }
}

const fn contract_completeness(status: crate::CompletenessStatus) -> AiArchiveCompleteness {
    match status {
        crate::CompletenessStatus::Complete => AiArchiveCompleteness::Complete,
        crate::CompletenessStatus::ConversationsComplete => {
            AiArchiveCompleteness::ConversationsComplete
        }
        crate::CompletenessStatus::StructurallyPartial => {
            AiArchiveCompleteness::StructurallyPartial
        }
        crate::CompletenessStatus::AssetsPartial => AiArchiveCompleteness::AssetsPartial,
        crate::CompletenessStatus::Unknown => AiArchiveCompleteness::Unknown,
        crate::CompletenessStatus::FailedValidation => AiArchiveCompleteness::FailedValidation,
    }
}

pub(crate) const fn completeness_status(status: crate::CompletenessStatus) -> &'static str {
    match status {
        crate::CompletenessStatus::Complete => "complete",
        crate::CompletenessStatus::ConversationsComplete => "conversations_complete",
        crate::CompletenessStatus::StructurallyPartial => "structurally_partial",
        crate::CompletenessStatus::AssetsPartial => "assets_partial",
        crate::CompletenessStatus::Unknown => "unknown",
        crate::CompletenessStatus::FailedValidation => "failed_validation",
    }
}

/// Writes the completeness report and the terminal state of a run, and which parser read the export.
/// Returns what the head of the archive says.
pub(crate) async fn record_outcome(
    tx: &mut Transaction<'_, Postgres>,
    (run_id, export_id): (Uuid, Uuid),
    (schema, parser_version): (&str, &str),
    report: &crate::ArchiveCompletenessReport,
    unconfirmed_parts: &[String],
) -> Result<ReportView, sqlx::Error> {
    let status = completeness_status(report.status);
    let mut counts = report.counts.to_json();
    if !unconfirmed_parts.is_empty()
        && let Some(object) = counts.as_object_mut()
    {
        object.insert(
            "unconfirmed_part_names".to_owned(),
            serde_json::json!(unconfirmed_parts),
        );
    }
    let codes: Vec<String> = report
        .warnings
        .iter()
        .map(|warning| warning.code.clone())
        .collect();
    let missing = report
        .counts
        .missing_knowledge_files
        .saturating_add(report.counts.missing_uploads);
    sqlx::query(
        "insert into claude_archive.completeness_reports
         (report_id, run_id, status, discovered_counts, missing_assets, unknown_variants, warnings)
         values ($1, $2, $3, $4, $5, $6, $7) on conflict (run_id) do nothing",
    )
    .bind(Uuid::now_v7())
    .bind(run_id)
    .bind(status)
    .bind(&counts)
    .bind(i32::try_from(missing).unwrap_or(i32::MAX))
    .bind(i32::try_from(report.counts.unknown_variants).unwrap_or(i32::MAX))
    .bind(serde_json::json!(codes))
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "update claude_archive.exports set detected_schema = $2, parser_version = $3
         where export_id = $1",
    )
    .bind(export_id)
    .bind(schema)
    .bind(parser_version)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "update claude_archive.import_runs
         set state = $2, warnings = $3, finished_at = now() where run_id = $1",
    )
    .bind(run_id)
    .bind(if report.status == crate::CompletenessStatus::Complete {
        "completed"
    } else {
        "partial"
    })
    .bind(serde_json::json!(codes))
    .execute(&mut **tx)
    .await?;
    Ok(ReportView {
        status: status.to_owned(),
        counts,
        warnings: codes,
    })
}

pub(super) async fn load_summary(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<ImportSummary, ReparseError> {
    let (status, counts, warnings): (String, serde_json::Value, Option<serde_json::Value>) =
        sqlx::query_as(
            "select status,discovered_counts,warnings from claude_archive.completeness_reports where run_id=$1",
        )
        .bind(run_id)
        .fetch_one(pool)
        .await?;
    let count = |name: &str| {
        counts
            .get(name)
            .and_then(serde_json::Value::as_u64)
            .and_then(|value| u32::try_from(value).ok())
            .unwrap_or_default()
    };
    let completeness = match status.as_str() {
        "complete" => AiArchiveCompleteness::Complete,
        "conversations_complete" => AiArchiveCompleteness::ConversationsComplete,
        "assets_partial" => AiArchiveCompleteness::AssetsPartial,
        "unknown" => AiArchiveCompleteness::Unknown,
        "failed_validation" => AiArchiveCompleteness::FailedValidation,
        _ => AiArchiveCompleteness::StructurallyPartial,
    };
    let gaps =
        u32::try_from(gaps_for(GapInput::from_counts(&status, &counts)).len()).unwrap_or(u32::MAX);
    Ok(ImportSummary {
        completeness,
        conversations: count("conversations"),
        messages: count("messages"),
        assets: count("verified_knowledge_files"),
        gaps,
        warnings: warnings
            .as_ref()
            .and_then(serde_json::Value::as_array)
            .map_or(0, |values| u32::try_from(values.len()).unwrap_or(u32::MAX)),
        too_large: false,
        attachments_too_large: false,
    })
}

pub(super) async fn enqueue_reports(
    pool: &PgPool,
    run_id: Uuid,
    archive_id: Uuid,
    summary: ImportSummary,
) -> Result<(), ReparseError> {
    let mut tx = pool.begin().await?;
    let operations = lock_unreported(&mut tx, run_id).await?;
    report_operations(&mut tx, &operations, archive_id, summary).await?;
    tx.commit().await?;
    Ok(())
}

/// Locks the operations of a run that were not reported yet.
pub(super) async fn lock_unreported(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_id: Uuid,
) -> Result<Vec<Uuid>, sqlx::Error> {
    sqlx::query_scalar(
        "select operation_id from claude_archive.platform_operation_imports
         where import_run_id=$1 and reported_at is null order by operation_id for update",
    )
    .bind(run_id)
    .fetch_all(&mut **tx)
    .await
}

/// Reports the result of an import to `operations`, which the caller has locked.
pub(super) async fn report_operations(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    operations: &[Uuid],
    archive_id: Uuid,
    summary: ImportSummary,
) -> Result<(), ReparseError> {
    for operation_id in operations {
        let report = operation_report(*operation_id, archive_id, summary)?;
        enqueue_report(tx, *operation_id, &report).await?;
    }
    Ok(())
}

fn operation_report(
    operation_id: Uuid,
    archive_id: Uuid,
    summary: ImportSummary,
) -> Result<OperationReported, ReparseError> {
    let archive =
        AiArchiveId::parse(&archive_id.to_string()).map_err(|_| ReparseError::Conflict)?;
    let operation =
        OperationId::parse(&operation_id.to_string()).map_err(|_| ReparseError::Conflict)?;
    let provider = AiProvider::parse("claude").map_err(|_| ReparseError::Conflict)?;
    let result_kind =
        OperationResultKind::parse("ai_archive.import").map_err(|_| ReparseError::Conflict)?;
    let status = if summary.completeness == AiArchiveCompleteness::Complete {
        OperationStatus::Succeeded
    } else {
        OperationStatus::PartiallySucceeded
    };
    Ok(OperationReported {
        operation_id: operation,
        status,
        stage: None,
        progress_percent: None,
        results: vec![OperationResultRef {
            result_kind,
            target: EntityRef::from(archive),
            blob: None,
            ai_archive_import_summary: Some(AiArchiveOperationSummary {
                ai_archive_id: archive,
                provider,
                completeness: summary.completeness,
                conversation_count: summary.conversations,
                message_count: summary.messages,
                asset_count: summary.assets,
                gap_count: summary.gaps,
                warning_count: summary.warnings,
            }),
            extensions: Extensions::new(),
        }],
        error: None,
        // A partial success without a diagnostic is invalid (S06 D3): the archive was imported,
        // and the warning says it is not complete. Facts too large to enqueue are named as well,
        // so the user is not told a success whose conversation Knowledge never receives (R2-04).
        warnings: import_warnings(status, summary),
        extensions: Extensions::new(),
    })
}

fn import_warnings(status: OperationStatus, summary: ImportSummary) -> Vec<WarningEnvelope> {
    let mut warnings = Vec::new();
    if status == OperationStatus::PartiallySucceeded {
        warnings.push(incomplete_import_warning());
    }
    if summary.too_large {
        warnings.extend(content_warning(
            FACTS_TOO_LARGE_WARNING_CODE,
            FACTS_TOO_LARGE_WARNING_MESSAGE,
        ));
    }
    if summary.attachments_too_large {
        warnings.extend(content_warning(
            ATTACHMENTS_TOO_LARGE_WARNING_CODE,
            ATTACHMENTS_TOO_LARGE_WARNING_MESSAGE,
        ));
    }
    warnings
}

/// The warning for content that exceeds the event limit (XR-021 CONTRACTS.md R2-04 rule 4).
fn content_warning(code: &str, message: &str) -> Option<WarningEnvelope> {
    Some(WarningEnvelope {
        code: ErrorCode::parse(code).ok()?,
        message: SafeMessage::parse(message).ok()?,
        field_path: None,
        extensions: Extensions::new(),
    })
}

fn operation_report_envelope(report: &OperationReported) -> Result<EventEnvelope, ReparseError> {
    let event_id = EventId::new_v7();
    let mut envelope: EventEnvelope = serde_json::from_value(serde_json::json!({
        "event_id": event_id,
        "event_type": OperationReported::EVENT_TYPE,
        "occurred_at": WireTimestamp::now(),
        "producer": "ratatoskr-claude",
        "aggregate_id": EntityRef::from(report.operation_id),
        "correlation_id": event_id.as_entity_ref(),
        "schema_version": 1,
        "payload": {}
    }))?;
    envelope
        .set_payload(report)
        .map_err(|_| ReparseError::Conflict)?;
    Ok(envelope)
}

#[cfg(test)]
mod tests {
    use ratatoskr_ai_archive_contracts::platform_receipt::incomplete_import_warning;

    use super::*;

    fn summary(completeness: AiArchiveCompleteness) -> ImportSummary {
        ImportSummary {
            completeness,
            conversations: 1,
            messages: 2,
            assets: 0,
            gaps: 1,
            warnings: 0,
            too_large: false,
            attachments_too_large: false,
        }
    }

    #[test]
    fn an_incomplete_import_reports_partial_success_with_the_contract_warning() {
        let report = operation_report(
            Uuid::now_v7(),
            Uuid::now_v7(),
            summary(AiArchiveCompleteness::AssetsPartial),
        )
        .expect("the report is built");

        assert_eq!(
            report.status,
            OperationStatus::PartiallySucceeded,
            "a non-complete import is a partial success"
        );
        assert_eq!(
            report.warnings,
            vec![incomplete_import_warning()],
            "the partial success carries exactly the contract warning"
        );
        assert!(
            report.error.is_none(),
            "the partial success carries no error"
        );
        assert!(
            report.validate().is_ok(),
            "a producer must not emit a partial success without a diagnostic"
        );
    }

    #[test]
    fn a_complete_import_reports_success_without_warnings() {
        let report = operation_report(
            Uuid::now_v7(),
            Uuid::now_v7(),
            summary(AiArchiveCompleteness::Complete),
        )
        .expect("the report is built");

        assert_eq!(report.status, OperationStatus::Succeeded);
        assert_eq!(
            report.warnings,
            [] as [ratatoskr_error_contracts::WarningEnvelope; 0]
        );
        assert!(report.validate().is_ok());
    }
}
