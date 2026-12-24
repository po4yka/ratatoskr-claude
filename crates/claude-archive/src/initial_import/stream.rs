//! The import of an export that is read one record at a time.
//!
//! Everything goes into one transaction, so the rows, the completeness report and the facts of an
//! import appear together or not at all. Each record has its own savepoint: a record that the
//! database refuses is counted as unreadable and the next one is stored.

use sqlx::{Acquire as _, Postgres, Transaction};
use uuid::Uuid;

use super::report::{completeness_status, enqueue_reports_in, summary_from};
use super::{ImportFailure, InitialImportInput, InitialImportWorker, is_permanent_import_error};
use crate::claude_export::reader::{ExportStream, Item};
use crate::claude_export::{Fragment, ListedPart, SCHEMA_IDENTIFIER};
use crate::completeness::{add_counts, status_for, warnings_for};
use crate::contract_projection::{ImportProjection, ReportView};
use crate::import_artifacts::{persist_artifacts, referenced_blobs, staged_bytes};
use crate::initial_projection::persist_initial_projection;
use crate::reparse::{ReparseError, ReparsePlan, compare, current_conversation, decode_hex};
use crate::{
    ArchiveCompletenessReport, ArchiveInventory, BlobRef, CompletenessCounts, CompletenessWarning,
    DetectedSchema, ParserIdentity,
};

/// What the records of one import added up to.
#[derive(Debug, Default)]
struct Tally {
    counts: CompletenessCounts,
    /// The codes of the knowledge files, each once.
    warnings: Vec<CompletenessWarning>,
    unconfirmed_parts: Vec<String>,
    /// The digests of every blob the import stored or found.
    blobs: std::collections::BTreeSet<String>,
}

impl InitialImportWorker {
    /// Imports the publicly described export from `raw`.
    pub(super) async fn import_stream(
        &self,
        run_id: Uuid,
        input: &InitialImportInput,
        raw: BlobRef,
        inventory: ArchiveInventory,
    ) -> Result<(), ImportFailure> {
        let target = self.stream_parser(input).map_err(ImportFailure::Prepare)?;
        let mut stream = ExportStream::open(
            self.blobs.clone(),
            raw.clone(),
            inventory,
            self.limits.max_record_bytes,
        );
        let persist = |error: sqlx::Error| ImportFailure::Persist(error.into());
        let mut tx = self.pool.begin().await.map_err(persist)?;
        if !lock_run(&mut tx, input.account_id, run_id)
            .await
            .map_err(persist)?
        {
            return Ok(());
        }
        let mut plan = ReparsePlan::for_record(input.account_id, input.export_id, target, raw);
        let mut tally = Tally::default();
        loop {
            if self
                .is_abandoned(&mut tx, run_id, input.account_id)
                .await
                .map_err(persist)?
            {
                tx.rollback().await.map_err(persist)?;
                return self
                    .discard(tally.blobs)
                    .await
                    .map_err(ImportFailure::Persist);
            }
            let Some(item) = stream
                .next()
                .await
                .map_err(|error| ImportFailure::Prepare(error.into()))?
            else {
                break;
            };
            match item {
                Item::Manifest(parts) => self
                    .confirm_parts(&mut tx, input.account_id, parts, &mut tally)
                    .await
                    .map_err(persist)?,
                Item::Fragment(fragment) => self
                    .store_record(&mut tx, input.archive_id, &mut plan, *fragment, &mut tally)
                    .await
                    .map_err(ImportFailure::Persist)?,
            }
        }
        if !stream.recognized() {
            return Err(ImportFailure::Prepare(ReparseError::Conflict));
        }
        self.finish(tx, run_id, input, &plan, tally)
            .await
            .map_err(ImportFailure::Persist)
    }

    fn stream_parser(&self, input: &InitialImportInput) -> Result<ParserIdentity, ReparseError> {
        let mode = crate::AcquisitionMode::parse(&input.mode).ok_or(ReparseError::Conflict)?;
        let descriptor = self
            .registry
            .select(
                &DetectedSchema::new(mode, SCHEMA_IDENTIFIER.to_owned()),
                &super::CAPABILITIES,
            )
            .map_err(|_| ReparseError::Conflict)?;
        Ok(ParserIdentity::new(
            descriptor.identifier(),
            descriptor.version(),
        ))
    }

    /// Stores one record inside its own savepoint.
    async fn store_record(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        archive_id: Uuid,
        plan: &mut ReparsePlan,
        fragment: Fragment,
        tally: &mut Tally,
    ) -> Result<(), ReparseError> {
        let Fragment { parsed, findings } = fragment;
        plan.parsed = parsed;
        let mut savepoint = tx.begin().await?;
        match self
            .store_parsed(&mut savepoint, archive_id, plan, &mut tally.blobs)
            .await
        {
            Ok(report) => {
                savepoint.commit().await?;
                add_counts(&mut tally.counts, &findings);
                add_counts(&mut tally.counts, &report.counts);
                for warning in report.warnings {
                    if !tally.warnings.contains(&warning) {
                        tally.warnings.push(warning);
                    }
                }
            }
            Err(error) if is_record_error(&error) => {
                savepoint.rollback().await?;
                tally.counts.unreadable_records += 1;
                tracing::warn!(
                    class = "record_refused",
                    "a record of an export could not be stored"
                );
            }
            Err(error) => return Err(error),
        }
        plan.parsed = crate::ParsedExport::default();
        Ok(())
    }

    async fn store_parsed(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        archive_id: Uuid,
        plan: &mut ReparsePlan,
        blobs: &mut std::collections::BTreeSet<String>,
    ) -> Result<ArchiveCompletenessReport, ReparseError> {
        let mut artifacts = crate::ArtifactReconciler::new(&self.blobs)
            .reconcile(std::slice::from_ref(&plan.parsed))?;
        for artifact in &mut artifacts {
            // The reconciler sorts by id and lineage. Here the order of the export is known.
            if let Some(source) = plan
                .parsed
                .artifacts
                .iter()
                .find(|source| source.external_id == artifact.external_id)
            {
                let order: std::collections::HashMap<&str, usize> = source
                    .versions
                    .iter()
                    .enumerate()
                    .map(|(index, version)| (version.external_id.as_str(), index))
                    .collect();
                artifact
                    .versions
                    .sort_by_key(|version| order.get(version.external_id.as_str()).copied());
            }
        }
        let ingestor = crate::ProjectKnowledgeIngestor::new(&self.blobs);
        let outcomes = plan
            .parsed
            .project_knowledge_files
            .iter()
            .map(|file| ingestor.ingest(file))
            .collect::<Result<Vec<_>, _>>()
            .map_err(ReparseError::KnowledgeIngest)?;
        let references = referenced_blobs(&artifacts, &outcomes);
        blobs.extend(references.iter().map(|blob| blob.digest_hex.clone()));
        crate::blob_protocol::confirm(&self.blobs, &references, &staged_bytes(&plan.parsed))?;
        let current = match plan.parsed.conversations.first() {
            Some(conversation) => {
                current_conversation(
                    tx,
                    (plan.tenant_id, plan.export_id),
                    &conversation.external_id,
                )
                .await?
            }
            None => std::collections::BTreeMap::new(),
        };
        plan.report = compare(
            archive_id,
            &plan.target,
            &plan.raw.digest_hex,
            &current,
            &plan.parsed,
        )?;
        persist_initial_projection(tx, plan, &outcomes).await?;
        persist_artifacts(tx, plan, &artifacts).await?;
        Ok(ArchiveCompletenessReport::from_ingest(
            String::new(),
            &plan.parsed,
            &outcomes,
        ))
    }

    /// Names each listed part that no received archive of this account is proven to be.
    async fn confirm_parts(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        account_id: Uuid,
        parts: Vec<ListedPart>,
        tally: &mut Tally,
    ) -> Result<(), sqlx::Error> {
        for part in parts {
            let received: bool = match part.sha256.as_deref().and_then(decode_hex) {
                Some(digest) => {
                    sqlx::query_scalar(
                        "select exists (select 1 from claude_archive.exports
                                        where account_ref = $1 and archive_hash = $2)",
                    )
                    .bind(account_id)
                    .bind(digest)
                    .fetch_one(&mut **tx)
                    .await?
                }
                None => false,
            };
            if !received {
                tally.counts.unconfirmed_parts += 1;
                tally.unconfirmed_parts.push(part.name);
            }
        }
        Ok(())
    }

    /// Writes the report, the terminal state and the facts, and commits.
    async fn finish(
        &self,
        mut tx: Transaction<'_, Postgres>,
        run_id: Uuid,
        input: &InitialImportInput,
        plan: &ReparsePlan,
        tally: Tally,
    ) -> Result<(), ReparseError> {
        let status = status_for(&tally.counts);
        let mut warnings = tally.warnings;
        for warning in warnings_for(&tally.counts) {
            if !warnings.contains(&warning) {
                warnings.push(warning);
            }
        }
        let report = ArchiveCompletenessReport {
            archive_identity: input.archive_id.to_string(),
            status,
            counts: tally.counts,
            warnings,
        };
        let mut counts = report.counts.to_json();
        if !tally.unconfirmed_parts.is_empty()
            && let Some(object) = counts.as_object_mut()
        {
            object.insert(
                "unconfirmed_part_names".to_owned(),
                serde_json::json!(tally.unconfirmed_parts),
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
             (report_id, run_id, status, discovered_counts, missing_assets, unknown_variants,
              warnings)
             values ($1, $2, $3, $4, $5, $6, $7) on conflict (run_id) do nothing",
        )
        .bind(Uuid::now_v7())
        .bind(run_id)
        .bind(completeness_status(status))
        .bind(&counts)
        .bind(i32::try_from(missing).unwrap_or(i32::MAX))
        .bind(i32::try_from(report.counts.unknown_variants).unwrap_or(i32::MAX))
        .bind(serde_json::json!(codes))
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "update claude_archive.exports set detected_schema = $2, parser_version = $3
             where export_id = $1",
        )
        .bind(input.export_id)
        .bind(SCHEMA_IDENTIFIER)
        .bind(plan.target.version())
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "update claude_archive.import_runs
             set state = $2, warnings = $3, finished_at = now() where run_id = $1",
        )
        .bind(run_id)
        .bind(if status == crate::CompletenessStatus::Complete {
            "completed"
        } else {
            "partial"
        })
        .bind(serde_json::json!(codes))
        .execute(&mut *tx)
        .await?;
        let omitted = ImportProjection {
            users: &self.platform_users,
            account_id: input.account_id,
            export_id: input.export_id,
            archive_id: input.archive_id,
            raw: &plan.raw,
            parser: &plan.target,
            report: ReportView {
                status: completeness_status(status).to_owned(),
                counts,
                warnings: codes,
            },
            head_always: true,
            max_event_bytes: self.max_event_bytes,
        }
        .publish(&mut tx)
        .await?;
        enqueue_reports_in(
            &mut tx,
            run_id,
            input.export_id,
            input.archive_id,
            summary_from(&report).with_omitted(omitted),
        )
        .await?;
        if self.commit_or_stop(tx, run_id, input.account_id).await? {
            self.discard(tally.blobs).await?;
        }
        Ok(())
    }
}

/// Takes the locks of the import and answers whether the run still waits for it.
async fn lock_run(
    tx: &mut Transaction<'_, Postgres>,
    account_id: Uuid,
    run_id: Uuid,
) -> Result<bool, sqlx::Error> {
    sqlx::query("select pg_advisory_xact_lock(hashtextextended($1,0))")
        .bind(account_id.to_string())
        .execute(&mut **tx)
        .await?;
    crate::blob_protocol::share_erasure_gate(tx).await?;
    let state: String = sqlx::query_scalar(
        "select state from claude_archive.import_runs where run_id = $1 for update",
    )
    .bind(run_id)
    .fetch_one(&mut **tx)
    .await?;
    Ok(!matches!(
        state.as_str(),
        "completed" | "partial" | "failed" | "cancelled"
    ))
}

/// Whether the content of one record caused `error`, so that another attempt would fail the same
/// way and every other record is unaffected.
fn is_record_error(error: &ReparseError) -> bool {
    match error {
        // Data exceptions, broken constraints and exceeded program limits.
        ReparseError::Store(sqlx::Error::Database(error)) => error.code().is_some_and(|code| {
            ["22", "23", "54"]
                .iter()
                .any(|class| code.starts_with(class))
        }),
        ReparseError::Artifact(crate::ArtifactReconciliationError::Store(_))
        | ReparseError::Blob(_) => false,
        error => is_permanent_import_error(error),
    }
}
