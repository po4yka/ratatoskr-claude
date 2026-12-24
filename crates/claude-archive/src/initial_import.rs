//! Restart-safe initial Claude archive import and terminal operation reporting.

use std::sync::Arc;

use sqlx::PgPool;
use uuid::Uuid;

mod report;
mod stream;

use crate::contract_projection::{ImportProjection, ReportView};
use crate::import_artifacts::{persist_artifacts, referenced_blobs, register_blobs};
use crate::initial_projection::persist_initial_projection;
use crate::reparse::{
    ReparseError, ReparsePlan, compare, current_projection, decode_hex, encode_hex,
    read_parser_evidence,
};
use crate::{
    ArchiveInspector, BlobRef, BlobStore, DigestAlgorithm, Limits, MediaType, ParserCapability,
    ParserExecutionInput, ParserIdentity, ParserRegistry, PlatformUsers,
};
pub(crate) use report::report_cancelled;
use report::{
    ImportSummary, completeness_status, enqueue_reports, load_summary, lock_unreported,
    mark_permanent_failure, report_failed_operations, report_operations, summary_from,
};

/// What an import needs its parser to read.
const CAPABILITIES: [ParserCapability; 7] = [
    ParserCapability::Projects,
    ParserCapability::ProjectInstructions,
    ParserCapability::ProjectKnowledgeFiles,
    ParserCapability::Conversations,
    ParserCapability::Messages,
    ParserCapability::ContentParts,
    ParserCapability::Artifacts,
];

/// Restart-safe executor for stored raw archives and late operation bindings.
#[derive(Debug, Clone)]
pub struct InitialImportWorker {
    pool: PgPool,
    blobs: BlobStore,
    registry: Arc<ParserRegistry>,
    limits: Limits,
    platform_users: PlatformUsers,
    max_event_bytes: usize,
}

#[derive(Debug)]
pub(crate) struct PreparedInitialImport {
    pub(crate) plan: ReparsePlan,
    pub(crate) evidence_ref: BlobRef,
    completeness: crate::ArchiveCompletenessReport,
    detected: crate::DetectedSchema,
    pub(crate) artifacts: Vec<crate::ReconciledArtifact>,
    /// One ingest outcome per parsed knowledge file, in file order.
    pub(crate) knowledge_outcomes: Vec<crate::ProjectKnowledgeIngestResult>,
}

#[derive(Debug)]
struct InitialImportInput {
    export_id: Uuid,
    archive_id: Uuid,
    account_id: Uuid,
    blob_key: String,
    hash: Vec<u8>,
    byte_size: i64,
    mode: String,
}

impl InitialImportWorker {
    /// Creates a worker over process-owned durable dependencies.
    #[must_use]
    pub fn new(
        pool: PgPool,
        blobs: BlobStore,
        registry: Arc<ParserRegistry>,
        limits: Limits,
        platform_users: PlatformUsers,
    ) -> Self {
        Self {
            pool,
            blobs,
            registry,
            limits,
            platform_users,
            max_event_bytes: crate::config::DEFAULT_MAX_EVENT_BYTES,
        }
    }

    /// Sets the largest serialized event envelope this worker enqueues. A fact over it is not
    /// enqueued and the import is reported as partial (XR-021 CONTRACTS.md R2-04).
    #[must_use]
    pub const fn with_max_event_bytes(mut self, max_event_bytes: usize) -> Self {
        self.max_event_bytes = max_event_bytes;
        self
    }

    /// Processes at most one import or one set of late operation correlations.
    ///
    /// # Errors
    ///
    /// Returns [`ReparseError`] when durable evidence, parsing, or persistence fails.
    pub async fn process_pending_once(&self) -> Result<usize, ReparseError> {
        type PendingRow = (
            Uuid,
            Uuid,
            Uuid,
            Option<Uuid>,
            String,
            Vec<u8>,
            i64,
            String,
            String,
        );
        if crate::operation_cancel::settle_next(&self.pool, &self.platform_users).await?
            || crate::operation_cancel::restart_cancelled(&self.pool).await?
        {
            return Ok(1);
        }
        let row: Option<PendingRow> = sqlx::query_as(
            "select r.run_id,e.export_id,e.ai_archive_id,e.account_ref,e.blob_ref,e.archive_hash,
                    e.byte_size,e.acquisition,r.state
             from claude_archive.import_runs r join claude_archive.exports e on e.export_id=r.export_id
             where (r.state in ('received','stored','inspecting','schema_detected','extracting',
                                'staging','validating','reconciling','publishing')
                    and (r.next_attempt_at is null or r.next_attempt_at<=now()))
                or (r.state in ('completed','partial','failed') and exists (
                    select 1 from claude_archive.platform_operation_imports p
                    where p.import_run_id=r.run_id and p.reported_at is null))
             order by coalesce(r.next_attempt_at,r.started_at),r.run_id limit 1",
        )
        .fetch_optional(&self.pool)
        .await?;
        let Some((
            run_id,
            export_id,
            archive_id,
            account_id,
            blob_key,
            hash,
            byte_size,
            mode,
            state,
        )) = row
        else {
            return Ok(0);
        };
        if state == "failed" {
            // A later upload of the same bytes bound its operation to this failed run: it ends
            // `failed` now, with the report the first failure sent (CONTRACTS.md R3-04 rule 2).
            report_failed_operations(&self.pool, run_id).await?;
            return Ok(1);
        }
        if matches!(state.as_str(), "completed" | "partial") {
            let summary = load_summary(&self.pool, run_id).await?;
            enqueue_reports(&self.pool, run_id, archive_id, summary).await?;
            return Ok(1);
        }
        claim_attempt(&self.pool, run_id).await?;
        let imported = match account_id {
            Some(account_id) => {
                self.import(
                    run_id,
                    InitialImportInput {
                        export_id,
                        archive_id,
                        account_id,
                        blob_key,
                        hash,
                        byte_size,
                        mode,
                    },
                )
                .await
            }
            // Nothing imports an organization export yet, and a retry changes nothing about that.
            None => Err(ImportFailure::Prepare(ReparseError::Conflict)),
        };
        match imported {
            Ok(()) => Ok(1),
            Err(ImportFailure::Prepare(error)) if is_permanent_import_error(&error) => {
                mark_permanent_failure(&self.pool, run_id, failure_class(&error)).await?;
                Ok(1)
            }
            Err(ImportFailure::Prepare(error) | ImportFailure::Persist(error)) => {
                tracing::warn!(class = failure_class(&error), run_id = %run_id, "an archive import attempt failed and will be repeated");
                Err(error)
            }
        }
    }

    /// Imports one archive, whichever of the two parsers its structure selects.
    async fn import(&self, run_id: Uuid, input: InitialImportInput) -> Result<(), ImportFailure> {
        let raw = raw_archive(&input).map_err(ImportFailure::Prepare)?;
        let inventory = self.inspect(&raw).await.map_err(ImportFailure::Prepare)?;
        if self
            .names_its_schema(&raw, &inventory)
            .await
            .map_err(ImportFailure::Prepare)?
        {
            let archive_id = input.archive_id;
            let prepared = self
                .prepare_initial_import(input, raw, &inventory)
                .await
                .map_err(ImportFailure::Prepare)?;
            self.persist_initial_import(run_id, archive_id, &prepared)
                .await
                .map_err(ImportFailure::Persist)
        } else {
            self.import_stream(run_id, &input, raw, inventory).await
        }
    }

    /// Checks the structure of the raw archive away from the async threads: it is hashed whole.
    async fn inspect(&self, raw: &BlobRef) -> Result<crate::ArchiveInventory, ReparseError> {
        let (inspector, blobs, raw) = (
            ArchiveInspector::new(&self.limits),
            self.blobs.clone(),
            raw.clone(),
        );
        tokio::task::spawn_blocking(move || inspector.inspect(&blobs, &raw))
            .await
            .map_err(|error| ReparseError::Intake(std::io::Error::other(error).into()))?
            .map_err(ReparseError::from)
    }

    /// Whether the first JSON entry is one object that names its schema, as the synthetic export
    /// does. The provider's own export names none.
    async fn names_its_schema(
        &self,
        raw: &BlobRef,
        inventory: &crate::ArchiveInventory,
    ) -> Result<bool, ReparseError> {
        let (blobs, raw, inventory) = (self.blobs.clone(), raw.clone(), inventory.clone());
        let limit = self.limits.max_record_bytes;
        tokio::task::spawn_blocking(move || {
            crate::claude_export::reader::names_its_schema(&blobs, &raw, &inventory, limit)
        })
        .await
        .map_err(|error| ReparseError::Intake(std::io::Error::other(error).into()))?
        .map_err(ReparseError::from)
    }

    async fn prepare_initial_import(
        &self,
        input: InitialImportInput,
        raw: BlobRef,
        inventory: &crate::ArchiveInventory,
    ) -> Result<PreparedInitialImport, ReparseError> {
        let evidence = read_parser_evidence(&self.blobs.read(&raw)?, inventory)?;
        let schema = serde_json::from_slice::<serde_json::Value>(&evidence)
            .ok()
            .and_then(|value| {
                value
                    .get("schema")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
            })
            .ok_or(ReparseError::Conflict)?;
        let acquisition =
            crate::AcquisitionMode::parse(&input.mode).ok_or(ReparseError::Conflict)?;
        let detected = crate::DetectedSchema::new(acquisition, schema);
        let capabilities = CAPABILITIES;
        let descriptor = self
            .registry
            .select(&detected, &capabilities)
            .map_err(|_| ReparseError::Conflict)?;
        let identity = ParserIdentity::new(descriptor.identifier(), descriptor.version());
        let parser = self
            .registry
            .find_exact(&identity, &detected, &capabilities)
            .ok_or(ReparseError::Conflict)?;
        let parsed = parser.execute(ParserExecutionInput {
            detected_schema: &detected,
            evidence: &evidence,
        })?;
        let artifacts =
            crate::ArtifactReconciler::new(&self.blobs).reconcile(std::slice::from_ref(&parsed))?;
        let ingestor = crate::ProjectKnowledgeIngestor::new(&self.blobs);
        let knowledge_outcomes = parsed
            .project_knowledge_files
            .iter()
            .map(|file| ingestor.ingest(file))
            .collect::<Result<Vec<_>, _>>()
            .map_err(ReparseError::KnowledgeIngest)?;
        let completeness = crate::ArchiveCompletenessReport::from_ingest(
            input.archive_id.to_string(),
            &parsed,
            &knowledge_outcomes,
        );
        let evidence_ref = self
            .blobs
            .store(MediaType::parse("application/json")?, &evidence)?;
        let current = current_projection(&self.pool, input.export_id).await?;
        let report = compare(
            input.archive_id,
            &identity,
            &raw.digest_hex,
            &current,
            &parsed,
        )?;
        Ok(PreparedInitialImport {
            plan: ReparsePlan {
                report,
                tenant_id: input.account_id,
                export_id: input.export_id,
                target: identity,
                raw,
                registry_fingerprint: Vec::new(),
                projection_fingerprint: Vec::new(),
                plan_fingerprint: Vec::new(),
                evidence,
                parsed,
            },
            evidence_ref,
            completeness,
            detected,
            artifacts,
            knowledge_outcomes,
        })
    }

    async fn persist_initial_import(
        &self,
        run_id: Uuid,
        archive_id: Uuid,
        prepared: &PreparedInitialImport,
    ) -> Result<(), ReparseError> {
        let summary = summary_from(&prepared.completeness);
        let warnings = serde_json::to_value(
            prepared
                .completeness
                .warnings
                .iter()
                .map(|warning| &warning.code)
                .collect::<Vec<_>>(),
        )?;
        let counts = prepared.completeness.counts.to_json();
        let status = completeness_status(prepared.completeness.status);
        let terminal_state = if prepared.completeness.status == crate::CompletenessStatus::Complete
        {
            "completed"
        } else {
            "partial"
        };

        let mut tx = self.pool.begin().await?;
        sqlx::query("select pg_advisory_xact_lock(hashtextextended($1,0))")
            .bind(prepared.plan.tenant_id.to_string())
            .execute(&mut *tx)
            .await?;
        let current_state: String = sqlx::query_scalar(
            "select state from claude_archive.import_runs where run_id=$1 for update",
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?;
        if matches!(
            current_state.as_str(),
            "completed" | "partial" | "failed" | "cancelled"
        ) {
            tx.rollback().await?;
            return Ok(());
        }
        register_blobs(&mut tx, &self.blobs, prepared).await?;
        sqlx::query("insert into claude_archive.extracted_artifacts (extracted_artifact_id,export_id,artifact_index,artifact_kind,blob_ref,content_hash,byte_size) values ($1,$2,0,'entry',$3,$4,$5) on conflict (export_id,artifact_index) do nothing")
            .bind(Uuid::now_v7()).bind(prepared.plan.export_id).bind(format!("sha256/{}",prepared.evidence_ref.digest_hex))
            .bind(decode_hex(&prepared.evidence_ref.digest_hex).ok_or(ReparseError::Conflict)?)
            .bind(i64::try_from(prepared.evidence_ref.length_bytes).map_err(|_| ReparseError::Conflict)?).execute(&mut *tx).await?;
        persist_initial_projection(&mut tx, &prepared.plan, &prepared.knowledge_outcomes).await?;
        persist_artifacts(&mut tx, &prepared.plan, &prepared.artifacts).await?;
        sqlx::query("insert into claude_archive.completeness_reports (report_id,run_id,status,discovered_counts,missing_assets,unknown_variants,warnings) values ($1,$2,$3,$4,$5,$6,$7) on conflict (run_id) do nothing")
            .bind(Uuid::now_v7()).bind(run_id).bind(status).bind(&counts)
            .bind(i32::try_from(prepared.completeness.counts.missing_knowledge_files).unwrap_or(i32::MAX))
            .bind(i32::try_from(prepared.completeness.counts.unknown_variants).unwrap_or(i32::MAX))
            .bind(&warnings).execute(&mut *tx).await?;
        sqlx::query("update claude_archive.exports set detected_schema=$2,parser_version=$3 where export_id=$1")
            .bind(prepared.plan.export_id).bind(prepared.detected.identifier()).bind(prepared.plan.target.version()).execute(&mut *tx).await?;
        sqlx::query("update claude_archive.import_runs set state=$2,warnings=$3,finished_at=now() where run_id=$1")
            .bind(run_id).bind(terminal_state).bind(warnings).execute(&mut *tx).await?;
        let omitted = ImportProjection {
            users: &self.platform_users,
            account_id: prepared.plan.tenant_id,
            export_id: prepared.plan.export_id,
            archive_id,
            raw: &prepared.plan.raw,
            parser: &prepared.plan.target,
            report: ReportView {
                status: status.to_owned(),
                counts,
                warnings: prepared
                    .completeness
                    .warnings
                    .iter()
                    .map(|warning| warning.code.clone())
                    .collect(),
            },
            head_always: true,
            max_event_bytes: self.max_event_bytes,
        }
        .publish(&mut tx)
        .await?;
        if self
            .commit_or_stop(
                tx,
                run_id,
                (prepared.plan.tenant_id, archive_id),
                summary.with_omitted(omitted),
            )
            .await?
        {
            let mut stored: std::collections::BTreeSet<String> =
                referenced_blobs(&prepared.artifacts, &prepared.knowledge_outcomes)
                    .into_iter()
                    .map(|blob| blob.digest_hex.clone())
                    .collect();
            stored.insert(prepared.evidence_ref.digest_hex.clone());
            self.discard(stored).await?;
        }
        Ok(())
    }
}

impl InitialImportWorker {
    /// Reports and commits a finished import, or rolls it back when its last operation was cancelled
    /// meanwhile. Returns whether it was rolled back.
    ///
    /// The operations are locked before the check. A cancel that comes later waits for that lock
    /// and then finds its operation reported, so none is lost between the check and the commit.
    async fn commit_or_stop(
        &self,
        mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
        run_id: Uuid,
        (account_id, archive_id): (Uuid, Uuid),
        summary: ImportSummary,
    ) -> Result<bool, ReparseError> {
        let operations = lock_unreported(&mut tx, run_id).await?;
        // The reports mark the operations, and the check reads only unmarked ones.
        if self.is_abandoned(&mut tx, run_id, account_id).await? {
            tx.rollback().await?;
            return Ok(true);
        }
        report_operations(&mut tx, &operations, archive_id, summary).await?;
        tx.commit().await?;
        Ok(false)
    }

    async fn is_abandoned(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        run_id: Uuid,
        account_id: Uuid,
    ) -> Result<bool, sqlx::Error> {
        let owner = self.platform_users.tenant_ref_of(account_id);
        crate::operation_cancel::is_abandoned(tx, run_id, owner.as_deref()).await
    }

    /// Erases what a stopped import stored, unless a row names it, and ends the cancelled run.
    async fn discard(
        &self,
        stored: std::collections::BTreeSet<String>,
    ) -> Result<(), ReparseError> {
        crate::blob_protocol::erase_unreferenced(&self.pool, &self.blobs, stored).await?;
        while crate::operation_cancel::settle_next(&self.pool, &self.platform_users).await? {}
        tracing::info!("a cancelled import was stopped");
        Ok(())
    }
}

/// Which half of an import failed. A failure to persist is always worth another attempt.
#[derive(Debug)]
enum ImportFailure {
    Prepare(ReparseError),
    Persist(ReparseError),
}

/// Counts an attempt before it starts and moves the run behind the others: at once for the first
/// attempt, then 5 seconds later and twice as long each time, up to 5 minutes. It is written first
/// so that an archive which ends the process does not come first again after the restart.
async fn claim_attempt(pool: &PgPool, run_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query(
        "update claude_archive.import_runs
         set attempt_count = attempt_count + 1,
             next_attempt_at = now() + case when attempt_count = 0 then interval '0'
                 else least(interval '5 seconds' * power(2, least(attempt_count, 10) - 1),
                            interval '5 minutes') end
         where run_id = $1",
    )
    .bind(run_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// The reference of the stored raw archive.
fn raw_archive(input: &InitialImportInput) -> Result<BlobRef, ReparseError> {
    let digest = encode_hex(&input.hash);
    if input.blob_key != format!("sha256/{digest}") || input.byte_size < 0 {
        return Err(ReparseError::Conflict);
    }
    Ok(BlobRef {
        owner_service: crate::blob_store::OWNER_SERVICE.to_owned(),
        algorithm: DigestAlgorithm::Sha256,
        digest_hex: digest,
        media_type: MediaType::parse("application/zip")?,
        length_bytes: u64::try_from(input.byte_size).map_err(|_| ReparseError::Conflict)?,
    })
}

const fn is_permanent_import_error(error: &ReparseError) -> bool {
    matches!(
        error,
        ReparseError::Conflict
            | ReparseError::Intake(_)
            | ReparseError::Parser(_)
            | ReparseError::Encode(_)
            | ReparseError::Artifact(
                crate::ArtifactReconciliationError::IdentityConflict { .. }
                    | crate::ArtifactReconciliationError::VersionConflict { .. }
                    | crate::ArtifactReconciliationError::MissingPredecessor { .. }
                    | crate::ArtifactReconciliationError::VersionCycle { .. },
            )
            | ReparseError::Blob(
                crate::StoreError::Collision { .. }
                    | crate::StoreError::Mismatch { .. }
                    | crate::StoreError::Missing { .. }
                    | crate::StoreError::InvalidMediaType
                    | crate::StoreError::InvalidIdentity
                    | crate::StoreError::LimitExceeded { .. }
                    | crate::StoreError::EmptyInput
                    | crate::StoreError::DeclaredIdentityMismatch
            )
    )
}

/// The closed class a permanently failed import is logged under; never a path, name or content.
const fn failure_class(error: &ReparseError) -> &'static str {
    match error {
        ReparseError::Intake(_) => "archive_invalid",
        ReparseError::Parser(_) => "parse_failed",
        ReparseError::Conflict => "reparse_conflict",
        ReparseError::Encode(_) => "encode_failed",
        ReparseError::Artifact(_) => "artifact_conflict",
        ReparseError::Blob(_) => "blob_invalid",
        _ => "import_failed",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_store_failure_while_ingesting_a_knowledge_file_is_never_permanent() {
        // CONTRACTS.md R4-02 rule 1: nothing references the blob yet, so the next pass ingests
        // again, whatever the class of the store error.
        for error in [
            crate::StoreError::Io(std::io::Error::other("the disk is full")),
            crate::StoreError::Unavailable,
            crate::StoreError::Collision {
                digest_hex: "0".repeat(64),
            },
            crate::StoreError::Missing {
                digest_hex: "0".repeat(64),
            },
        ] {
            assert!(
                !is_permanent_import_error(&ReparseError::KnowledgeIngest(error)),
                "a knowledge-file ingest failure is retried, never a permanent import failure"
            );
        }
        assert!(
            is_permanent_import_error(&ReparseError::Blob(crate::StoreError::Collision {
                digest_hex: "0".repeat(64),
            })),
            "the same class of error elsewhere in the import stays permanent"
        );
    }
}
