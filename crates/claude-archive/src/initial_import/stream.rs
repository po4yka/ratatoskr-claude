//! The import of an export that is read one record at a time.
//!
//! Everything goes into one transaction, so the rows, the completeness report and the facts of an
//! import appear together or not at all. Each record has its own savepoint: a record that the
//! database refuses is counted as unreadable and the next one is stored.

use std::collections::BTreeSet;

use sqlx::{Acquire as _, Postgres, Transaction};
use uuid::Uuid;

use super::report::{record_outcome, summary_from};
use super::{ExportRecord, ImportFailure, InitialImportInput, InitialImportWorker, Selected};
use super::{is_permanent_import_error, record_evidence};
use crate::claude_export::reader::{ExportStream, Item};
use crate::claude_export::{Fragment, ListedPart, SCHEMA_IDENTIFIER};
use crate::completeness::{add_counts, status_for, warnings_for};
use crate::contract_projection::ImportProjection;
use crate::import_artifacts::{persist_artifacts, referenced_blobs, staged_bytes};
use crate::initial_projection::persist_initial_projection;
use crate::reparse::{REPARSE_CAPABILITIES, ReparseError, decode_hex, read_parser_evidence};
use crate::{
    ArchiveCompletenessReport, ArchiveInventory, BlobRef, CompletenessCounts, CompletenessWarning,
    DetectedSchema, MediaType, ParserExecutionInput, ParserIdentity,
};

/// What the records of one import added up to.
#[derive(Debug, Default)]
pub(crate) struct Tally {
    counts: CompletenessCounts,
    /// The codes of the knowledge files, each once.
    warnings: Vec<CompletenessWarning>,
    pub(crate) unconfirmed_parts: Vec<String>,
    /// The digests of every blob the import stored or found.
    pub(crate) stored: BTreeSet<String>,
    /// The digests of the blobs that a row named before this import, or that a refused record left.
    pub(crate) released: BTreeSet<String>,
}

impl Tally {
    fn add(&mut self, report: ArchiveCompletenessReport) {
        add_counts(&mut self.counts, &report.counts);
        for warning in report.warnings {
            if !self.warnings.contains(&warning) {
                self.warnings.push(warning);
            }
        }
    }

    /// The completeness report of the whole archive.
    pub(crate) fn report(&self, archive_id: Uuid) -> ArchiveCompletenessReport {
        let mut warnings = self.warnings.clone();
        for warning in warnings_for(&self.counts) {
            if !warnings.contains(&warning) {
                warnings.push(warning);
            }
        }
        ArchiveCompletenessReport {
            archive_identity: archive_id.to_string(),
            status: status_for(&self.counts),
            counts: self.counts.clone(),
            warnings,
        }
    }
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
        let owner = (input.account_id, input.export_id);
        let mut stream = self.open_stream(&raw, inventory);
        let persist = |error: sqlx::Error| ImportFailure::Persist(error.into());
        let mut tx = self.pool.begin().await.map_err(persist)?;
        if !lock_run(&mut tx, input.account_id, run_id)
            .await
            .map_err(persist)?
        {
            return Ok(());
        }
        let mut tally = Tally::default();
        loop {
            if self
                .is_abandoned(&mut tx, run_id, input.account_id)
                .await
                .map_err(persist)?
            {
                tx.rollback().await.map_err(persist)?;
                return self
                    .discard(tally.stored)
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
            self.store_item(&mut tx, owner, item, &mut tally)
                .await
                .map_err(ImportFailure::Persist)?;
        }
        if !stream.recognized() {
            return Err(ImportFailure::Prepare(ReparseError::Conflict));
        }
        self.finish(tx, run_id, input, (&raw, &target), tally)
            .await
            .map_err(ImportFailure::Persist)
    }

    fn open_stream(&self, raw: &BlobRef, inventory: ArchiveInventory) -> ExportStream {
        ExportStream::open(
            self.blobs.clone(),
            raw.clone(),
            inventory,
            self.limits.max_record_bytes,
        )
    }

    /// Stores what the target parser of a reparse reads from the archive, as an import does. The
    /// caller holds the tenant lock and the shared erasure gate.
    pub(crate) async fn store_again(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        selected: &Selected,
        inventory: ArchiveInventory,
        tally: &mut Tally,
    ) -> Result<(), ReparseError> {
        let owner = (selected.account_id, selected.export_id);
        let Some(parser) =
            self.registry
                .find_exact(&selected.target, &selected.detected, &REPARSE_CAPABILITIES)
        else {
            // The parser that reads one record after the other has no executor.
            if selected.detected.identifier() != SCHEMA_IDENTIFIER {
                return Err(ReparseError::Conflict);
            }
            let mut stream = self.open_stream(&selected.raw, inventory);
            while let Some(item) = stream.next().await? {
                self.store_item(tx, owner, item, tally).await?;
            }
            return stream
                .recognized()
                .then_some(())
                .ok_or(ReparseError::Conflict);
        };
        let evidence = read_parser_evidence(&self.blobs.read(&selected.raw)?, &inventory)?;
        let parsed = parser.execute(ParserExecutionInput {
            detected_schema: &selected.detected,
            evidence: &evidence,
        })?;
        if parsed.parser.parser_identifier != selected.target.identifier()
            || parsed.parser.parser_version != selected.target.version()
        {
            return Err(ReparseError::Conflict);
        }
        let blob = self
            .blobs
            .store(MediaType::parse("application/json")?, &evidence)?;
        tally.stored.insert(blob.digest_hex.clone());
        crate::blob_protocol::confirm(&self.blobs, &[&blob], &[evidence.as_slice()])?;
        record_evidence(tx, selected.export_id, &blob).await?;
        let record = ExportRecord {
            account_id: selected.account_id,
            export_id: selected.export_id,
            parsed,
        };
        let Tally {
            stored, released, ..
        } = tally;
        let report = self.store_parsed(tx, &record, stored, released).await?;
        tally.add(report);
        Ok(())
    }

    async fn store_item(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        owner: (Uuid, Uuid),
        item: Item,
        tally: &mut Tally,
    ) -> Result<(), ReparseError> {
        match item {
            Item::Manifest(parts) => Ok(self.confirm_parts(tx, owner.0, parts, tally).await?),
            Item::Fragment(fragment) => self.store_record(tx, owner, *fragment, tally).await,
        }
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
        (account_id, export_id): (Uuid, Uuid),
        fragment: Fragment,
        tally: &mut Tally,
    ) -> Result<(), ReparseError> {
        let Fragment { parsed, findings } = fragment;
        let record = ExportRecord {
            account_id,
            export_id,
            parsed,
        };
        let (mut stored, mut released) = (BTreeSet::new(), BTreeSet::new());
        let mut savepoint = tx.begin().await?;
        let result = self
            .store_parsed(&mut savepoint, &record, &mut stored, &mut released)
            .await;
        tally.stored.extend(stored.iter().cloned());
        match result {
            Ok(report) => {
                savepoint.commit().await?;
                tally.released.append(&mut released);
                add_counts(&mut tally.counts, &findings);
                tally.add(report);
            }
            Err(error) if is_record_error(&error) => {
                savepoint.rollback().await?;
                tally.released.append(&mut stored);
                tally.counts.unreadable_records += 1;
                tracing::warn!(
                    class = "record_refused",
                    "a record of an export could not be stored"
                );
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    /// Stores everything that `record` holds. `stored` gets the digest of each blob it stored or
    /// found, and `released` of each that a row named before.
    async fn store_parsed(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        record: &ExportRecord,
        stored: &mut BTreeSet<String>,
        released: &mut BTreeSet<String>,
    ) -> Result<ArchiveCompletenessReport, ReparseError> {
        let mut artifacts = crate::ArtifactReconciler::new(&self.blobs)
            .reconcile(std::slice::from_ref(&record.parsed))?;
        for artifact in &mut artifacts {
            // The reconciler sorts by id and lineage. Here the order of the export is known.
            if let Some(source) = record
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
        let outcomes = record
            .parsed
            .project_knowledge_files
            .iter()
            .map(|file| ingestor.ingest(file))
            .collect::<Result<Vec<_>, _>>()
            .map_err(ReparseError::KnowledgeIngest)?;
        let references = referenced_blobs(&artifacts, &outcomes);
        stored.extend(references.iter().map(|blob| blob.digest_hex.clone()));
        crate::blob_protocol::confirm(&self.blobs, &references, &staged_bytes(&record.parsed))?;
        let conversations = persist_initial_projection(tx, record, &outcomes, released).await?;
        persist_artifacts(tx, record, &artifacts, &conversations, released).await?;
        Ok(ArchiveCompletenessReport::from_ingest(
            String::new(),
            &record.parsed,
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
        (raw, target): (&BlobRef, &ParserIdentity),
        tally: Tally,
    ) -> Result<(), ReparseError> {
        let report = tally.report(input.archive_id);
        let view = record_outcome(
            &mut tx,
            (run_id, input.export_id),
            (SCHEMA_IDENTIFIER, target.version()),
            &report,
            &tally.unconfirmed_parts,
        )
        .await?;
        let omitted = ImportProjection {
            users: &self.platform_users,
            account_id: input.account_id,
            export_id: input.export_id,
            archive_id: input.archive_id,
            raw,
            parser: target,
            report: view,
            head_always: true,
            max_event_bytes: self.max_event_bytes,
        }
        .publish(&mut tx)
        .await?;
        if self
            .commit_or_stop(
                tx,
                run_id,
                (input.account_id, input.archive_id),
                summary_from(&report).with_omitted(omitted),
            )
            .await?
        {
            self.discard(tally.stored).await
        } else {
            crate::blob_protocol::erase_released(&self.pool, &self.blobs, tally.released).await;
            Ok(())
        }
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
