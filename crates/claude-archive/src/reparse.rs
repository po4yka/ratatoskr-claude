//! Verified deterministic replay of preserved raw Claude archives.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io::Read as _;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use crate::contract_projection::ImportProjection;
use crate::conversation_messages::{persist_messages, record_revision, stored_messages};
use crate::entity_versions::{self, Standing, conversation_digest};
use crate::initial_import::{
    ExportRecord, InitialImportWorker, Tally, completeness_status, record_outcome,
};
use crate::parser_registry::compare_versions;
use crate::provider_time::provider_instant_text;
use crate::{
    ArchiveError, ArchiveInventory, BlobRef, BlobStore, CompletenessStatus, CompletenessWarning,
    DetectedSchema, DigestAlgorithm, Limits, MediaType, ParserCapability, ParserExecutionError,
    ParserIdentity, ParserRegistry, PlatformUsers, StoreError,
};

type Tx<'a> = sqlx::Transaction<'a, sqlx::Postgres>;

/// What a parser must read for a reparse.
pub(crate) const REPARSE_CAPABILITIES: [ParserCapability; 1] = [ParserCapability::Conversations];

/// The warning for a subject that an earlier parser read and the target parser does not.
const COVERAGE_OMISSION: &str = "coverage_omission";

/// Classification of one normalized subject comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReparseChangeKind {
    /// Newly evidenced subject.
    Added,
    /// Existing subject changed.
    Changed,
    /// Existing subject is equivalent.
    Unchanged,
    /// Existing subject was omitted and remains retained.
    ProposedRemoval,
}

impl ReparseChangeKind {
    const fn is_new(self) -> bool {
        matches!(self, Self::Added | Self::Changed)
    }
}

/// One deterministic subject comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReparseChange {
    /// Normalized subject class.
    pub subject_kind: String,
    /// Stable provider identity.
    pub subject_id: String,
    /// Comparison result.
    pub kind: ReparseChangeKind,
}

/// Content-free coverage warning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReparseWarning {
    /// Stable warning code.
    pub code: String,
    /// Related provider identity when available.
    pub subject_id: Option<String>,
}

/// Stable report shared by dry-run and apply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReparseReport {
    /// Selected archive identity.
    pub archive_id: Uuid,
    /// Exact target parser.
    pub target_parser: String,
    /// Immutable raw digest.
    pub raw_digest: String,
    /// Sorted comparisons.
    pub changes: Vec<ReparseChange>,
    /// Sorted warnings.
    pub warnings: Vec<ReparseWarning>,
    /// Sorted proposed downstream subjects.
    pub event_subjects: Vec<String>,
    /// Conservative completeness class.
    pub completeness: String,
}

/// What a reparse would do, bound to what the archive shows now.
#[derive(Debug, Clone)]
pub struct ReparsePlan {
    /// Operator-visible report.
    pub report: ReparseReport,
    tenant_id: Uuid,
    target: ParserIdentity,
    projection_fingerprint: Vec<u8>,
}

/// One archive and the newer parser that reads it.
#[derive(Debug)]
pub(crate) struct Selected {
    pub(crate) account_id: Uuid,
    pub(crate) archive_id: Uuid,
    pub(crate) export_id: Uuid,
    pub(crate) raw: BlobRef,
    pub(crate) detected: DetectedSchema,
    pub(crate) target: ParserIdentity,
    /// The parser that read the archive last.
    recorded_version: String,
}

/// One subject that an export presented, by its kind and its id here.
#[derive(Debug)]
struct Observed {
    external_id: String,
    /// The digest of the version that the export presented; for a document, of its row.
    digest: Option<String>,
    /// Whether this transaction read it.
    read_now: bool,
}

type Observations = BTreeMap<(String, Uuid), Observed>;

type ExportReplayRow = (Uuid, String, Vec<u8>, i64, String, String, String);

/// Reparse failure without private content.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ReparseError {
    /// Selected input is unavailable, stale, or incompatible.
    #[error("reparse input is unavailable or incompatible")]
    Conflict,
    /// Owned persistence failed.
    #[error("reparse persistence failed")]
    Store(#[from] sqlx::Error),
    /// Raw evidence failed integrity or hostile inspection.
    #[error("reparse raw evidence failed inspection")]
    Intake(#[from] ArchiveError),
    /// Blob storage failed.
    #[error("reparse blob operation failed")]
    Blob(#[from] StoreError),
    /// The blob store failed while a knowledge file was ingested. Retryable: nothing references
    /// the blob yet, so the next pass ingests the file again (XR-021 CONTRACTS.md R4-02 rule 1).
    #[error("knowledge file ingest failed")]
    KnowledgeIngest(#[source] StoreError),
    /// The exact compiled parser failed.
    #[error("reparse parser execution failed")]
    Parser(#[from] ParserExecutionError),
    /// Stable report encoding failed.
    #[error("reparse report encoding failed")]
    Encode(#[from] serde_json::Error),
    /// Artifact reconciliation refused the observed evidence.
    #[error("reparse artifact reconciliation failed")]
    Artifact(#[from] crate::ArtifactReconciliationError),
    /// An archive fact could not be built or enqueued.
    #[error("reparse archive fact could not be recorded")]
    Event(#[from] crate::ArchiveEventError),
    /// A blob the rows are about to reference could not be registered. Retryable: an erasure may
    /// have removed it, and the next pass stores it again.
    #[error("reparse blob registration failed")]
    Registration(#[from] crate::BlobRegistrationError),
}

/// Plans and applies exact parser replay.
#[derive(Debug, Clone)]
pub struct ReparseEngine {
    worker: InitialImportWorker,
}

impl ReparseEngine {
    /// Creates a reparse engine.
    #[must_use]
    pub fn new(
        pool: PgPool,
        blobs: BlobStore,
        registry: Arc<ParserRegistry>,
        limits: Limits,
        platform_users: PlatformUsers,
    ) -> Self {
        Self {
            worker: InitialImportWorker::new(pool, blobs, registry, limits, platform_users),
        }
    }

    /// Sets the largest serialized event envelope this engine enqueues. A fact over it is not
    /// enqueued (XR-021 CONTRACTS.md R2-04).
    #[must_use]
    pub const fn with_max_event_bytes(mut self, max_event_bytes: usize) -> Self {
        self.worker.max_event_bytes = max_event_bytes;
        self
    }

    /// Does the whole reparse in a transaction that is rolled back, and reports what it did.
    ///
    /// # Errors
    /// Returns [`ReparseError`] for unavailable or invalid evidence.
    pub async fn plan(
        &self,
        tenant_id: Uuid,
        archive_id: Uuid,
        target: ParserIdentity,
    ) -> Result<ReparsePlan, ReparseError> {
        let (report, projection_fingerprint) =
            self.run((tenant_id, archive_id), &target, None).await?;
        Ok(ReparsePlan {
            report,
            tenant_id,
            target,
            projection_fingerprint,
        })
    }

    /// Applies an unchanged plan atomically, or returns the report of the first apply.
    ///
    /// # Errors
    /// Returns [`ReparseError`] when the archive shows something else than at the time of the plan,
    /// or persistence fails.
    pub async fn apply(&self, plan: &ReparsePlan) -> Result<ReparseReport, ReparseError> {
        let archive = (plan.tenant_id, plan.report.archive_id);
        let planned = Some(plan.projection_fingerprint.as_slice());
        Ok(self.run(archive, &plan.target, planned).await?.0)
    }

    /// Reads the archive again and stores what the target parser reads. It commits only when the
    /// export still shows what `planned` is the fingerprint of. Returns the report and the
    /// fingerprint of what the export showed before.
    async fn run(
        &self,
        (tenant_id, archive_id): (Uuid, Uuid),
        target: &ParserIdentity,
        planned: Option<&[u8]>,
    ) -> Result<(ReparseReport, Vec<u8>), ReparseError> {
        let selected = self.select((tenant_id, archive_id), target).await?;
        if selected.recorded_version == target.version() {
            // The archive was read with this parser: by a reparse, whose report is the answer.
            let report = prior_report(self.pool(), &selected).await?;
            return Ok((report.ok_or(ReparseError::Conflict)?, Vec::new()));
        }
        if compare_versions(target.version(), &selected.recorded_version).is_le() {
            return Err(ReparseError::Conflict);
        }
        let inventory = self.worker.inspect(&selected.raw).await?;
        let mut tally = Tally::default();
        let mut tx = self.pool().begin().await?;
        let result = self
            .store(&mut tx, &selected, inventory, planned, &mut tally)
            .await;
        // A blob that a stopped reparse stored has no row, and neither has a text that a newer
        // reading replaced.
        let blobs = &self.worker.blobs;
        if result.is_ok() && planned.is_some() {
            tx.commit().await?;
            crate::blob_protocol::erase_released(self.pool(), blobs, tally.released).await;
        } else {
            tx.rollback().await?;
            crate::blob_protocol::erase_unreferenced(self.pool(), blobs, tally.stored).await?;
        }
        result
    }

    async fn select(
        &self,
        (tenant_id, archive_id): (Uuid, Uuid),
        target: &ParserIdentity,
    ) -> Result<Selected, ReparseError> {
        let row: Option<ExportReplayRow> = sqlx::query_as(
            "select export_id,blob_ref,archive_hash,byte_size,acquisition,coalesce(detected_schema,''),coalesce(parser_version,'') from claude_archive.exports where ai_archive_id=$1 and (account_ref=$2 or organization_ref=$2)")
            .bind(archive_id).bind(tenant_id).fetch_optional(self.pool()).await?;
        let Some((export_id, blob_key, raw_hash, byte_size, acquisition, schema, recorded_version)) =
            row
        else {
            return Err(ReparseError::Conflict);
        };
        let detected = DetectedSchema::new(
            crate::AcquisitionMode::parse(&acquisition).ok_or(ReparseError::Conflict)?,
            schema,
        );
        if recorded_version.is_empty()
            || !self
                .worker
                .registry
                .compatible_versions(&detected, &REPARSE_CAPABILITIES)
                .contains(target)
        {
            return Err(ReparseError::Conflict);
        }
        let digest = encode_hex(&raw_hash);
        if blob_key != format!("sha256/{digest}") {
            return Err(ReparseError::Conflict);
        }
        Ok(Selected {
            account_id: tenant_id,
            archive_id,
            export_id,
            raw: BlobRef {
                owner_service: crate::blob_store::OWNER_SERVICE.to_owned(),
                algorithm: DigestAlgorithm::Sha256,
                digest_hex: digest,
                media_type: MediaType::parse("application/zip")?,
                length_bytes: u64::try_from(byte_size).map_err(|_| ReparseError::Conflict)?,
            },
            detected,
            target: target.clone(),
            recorded_version,
        })
    }

    /// Stores what the target parser reads, the report and the facts.
    async fn store(
        &self,
        tx: &mut Tx<'_>,
        selected: &Selected,
        inventory: ArchiveInventory,
        planned: Option<&[u8]>,
        tally: &mut Tally,
    ) -> Result<(ReparseReport, Vec<u8>), ReparseError> {
        sqlx::query("select pg_advisory_xact_lock(hashtextextended($1,0))")
            .bind(selected.account_id.to_string())
            .execute(&mut **tx)
            .await?;
        crate::blob_protocol::share_erasure_gate(tx).await?;
        // The archive was selected before the lock.
        let recorded: Option<String> = sqlx::query_scalar(
            "select parser_version from claude_archive.exports where export_id=$1",
        )
        .bind(selected.export_id)
        .fetch_optional(&mut **tx)
        .await?
        .flatten();
        let before = observations(tx, selected.export_id).await?;
        let fingerprint = digest_json(
            &before
                .iter()
                .map(|(subject, observed)| (subject, &observed.digest))
                .collect::<Vec<_>>(),
        )?;
        if privacy_blocked(tx, selected.account_id).await?
            || recorded.as_ref() != Some(&selected.recorded_version)
            || planned.is_some_and(|planned| planned != fingerprint)
        {
            return Err(ReparseError::Conflict);
        }
        self.worker
            .store_again(tx, selected, inventory, tally)
            .await?;
        let after = observations(tx, selected.export_id).await?;
        let mut completeness = tally.report(selected.archive_id);
        let mut report = compare(selected, &before, &after);
        if !report.warnings.is_empty() {
            // An earlier parser read something that this one does not.
            completeness.warnings.push(CompletenessWarning {
                code: COVERAGE_OMISSION.to_owned(),
            });
            if completeness.status == CompletenessStatus::Complete {
                completeness.status = CompletenessStatus::StructurallyPartial;
            }
        }
        completeness_status(completeness.status).clone_into(&mut report.completeness);
        let run_id = Uuid::now_v7();
        sqlx::query("insert into claude_archive.import_runs (run_id,export_id,state) values ($1,$2,'publishing')")
            .bind(run_id).bind(selected.export_id).execute(&mut **tx).await?;
        let view = record_outcome(
            tx,
            (run_id, selected.export_id),
            (selected.detected.identifier(), selected.target.version()),
            &completeness,
            &tally.unconfirmed_parts,
        )
        .await?;
        if planned.is_some() {
            self.record_run(tx, selected, &report, &fingerprint).await?;
            ImportProjection {
                users: &self.worker.platform_users,
                account_id: selected.account_id,
                export_id: selected.export_id,
                archive_id: selected.archive_id,
                raw: &selected.raw,
                parser: &selected.target,
                report: view,
                head_always: false,
                max_event_bytes: self.worker.max_event_bytes,
            }
            .publish(tx)
            .await?;
        }
        Ok((report, fingerprint))
    }

    async fn record_run(
        &self,
        tx: &mut Tx<'_>,
        selected: &Selected,
        report: &ReparseReport,
        projection_fingerprint: &[u8],
    ) -> Result<(), ReparseError> {
        let registry_fingerprint = digest_json(
            &self
                .worker
                .registry
                .compatible_versions(&selected.detected, &REPARSE_CAPABILITIES)
                .iter()
                .map(|id| format!("{}@{}", id.identifier(), id.version()))
                .collect::<Vec<_>>(),
        )?;
        let changed = report.changes.iter().any(|change| change.kind.is_new());
        sqlx::query("insert into claude_archive.reparse_runs (reparse_run_id,tenant_ref,export_id,parser_name,parser_version,raw_fingerprint,registry_fingerprint,projection_fingerprint,plan_fingerprint,dry_run,state,report,correlation_id,completed_at) values ($1,$2,$3,$4,$5,$6,$7,$8,$9,false,$10,$11,$12,now())")
            .bind(Uuid::now_v7()).bind(selected.account_id.to_string()).bind(selected.export_id)
            .bind(selected.target.identifier()).bind(selected.target.version())
            .bind(decode_hex(&selected.raw.digest_hex).ok_or(ReparseError::Conflict)?)
            .bind(registry_fingerprint).bind(projection_fingerprint).bind(digest_json(report)?)
            .bind(if changed { "applied" } else { "unchanged" }).bind(serde_json::to_value(report)?)
            .bind(format!("reparse:{}", selected.archive_id)).execute(&mut **tx).await?;
        Ok(())
    }

    /// Returns the owned pool for migration orchestration.
    #[must_use]
    pub const fn pool(&self) -> &PgPool {
        &self.worker.pool
    }
}

/// Whether an unfinished deletion holds this account. A deletion is recorded under the account
/// reference its caller supplied, which is the archive account id (XR-021 CONTRACTS.md R5-06).
async fn privacy_blocked(tx: &mut Tx<'_>, tenant_id: Uuid) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("select exists(select 1 from claude_archive.privacy_deletion_requests where tenant_ref=$1 and state<>'completed')")
        .bind(tenant_id.to_string()).fetch_one(&mut **tx).await
}

pub(crate) fn read_parser_evidence(
    raw: &[u8],
    inventory: &crate::ArchiveInventory,
) -> Result<Vec<u8>, ReparseError> {
    let selected = inventory
        .entries()
        .iter()
        .find(|entry| {
            std::path::Path::new(entry.path())
                .extension()
                .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
        })
        .ok_or(ReparseError::Conflict)?;
    let mut zip =
        zip::ZipArchive::new(std::io::Cursor::new(raw)).map_err(|_| ArchiveError::InvalidZip)?;
    let mut entry = zip
        .by_name(selected.path())
        .map_err(|_| ArchiveError::InvalidZip)?;
    let mut evidence = Vec::new();
    entry.read_to_end(&mut evidence).map_err(ArchiveError::Io)?;
    Ok(evidence)
}

/// What the export presented until now, except the messages, parts and Artifact versions, whose
/// digest is part of that of their conversation or Artifact.
async fn observations(tx: &mut Tx<'_>, export_id: Uuid) -> Result<Observations, sqlx::Error> {
    let rows: Vec<(String, Uuid, String, Option<String>, bool)> = sqlx::query_as(
        "select o.subject_kind, o.subject_id, s.external_id, coalesce(o.content_digest, s.digest),
                o.observed_at = now()
         from (select 'project' as kind, project_id as id, external_project_id as external_id,
                      null as digest
               from claude_archive.projects
               union all
               select 'project_source', s.source_id,
                      p.external_project_id || '/' || s.external_source_id,
                      md5(jsonb_build_array(s.title, s.mime_type, s.byte_size, s.blob_ref,
                                            s.locally_backed_up)::text)
               from claude_archive.project_sources s join claude_archive.projects p using (project_id)
               union all
               select 'conversation', conversation_id, external_conversation_id, null
               from claude_archive.conversations
               union all
               select 'artifact', artifact_id, external_artifact_id, null
               from claude_archive.artifacts) s
         join claude_archive.export_observations o
           on o.subject_kind = s.kind and o.subject_id = s.id
         where o.export_id = $1",
    )
    .bind(export_id)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(kind, id, external_id, digest, read_now)| {
            (
                (kind, id),
                Observed {
                    external_id,
                    digest,
                    read_now,
                },
            )
        })
        .collect())
}

/// Names what the new reading of an export added, changed and no longer has.
fn compare(selected: &Selected, before: &Observations, after: &Observations) -> ReparseReport {
    let mut changes = Vec::new();
    let mut warnings = Vec::new();
    let mut event_subjects = BTreeSet::new();
    for ((subject_kind, id), now) in after {
        let kind = match before.get(&(subject_kind.clone(), *id)) {
            _ if !now.read_now => ReparseChangeKind::ProposedRemoval,
            None => ReparseChangeKind::Added,
            Some(old) if old.digest.is_some() && old.digest == now.digest => {
                ReparseChangeKind::Unchanged
            }
            Some(_) => ReparseChangeKind::Changed,
        };
        if kind == ReparseChangeKind::ProposedRemoval {
            warnings.push(ReparseWarning {
                code: COVERAGE_OMISSION.to_owned(),
                subject_id: Some(now.external_id.clone()),
            });
        }
        if kind.is_new() {
            // A document is announced with its project.
            event_subjects.insert(match now.external_id.split_once('/') {
                Some((project, _)) if subject_kind == "project_source" => {
                    format!("project:{project}")
                }
                _ => format!("{subject_kind}:{}", now.external_id),
            });
        }
        changes.push(ReparseChange {
            subject_kind: subject_kind.clone(),
            subject_id: now.external_id.clone(),
            kind,
        });
    }
    changes.sort_by(|a, b| {
        (&a.subject_kind, &a.subject_id, a.kind).cmp(&(&b.subject_kind, &b.subject_id, b.kind))
    });
    warnings.sort_by(|a, b| (&a.code, &a.subject_id).cmp(&(&b.code, &b.subject_id)));
    ReparseReport {
        archive_id: selected.archive_id,
        target_parser: format!(
            "{}@{}",
            selected.target.identifier(),
            selected.target.version()
        ),
        raw_digest: selected.raw.digest_hex.clone(),
        changes,
        warnings,
        event_subjects: event_subjects.into_iter().collect(),
        completeness: String::new(),
    }
}

/// Writes each conversation of `record` that the export did not present with this content before.
/// Returns those of which the same export already brought later content.
pub(crate) async fn apply_conversations(
    tx: &mut Tx<'_>,
    record: &ExportRecord,
) -> Result<Vec<String>, ReparseError> {
    let mut repeated = Vec::new();
    for parsed in &record.parsed.conversations {
        let digest = conversation_digest(parsed)?;
        if is_presented(tx, record, &parsed.external_id, &digest).await? {
            continue;
        }
        let written = write_conversation(tx, record, parsed, &digest).await?;
        let kept = match written.standing {
            Standing::Current => HashSet::new(),
            // What no other export has is as good as this export reads it.
            Standing::Past(_) => stored_messages(tx, written.id, Some(record.export_id)).await?,
            Standing::Repeated(_) => {
                repeated.push(parsed.external_id.clone());
                stored_messages(tx, written.id, None).await?
            }
        };
        persist_messages(tx, record.export_id, written.id, parsed, &kept).await?;
        if written.new_version {
            record_revision(tx, record.export_id, written.id, parsed).await?;
        }
    }
    Ok(repeated)
}

/// Whether the export already presented this content of the conversation, which it now does again.
async fn is_presented(
    tx: &mut Tx<'_>,
    record: &ExportRecord,
    external_id: &str,
    digest: &str,
) -> Result<bool, sqlx::Error> {
    let found = sqlx::query(
        "update claude_archive.export_observations o set observed_at = now()
         from claude_archive.conversations c
         where c.account_id = $1 and c.external_conversation_id = $2 and o.export_id = $3
           and o.subject_kind = 'conversation' and o.subject_id = c.conversation_id
           and o.content_digest = $4",
    )
    .bind(record.account_id)
    .bind(external_id)
    .bind(record.export_id)
    .bind(digest)
    .execute(&mut **tx)
    .await?;
    Ok(found.rows_affected() > 0)
}

/// What writing one conversation found.
struct WrittenConversation {
    id: Uuid,
    standing: Standing,
    /// Whether the row changed its content, or got a version that no archive had shown.
    new_version: bool,
}

/// Writes the shared conversation row, unless the provider changed its content later, and records
/// the version this export presented (XR-021 CONTRACTS.md R4-03 rules 1 and 2).
///
/// The parser stamp changes with the content only, so a newer parser that reads identical content
/// leaves the published content digest stable.
async fn write_conversation(
    tx: &mut Tx<'_>,
    record: &ExportRecord,
    parsed: &crate::Conversation,
    digest: &str,
) -> Result<WrittenConversation, ReparseError> {
    let standing = entity_versions::standing(
        tx,
        (record.account_id, record.export_id),
        (entity_versions::CONVERSATION, &parsed.external_id),
        parsed.updated_at.as_deref(),
        &parsed.parser,
    )
    .await?;
    let (shown, known) = known_version(tx, record.account_id, &parsed.external_id, digest).await?;
    let (id, new_version) = match standing {
        Standing::Current => (write_current(tx, record, parsed, digest).await?, !shown),
        Standing::Past(id) => (id, !known),
        Standing::Repeated(id) => {
            return Ok(WrittenConversation {
                id,
                standing,
                new_version: false,
            });
        }
    };
    entity_versions::present(
        tx,
        record.export_id,
        entity_versions::CONVERSATION,
        id,
        (digest, serde_json::to_string(parsed)?),
        &[],
    )
    .await?;
    Ok(WrittenConversation {
        id,
        standing,
        new_version,
    })
}

/// Whether the conversation row holds the version `digest` now, and whether any archive showed it.
async fn known_version(
    tx: &mut Tx<'_>,
    account_id: Uuid,
    external_id: &str,
    digest: &str,
) -> Result<(bool, bool), sqlx::Error> {
    let found: Option<(bool, bool)> = sqlx::query_as(
        "select c.content_digest is not distinct from $3,
                exists (select 1 from claude_archive.entity_versions v
                        where v.entity_kind = 'conversation' and v.entity_id = c.conversation_id
                          and v.content_digest = $3)
         from claude_archive.conversations c
         where c.account_id = $1 and c.external_conversation_id = $2",
    )
    .bind(account_id)
    .bind(external_id)
    .bind(digest)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(found.unwrap_or_default())
}

async fn write_current(
    tx: &mut Tx<'_>,
    record: &ExportRecord,
    parsed: &crate::Conversation,
    digest: &str,
) -> Result<Uuid, sqlx::Error> {
    let project_id: Option<Uuid> = match parsed.project_external_id.as_deref() {
        Some(external) => sqlx::query_scalar("select project_id from claude_archive.projects where account_id=$1 and external_project_id=$2")
            .bind(record.account_id).bind(external).fetch_optional(&mut **tx).await?,
        None => None,
    };
    let created = provider_instant_text(parsed.created_at.as_deref());
    let updated = provider_instant_text(parsed.updated_at.as_deref());
    sqlx::query_scalar("insert into claude_archive.conversations (conversation_id,account_id,external_conversation_id,project_id,title,upstream_state,provider_created_at,parser_name,parser_version,content_digest,external_project_id,provider_updated_at,listed_at) values ($1,$2,$3,$4,$5,'present',$6::timestamptz,$7,$8,$9,$10,$11::timestamptz,coalesce($6::timestamptz,now())) on conflict (account_id,external_conversation_id) do update set title=excluded.title,project_id=excluded.project_id,provider_created_at=excluded.provider_created_at,parser_name=case when claude_archive.conversations.content_digest is distinct from excluded.content_digest then excluded.parser_name else claude_archive.conversations.parser_name end,parser_version=case when claude_archive.conversations.content_digest is distinct from excluded.content_digest then excluded.parser_version else claude_archive.conversations.parser_version end,content_digest=excluded.content_digest,external_project_id=excluded.external_project_id,provider_updated_at=excluded.provider_updated_at,last_seen_at=now() returning conversation_id")
        .bind(Uuid::now_v7()).bind(record.account_id).bind(&parsed.external_id).bind(project_id).bind(&parsed.title)
        .bind(created).bind(&parsed.parser.parser_identifier).bind(&parsed.parser.parser_version).bind(digest)
        .bind(&parsed.project_external_id).bind(updated)
        .fetch_one(&mut **tx).await
}

/// The report with which the target parser read this archive first.
async fn prior_report(
    pool: &PgPool,
    selected: &Selected,
) -> Result<Option<ReparseReport>, ReparseError> {
    let value: Option<serde_json::Value> = sqlx::query_scalar(
        "select report from claude_archive.reparse_runs
         where export_id = $1 and parser_name = $2 and parser_version = $3
         order by started_at limit 1",
    )
    .bind(selected.export_id)
    .bind(selected.target.identifier())
    .bind(selected.target.version())
    .fetch_optional(pool)
    .await?;
    value
        .map(serde_json::from_value)
        .transpose()
        .map_err(Into::into)
}
fn digest_json(value: &impl Serialize) -> Result<Vec<u8>, serde_json::Error> {
    Ok(Sha256::digest(serde_json::to_vec(value)?).to_vec())
}
pub(crate) fn encode_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        })
}
pub(crate) fn decode_hex(value: &str) -> Option<Vec<u8>> {
    if value.len() != 64 {
        return None;
    }
    value
        .as_bytes()
        .chunks(2)
        .map(|pair| {
            std::str::from_utf8(pair)
                .ok()
                .and_then(|part| u8::from_str_radix(part, 16).ok())
        })
        .collect()
}
