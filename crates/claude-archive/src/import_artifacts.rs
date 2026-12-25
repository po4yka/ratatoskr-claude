//! Persistence of the reconciled Artifacts of an initial import, and the registration of every blob
//! the import is about to reference.
//!
//! Artifacts are first-class rows with immutable version chains. Each Artifact and version is
//! recorded as observed by the import's raw export, which is what lets scoped privacy deletion and
//! the fact projection find them.

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::artifact::{ArtifactVersionAvailability, ReconciledArtifact};
use crate::entity_versions::{self, ArtifactVersions};
use crate::initial_import::PreparedInitialImport;
use crate::reparse::{ReparseError, ReparsePlan, decode_hex};
use crate::{BlobRef, BlobStore, KnowledgeFileAvailability};

/// Takes the digest locks of every blob the import is about to reference and checks each is still
/// stored (XR-021 CONTRACTS.md R2-07 and R4-02 rule 3).
///
/// The import holds the parser evidence, the Artifact payloads and the knowledge-file bytes, so a blob an eraser removed
/// since it was stored is stored again from those bytes. Call it after the tenant lock and before
/// the first row that references a blob.
pub(crate) async fn register_blobs(
    tx: &mut Transaction<'_, Postgres>,
    store: &BlobStore,
    prepared: &PreparedInitialImport,
) -> Result<(), ReparseError> {
    let mut references = referenced_blobs(&prepared.artifacts, &prepared.knowledge_outcomes);
    references.push(&prepared.evidence_ref);
    let mut staged = staged_bytes(&prepared.plan.parsed);
    staged.push(prepared.plan.evidence.as_slice());
    crate::blob_protocol::register(tx, store, &references, &staged).await?;
    Ok(())
}

/// Every blob the rows of these Artifacts and knowledge files will reference.
pub(crate) fn referenced_blobs<'a>(
    artifacts: &'a [ReconciledArtifact],
    outcomes: &'a [crate::ProjectKnowledgeIngestResult],
) -> Vec<&'a BlobRef> {
    let versions = artifacts
        .iter()
        .flat_map(|artifact| &artifact.versions)
        .filter_map(crate::ReconciledArtifactVersion::verified_blob_ref);
    let files = outcomes
        .iter()
        .filter_map(|outcome| match &outcome.availability {
            KnowledgeFileAvailability::Verified { blob_ref } => Some(blob_ref),
            KnowledgeFileAvailability::Quarantined {
                evidence_blob_ref, ..
            } => Some(evidence_blob_ref),
            KnowledgeFileAvailability::ReferencedOnly => None,
        });
    versions.chain(files).collect()
}

/// The bytes a missing blob can be stored from again.
pub(crate) fn staged_bytes(parsed: &crate::ParsedExport) -> Vec<&[u8]> {
    let versions = parsed
        .artifacts
        .iter()
        .flat_map(|artifact| &artifact.versions)
        .filter_map(|version| version.bytes.as_deref());
    let files = parsed
        .project_knowledge_files
        .iter()
        .filter_map(|file| file.bytes.as_deref());
    versions.chain(files).collect()
}

/// The one owner the schema allows an Artifact: a message, a conversation or a project.
#[derive(Debug, Clone, Copy, Default)]
struct Owner {
    message: Option<Uuid>,
    conversation: Option<Uuid>,
    project: Option<Uuid>,
}

/// Persists every reconciled Artifact of `plan`'s export inside the import transaction.
pub(crate) async fn persist_artifacts(
    tx: &mut Transaction<'_, Postgres>,
    plan: &ReparsePlan,
    artifacts: &[ReconciledArtifact],
) -> Result<(), ReparseError> {
    for artifact in artifacts {
        let owner = owner_of(tx, plan.tenant_id, artifact).await?;
        let shown = ArtifactVersions {
            title: artifact.title.clone(),
            artifact_type: Some(artifact.artifact_type.clone()),
            language: artifact.language.clone(),
            versions: artifact
                .versions
                .iter()
                .map(|version| version.external_id.clone())
                .collect(),
            parser_name: artifact.parser.parser_identifier.clone(),
            parser_version: artifact.parser.parser_version.clone(),
        };
        let digest = shown.digest();
        let artifact_id = insert_artifact(tx, plan.tenant_id, artifact, owner, &digest).await?;
        let past = is_past(tx, plan.export_id, artifact_id).await?;
        if !past {
            write_names(tx, artifact_id, &shown).await?;
        }
        entity_versions::present(
            tx,
            plan.export_id,
            entity_versions::ARTIFACT,
            artifact_id,
            &digest,
            serde_json::to_string(&shown)?,
        )
        .await?;
        insert_versions(tx, plan, (artifact_id, past), artifact).await?;
    }
    Ok(())
}

/// The most specific owner the export named: message, else conversation, else project.
async fn owner_of(
    tx: &mut Transaction<'_, Postgres>,
    account_id: Uuid,
    artifact: &ReconciledArtifact,
) -> Result<Owner, sqlx::Error> {
    let project = scope_id(
        tx,
        "select project_id from claude_archive.projects
         where account_id = $1 and external_project_id = $2",
        account_id,
        artifact.project_external_id.as_deref(),
    )
    .await?;
    let conversation = scope_id(
        tx,
        "select conversation_id from claude_archive.conversations
         where account_id = $1 and external_conversation_id = $2",
        account_id,
        artifact.conversation_external_id.as_deref(),
    )
    .await?;
    let message: Option<Uuid> = match (conversation, artifact.message_external_id.as_deref()) {
        (Some(conversation), Some(external)) => {
            sqlx::query_scalar(
                "select message_id from claude_archive.messages
                 where conversation_id = $1 and external_message_id = $2",
            )
            .bind(conversation)
            .bind(external)
            .fetch_optional(&mut **tx)
            .await?
        }
        _ => None,
    };
    Ok(if message.is_some() {
        Owner {
            message,
            ..Owner::default()
        }
    } else if conversation.is_some() {
        Owner {
            conversation,
            ..Owner::default()
        }
    } else {
        Owner {
            project,
            ..Owner::default()
        }
    })
}

/// Inserts the Artifact, or returns the row an earlier export of the same account created.
///
/// The identity of an Artifact is the account, its scope (message, conversation, project or none)
/// and the provider id; the schema's unique indexes make each of those scopes conflict.
async fn insert_artifact(
    tx: &mut Transaction<'_, Postgres>,
    account_id: Uuid,
    artifact: &ReconciledArtifact,
    owner: Owner,
    digest: &str,
) -> Result<Uuid, sqlx::Error> {
    let backed_up = artifact.versions.iter().any(|version| {
        matches!(
            version.availability,
            ArtifactVersionAvailability::Verified { .. }
        )
    });
    let inserted: Option<Uuid> = sqlx::query_scalar(
        "insert into claude_archive.artifacts
         (artifact_id, account_id, conversation_id, message_id, project_id, external_artifact_id,
          artifact_type, language, title, upstream_state, local_backup_status,
          parser_name, parser_version, content_digest)
         values ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'present', $10, $11, $12, $13)
         on conflict do nothing returning artifact_id",
    )
    .bind(Uuid::now_v7())
    .bind(account_id)
    .bind(owner.conversation)
    .bind(owner.message)
    .bind(owner.project)
    .bind(&artifact.external_id)
    .bind(&artifact.artifact_type)
    .bind(&artifact.language)
    .bind(&artifact.title)
    .bind(if backed_up {
        "locally_backed_up"
    } else {
        "reference_only"
    })
    .bind(&artifact.parser.parser_identifier)
    .bind(&artifact.parser.parser_version)
    .bind(digest)
    .fetch_optional(&mut **tx)
    .await?;
    match inserted {
        Some(id) => Ok(id),
        // Another export of the same account already holds this Artifact: reuse its identity.
        None => {
            sqlx::query_scalar(
                "select artifact_id from claude_archive.artifacts
                 where account_id = $1 and external_artifact_id = $2
                   and conversation_id is not distinct from $3
                   and message_id is not distinct from $4
                   and project_id is not distinct from $5",
            )
            .bind(account_id)
            .bind(&artifact.external_id)
            .bind(owner.conversation)
            .bind(owner.message)
            .bind(owner.project)
            .fetch_one(&mut **tx)
            .await
        }
    }
}

/// Writes the names of the current content into the row. The parser stamp changes with them only,
/// so equal names leave the published fact as it is.
pub(crate) async fn write_names(
    tx: &mut Transaction<'_, Postgres>,
    artifact_id: Uuid,
    shown: &ArtifactVersions,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "update claude_archive.artifacts set
             parser_name = case when (title, artifact_type, language) is distinct from ($2, $3, $4)
                                then $5 else parser_name end,
             parser_version = case when (title, artifact_type, language)
                                        is distinct from ($2, $3, $4)
                                   then $6 else parser_version end,
             title = $2, artifact_type = $3, language = $4, content_digest = $7,
             last_seen_at = now()
         where artifact_id = $1",
    )
    .bind(artifact_id)
    .bind(&shown.title)
    .bind(&shown.artifact_type)
    .bind(&shown.language)
    .bind(&shown.parser_name)
    .bind(&shown.parser_version)
    .bind(shown.digest())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Whether the conversation of the Artifact holds content that the provider changed after the one
/// this export presented.
async fn is_past(
    tx: &mut Transaction<'_, Postgres>,
    export_id: Uuid,
    artifact_id: Uuid,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "select exists (
             select 1 from claude_archive.artifacts a
             left join claude_archive.messages m on m.message_id = a.message_id
             join claude_archive.conversations c
               on c.conversation_id = coalesce(a.conversation_id, m.conversation_id)
             join claude_archive.export_observations o
               on o.subject_kind = 'conversation' and o.subject_id = c.conversation_id
             where a.artifact_id = $1 and o.export_id = $2
               and o.content_digest is distinct from c.content_digest)",
    )
    .bind(artifact_id)
    .bind(export_id)
    .fetch_one(&mut **tx)
    .await
}

/// Makes room for the versions of `artifact` that are not `stored` yet before the ones that are,
/// and returns whether there are any. The index is unique at every moment, so the stored versions
/// first move behind all of them and then to their place.
async fn make_room(
    tx: &mut Transaction<'_, Postgres>,
    artifact_id: Uuid,
    stored: i64,
    artifact: &ReconciledArtifact,
) -> Result<bool, sqlx::Error> {
    let names: Vec<&str> = artifact
        .versions
        .iter()
        .map(|version| version.external_id.as_str())
        .collect();
    let missing: i64 = sqlx::query_scalar(
        "select count(distinct name) from unnest($2::text[]) as name
         where not exists (select 1 from claude_archive.artifact_versions
                           where artifact_id = $1 and external_version_id = name)",
    )
    .bind(artifact_id)
    .bind(&names)
    .fetch_one(&mut **tx)
    .await?;
    if missing == 0 {
        return Ok(false);
    }
    for offset in [stored + missing, -stored] {
        sqlx::query(
            "update claude_archive.artifact_versions set version_index = version_index + $2
             where artifact_id = $1",
        )
        .bind(artifact_id)
        .bind(offset)
        .execute(&mut **tx)
        .await?;
    }
    Ok(true)
}

async fn insert_versions(
    tx: &mut Transaction<'_, Postgres>,
    plan: &ReparsePlan,
    (artifact_id, past): (Uuid, bool),
    artifact: &ReconciledArtifact,
) -> Result<(), ReparseError> {
    // The stored versions keep their order. A new one goes after all of them, or before them when
    // this export is older than the content the archive has.
    let mut next: i64 = sqlx::query_scalar(
        "select coalesce(max(version_index), -1) + 1 from claude_archive.artifact_versions
         where artifact_id = $1",
    )
    .bind(artifact_id)
    .fetch_one(&mut **tx)
    .await?;
    if next > 0 && past && make_room(tx, artifact_id, next, artifact).await? {
        next = 0;
    }
    for version in &artifact.versions {
        let blob = match &version.availability {
            ArtifactVersionAvailability::Verified { blob_ref } => Some(blob_ref),
            _ => None,
        };
        let inserted: Option<Uuid> = sqlx::query_scalar(
            "insert into claude_archive.artifact_versions
             (version_id, artifact_id, external_version_id, previous_external_version_id,
              version_index, blob_ref, media_type, content_hash, byte_size, raw_record)
             values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
             on conflict (artifact_id, external_version_id) do nothing returning version_id",
        )
        .bind(Uuid::now_v7())
        .bind(artifact_id)
        .bind(&version.external_id)
        .bind(&version.previous_external_id)
        .bind(next)
        .bind(blob.map(|blob| format!("sha256/{}", blob.digest_hex)))
        .bind(&version.media_type)
        .bind(blob.and_then(|blob| decode_hex(&blob.digest_hex)))
        .bind(blob.and_then(|blob| i64::try_from(blob.length_bytes).ok()))
        .bind(&version.raw)
        .fetch_optional(&mut **tx)
        .await?;
        let version_id = match inserted {
            Some(id) => {
                next += 1;
                id
            }
            None => {
                sqlx::query_scalar(
                    "select version_id from claude_archive.artifact_versions
                     where artifact_id = $1 and external_version_id = $2",
                )
                .bind(artifact_id)
                .bind(&version.external_id)
                .fetch_one(&mut **tx)
                .await?
            }
        };
        observe(tx, plan.export_id, "artifact_version", version_id).await?;
    }
    Ok(())
}

async fn scope_id(
    tx: &mut Transaction<'_, Postgres>,
    query: &'static str,
    account_id: Uuid,
    external: Option<&str>,
) -> Result<Option<Uuid>, sqlx::Error> {
    let Some(external) = external else {
        return Ok(None);
    };
    sqlx::query_scalar(query)
        .bind(account_id)
        .bind(external)
        .fetch_optional(&mut **tx)
        .await
}

async fn observe(
    tx: &mut Transaction<'_, Postgres>,
    export_id: Uuid,
    kind: &str,
    subject_id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "insert into claude_archive.export_observations (export_id, subject_kind, subject_id)
         values ($1, $2, $3) on conflict do nothing",
    )
    .bind(export_id)
    .bind(kind)
    .bind(subject_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
