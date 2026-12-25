//! Persistence of the reconciled Artifacts of an initial import, and the registration of every blob
//! the import is about to reference.
//!
//! Artifacts are first-class rows with version chains. Each Artifact and version is
//! recorded as observed by the import's raw export, which is what lets scoped privacy deletion and
//! the fact projection find them.

use std::collections::{BTreeSet, HashSet};

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::artifact::{ArtifactVersionAvailability, ReconciledArtifact};
use crate::blob_protocol::release;
use crate::entity_versions::{
    ARTIFACT, ArtifactVersionContent, ArtifactVersions, Reading, earlier_reading, present,
    read_again,
};
use crate::import_conversations::WrittenConversations;
use crate::initial_import::{ExportRecord, PreparedInitialImport};
use crate::record_restore::{PastExports, blob_hash, restore_artifact};
use crate::reparse::ReparseError;
use crate::{BlobRef, BlobStore, KnowledgeFileAvailability, ReconciledArtifactVersion};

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
    let mut staged = staged_bytes(&prepared.record.parsed);
    staged.push(prepared.evidence.as_slice());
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

/// Persists every reconciled Artifact of `record` inside the import transaction, and writes again
/// the ones of the conversations that were written again. The blobs that no row of them names any
/// longer go to `released`.
pub(crate) async fn persist_artifacts(
    tx: &mut Transaction<'_, Postgres>,
    record: &ExportRecord,
    artifacts: &[ReconciledArtifact],
    conversations: &WrittenConversations,
    released: &mut BTreeSet<String>,
) -> Result<(), ReparseError> {
    let mut past = PastExports::default();
    let mut ids = BTreeSet::new();
    for artifact in artifacts {
        let owner = owner_of(tx, record.account_id, artifact).await?;
        let shown = ArtifactVersions {
            title: artifact.title.clone(),
            artifact_type: Some(artifact.artifact_type.clone()),
            language: artifact.language.clone(),
            versions: artifact.versions.iter().map(content_of).collect(),
            parser_name: artifact.parser.parser_identifier.clone(),
            parser_version: artifact.parser.parser_version.clone(),
        };
        let id = insert_artifact(tx, record.account_id, artifact, owner, &shown.digest()).await?;
        let is_older = artifact
            .conversation_external_id
            .as_ref()
            .is_some_and(|conversation| conversations.repeated.contains(conversation));
        let before = earlier_reading(tx, record.export_id, (ARTIFACT, id)).await?;
        let version = with_earlier_reading(shown, before.as_ref(), is_older)?;
        let digest = version.digest();
        if before.is_some_and(|before| before.digest == digest) {
            read_again(tx, record.export_id, (ARTIFACT, id)).await?;
        } else {
            let snapshot = (&*digest, serde_json::to_string(&version)?);
            let blobs = version.blob_refs();
            for blob in present(tx, record.export_id, ARTIFACT, id, snapshot, &blobs).await? {
                release(released, Some(&blob));
            }
        }
        restore_artifact(tx, id, &mut past, released).await?;
        observe_versions(tx, record.export_id, id, &version).await?;
        ids.insert(id);
    }
    // Another current conversation also decides for the Artifacts that this record does not hold.
    let rebuilt: Vec<Uuid> = conversations.rebuilt.iter().copied().collect();
    let others: Vec<Uuid> = sqlx::query_scalar(
        "select a.artifact_id from claude_archive.artifacts a
         left join claude_archive.messages m on m.message_id = a.message_id
         where coalesce(a.conversation_id, m.conversation_id) = any($1)
         order by a.artifact_id",
    )
    .bind(&rebuilt)
    .fetch_all(&mut **tx)
    .await?;
    for id in others.into_iter().filter(|id| !ids.contains(id)) {
        restore_artifact(tx, id, &mut past, released).await?;
    }
    Ok(())
}

/// The version of an Artifact that an export presents once `shown` is read. An export has one: a
/// newer reading replaces an earlier one, and an older copy (`is_older`) in the same archive does
/// not. The versions that only the other one has go before, so none is taken for the latest one.
fn with_earlier_reading(
    shown: ArtifactVersions,
    before: Option<&Reading>,
    is_older: bool,
) -> Result<ArtifactVersions, serde_json::Error> {
    let Some(before) = before else {
        return Ok(shown);
    };
    let earlier: ArtifactVersions = serde_json::from_value(before.snapshot.clone())?;
    let (mut version, other) = if before.read_now && is_older {
        (earlier, shown)
    } else {
        (shown, earlier)
    };
    let known: HashSet<String> = version
        .versions
        .iter()
        .map(|version| version.external_id.clone())
        .collect();
    let latest = std::mem::take(&mut version.versions);
    version.versions = other
        .versions
        .into_iter()
        .filter(|version| !known.contains(&version.external_id))
        .chain(latest)
        .collect();
    Ok(version)
}

fn content_of(version: &ReconciledArtifactVersion) -> ArtifactVersionContent {
    let blob = version.verified_blob_ref();
    ArtifactVersionContent {
        external_id: version.external_id.clone(),
        previous_external_id: version.previous_external_id.clone(),
        media_type: version.media_type.clone(),
        blob_ref: blob.map(|blob| format!("sha256/{}", blob.digest_hex)),
        byte_size: blob.and_then(|blob| i64::try_from(blob.length_bytes).ok()),
        raw: version.raw.clone(),
    }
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

/// Numbers the versions of an Artifact in `order`, which names all of them, and brings the backup
/// status of the Artifact in line with them. The index is unique at every moment, so all versions
/// first move behind the last one.
pub(crate) async fn order_versions(
    tx: &mut Transaction<'_, Postgres>,
    artifact_id: Uuid,
    order: &[&str],
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "update claude_archive.artifacts a set local_backup_status = s.status
         from (select case when count(blob_ref) > 0 then 'locally_backed_up'
                           else 'reference_only' end as status
               from claude_archive.artifact_versions where artifact_id = $1) s
         where a.artifact_id = $1 and a.local_backup_status is distinct from s.status",
    )
    .bind(artifact_id)
    .execute(&mut **tx)
    .await?;
    let stored: Vec<(String, i64)> = sqlx::query_as(
        "select external_version_id, version_index from claude_archive.artifact_versions
         where artifact_id = $1 order by version_index",
    )
    .bind(artifact_id)
    .fetch_all(&mut **tx)
    .await?;
    if stored
        .iter()
        .zip(order.iter().zip(0_i64..))
        .all(|((name, index), (wanted, place))| name == wanted && *index == place)
    {
        return Ok(());
    }
    sqlx::query(
        "update claude_archive.artifact_versions v set version_index = v.version_index + s.offset_by
         from (select max(version_index) + 1 + cardinality($2::text[]) as offset_by
               from claude_archive.artifact_versions where artifact_id = $1) s
         where v.artifact_id = $1",
    )
    .bind(artifact_id)
    .bind(order)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "update claude_archive.artifact_versions v set version_index = o.place - 1
         from unnest($2::text[]) with ordinality as o (version, place)
         where v.artifact_id = $1 and v.external_version_id = o.version",
    )
    .bind(artifact_id)
    .bind(order)
    .execute(&mut **tx)
    .await?;
    Ok(())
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

/// Writes one version, a new one at `place`. Returns the blob that the row named before and no
/// longer names. Equal content changes nothing.
pub(crate) async fn write_version(
    tx: &mut Transaction<'_, Postgres>,
    artifact_id: Uuid,
    version: &ArtifactVersionContent,
    place: i64,
) -> Result<Option<String>, sqlx::Error> {
    let old: Option<Option<String>> = sqlx::query_scalar(
        "select blob_ref from claude_archive.artifact_versions
         where artifact_id = $1 and external_version_id = $2",
    )
    .bind(artifact_id)
    .bind(&version.external_id)
    .fetch_optional(&mut **tx)
    .await?;
    sqlx::query(
        "insert into claude_archive.artifact_versions as v
         (version_id, artifact_id, external_version_id, previous_external_version_id,
          version_index, blob_ref, media_type, content_hash, byte_size, raw_record)
         values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
         on conflict (artifact_id, external_version_id) do update set
             previous_external_version_id = excluded.previous_external_version_id,
             blob_ref = excluded.blob_ref, media_type = excluded.media_type,
             content_hash = excluded.content_hash, byte_size = excluded.byte_size,
             raw_record = excluded.raw_record
         where (v.previous_external_version_id, v.media_type, v.blob_ref, v.raw_record)
               is distinct from (excluded.previous_external_version_id, excluded.media_type,
                                 excluded.blob_ref, excluded.raw_record)",
    )
    .bind(Uuid::now_v7())
    .bind(artifact_id)
    .bind(&version.external_id)
    .bind(&version.previous_external_id)
    .bind(place)
    .bind(&version.blob_ref)
    .bind(&version.media_type)
    .bind(version.blob_ref.as_deref().and_then(blob_hash))
    .bind(version.byte_size)
    .bind(&version.raw)
    .execute(&mut **tx)
    .await?;
    Ok(old
        .flatten()
        .filter(|old| Some(old) != version.blob_ref.as_ref()))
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

/// Records that the export presented these versions of the Artifact.
async fn observe_versions(
    tx: &mut Transaction<'_, Postgres>,
    export_id: Uuid,
    artifact_id: Uuid,
    shown: &ArtifactVersions,
) -> Result<(), sqlx::Error> {
    let names: Vec<&str> = shown
        .versions
        .iter()
        .map(|version| version.external_id.as_str())
        .collect();
    sqlx::query(
        "insert into claude_archive.export_observations (export_id, subject_kind, subject_id)
         select $1, 'artifact_version', version_id from claude_archive.artifact_versions
         where artifact_id = $2 and external_version_id = any($3)
         on conflict do nothing",
    )
    .bind(export_id)
    .bind(artifact_id)
    .bind(&names)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
