//! Persistence of the reconciled Artifacts of an initial import, and the registration of every blob
//! the import is about to reference.
//!
//! Artifacts are first-class rows with version chains. Each Artifact and version is
//! recorded as observed by the import's raw export, which is what lets scoped privacy deletion and
//! the fact projection find them.

use std::collections::{BTreeSet, HashMap, HashSet};

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::artifact::{ArtifactVersionAvailability, ReconciledArtifact};
use crate::blob_protocol::release;
use crate::entity_versions::{self, ArtifactVersionContent, ArtifactVersions};
use crate::initial_import::{ExportRecord, PreparedInitialImport};
use crate::reparse::{ReparseError, decode_hex};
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

/// Persists every reconciled Artifact of `record` inside the import transaction. The blobs that no
/// row of them names any longer go to `released`.
///
/// An Artifact of a conversation in `repeated` is an earlier state of one that the same export
/// already brought, so only its missing versions are stored.
pub(crate) async fn persist_artifacts(
    tx: &mut Transaction<'_, Postgres>,
    record: &ExportRecord,
    artifacts: &[ReconciledArtifact],
    repeated: &[String],
    released: &mut BTreeSet<String>,
) -> Result<(), ReparseError> {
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
        let digest = shown.digest();
        let artifact_id = insert_artifact(tx, record.account_id, artifact, owner, &digest).await?;
        let repeats = artifact
            .conversation_external_id
            .as_ref()
            .is_some_and(|conversation| repeated.contains(conversation))
            && is_observed(tx, record.export_id, artifact_id).await?;
        let past = repeats || is_past(tx, record.export_id, artifact_id).await?;
        if !past {
            write_names(tx, artifact_id, &shown).await?;
        }
        if !repeats {
            let snapshot = serde_json::to_string(&shown)?;
            for blob in entity_versions::present(
                tx,
                record.export_id,
                entity_versions::ARTIFACT,
                artifact_id,
                (&digest, snapshot),
                &shown.blob_refs(),
            )
            .await?
            {
                release(released, Some(&blob));
            }
        }
        let standing = match (repeats, past) {
            (true, _) => Shown::Repeated,
            (_, true) => Shown::Past,
            _ => Shown::Current,
        };
        write_versions(
            tx,
            (record.export_id, artifact_id),
            standing,
            &shown,
            released,
        )
        .await?;
    }
    Ok(())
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

async fn is_observed(
    tx: &mut Transaction<'_, Postgres>,
    export_id: Uuid,
    artifact_id: Uuid,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "select exists (select 1 from claude_archive.export_observations
                        where export_id = $1 and subject_kind = 'artifact' and subject_id = $2)",
    )
    .bind(export_id)
    .bind(artifact_id)
    .fetch_one(&mut **tx)
    .await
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

/// What the conversation of an Artifact is to the content that the archive has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shown {
    Current,
    Past,
    /// The same export already brought later content.
    Repeated,
}

/// Writes the versions that an export presents, and records that it presented them.
///
/// The stored versions keep their order. A new one goes after all of them, or before them when the
/// export is older than the content the archive has. A version that only this export had and that
/// it no longer presents goes before all of them, so it is not taken for the latest one.
///
/// Current content decides the text of each version it holds. An older export changes none, except
/// a version that no other export presents. A version without bytes never replaces the bytes that
/// another export brought.
async fn write_versions(
    tx: &mut Transaction<'_, Postgres>,
    (export_id, artifact_id): (Uuid, Uuid),
    standing: Shown,
    shown: &ArtifactVersions,
    released: &mut BTreeSet<String>,
) -> Result<(), sqlx::Error> {
    let stored: Vec<(String, i64, bool)> = sqlx::query_as(
        "select v.external_version_id, v.version_index,
                exists (select 1 from claude_archive.export_observations o
                        where o.subject_kind = 'artifact_version' and o.subject_id = v.version_id
                          and o.export_id <> $2)
         from claude_archive.artifact_versions v where v.artifact_id = $1
         order by v.version_index",
    )
    .bind(artifact_id)
    .bind(export_id)
    .fetch_all(&mut **tx)
    .await?;
    let shared: HashMap<&str, bool> = stored
        .iter()
        .map(|(name, _, shared)| (name.as_str(), *shared))
        .collect();
    let presented: HashSet<&str> = shown
        .versions
        .iter()
        .map(|version| version.external_id.as_str())
        .collect();
    let first = stored.last().map_or(0, |(_, index, _)| index + 1);
    let mut missing: Vec<&str> = Vec::new();
    for (version, place) in shown.versions.iter().zip(first..) {
        let name = version.external_id.as_str();
        let held = shared.get(name).copied();
        if held.is_none() && !missing.contains(&name) {
            missing.push(name);
        }
        let replace = match (standing, held) {
            (Shown::Repeated, Some(_)) | (Shown::Past, Some(true)) => Replace::Never,
            (Shown::Current, Some(true)) => Replace::WithBytes,
            _ => Replace::Always,
        };
        let (version_id, old) = write_version(tx, artifact_id, version, place, replace).await?;
        release(released, old.as_deref());
        observe(tx, export_id, "artifact_version", version_id).await?;
    }
    let (mut order, kept): (Vec<&str>, Vec<&str>) = stored
        .iter()
        .map(|(name, ..)| name.as_str())
        .partition(|name| {
            standing == Shown::Current
                && shared.get(name) == Some(&false)
                && !presented.contains(name)
        });
    if standing != Shown::Current {
        order.append(&mut missing);
    }
    order.extend(kept);
    order.append(&mut missing);
    order_versions(tx, artifact_id, &order).await
}

/// When the content of a stored version gives way to another one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Replace {
    Never,
    /// Only by content that has its bytes, or when the stored one has none either.
    WithBytes,
    Always,
}

/// Writes one version, a new one at `place`. Returns its row and the blob that the row named before
/// and no longer names. Equal content changes nothing.
pub(crate) async fn write_version(
    tx: &mut Transaction<'_, Postgres>,
    artifact_id: Uuid,
    version: &ArtifactVersionContent,
    place: i64,
    replace: Replace,
) -> Result<(Uuid, Option<String>), sqlx::Error> {
    let hash = version
        .blob_ref
        .as_deref()
        .and_then(|key| key.strip_prefix("sha256/"))
        .and_then(decode_hex);
    let stored: Option<(Uuid, Option<String>, bool)> = sqlx::query_as(
        "select version_id, blob_ref,
                (previous_external_version_id, media_type, blob_ref, raw_record)
                    is distinct from ($3, $4, $5, $6)
         from claude_archive.artifact_versions
         where artifact_id = $1 and external_version_id = $2",
    )
    .bind(artifact_id)
    .bind(&version.external_id)
    .bind(&version.previous_external_id)
    .bind(&version.media_type)
    .bind(&version.blob_ref)
    .bind(&version.raw)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((version_id, old, differs)) = stored {
        let replaced = match replace {
            Replace::Never => false,
            Replace::WithBytes => version.blob_ref.is_some() || old.is_none(),
            Replace::Always => true,
        };
        if !differs || !replaced {
            return Ok((version_id, None));
        }
        sqlx::query(
            "update claude_archive.artifact_versions
             set previous_external_version_id = $2, blob_ref = $3, media_type = $4,
                 content_hash = $5, byte_size = $6, raw_record = $7
             where version_id = $1",
        )
        .bind(version_id)
        .bind(&version.previous_external_id)
        .bind(&version.blob_ref)
        .bind(&version.media_type)
        .bind(hash)
        .bind(version.byte_size)
        .bind(&version.raw)
        .execute(&mut **tx)
        .await?;
        return Ok((
            version_id,
            old.filter(|old| Some(old) != version.blob_ref.as_ref()),
        ));
    }
    let version_id = sqlx::query_scalar(
        "insert into claude_archive.artifact_versions
         (version_id, artifact_id, external_version_id, previous_external_version_id,
          version_index, blob_ref, media_type, content_hash, byte_size, raw_record)
         values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) returning version_id",
    )
    .bind(Uuid::now_v7())
    .bind(artifact_id)
    .bind(&version.external_id)
    .bind(&version.previous_external_id)
    .bind(place)
    .bind(&version.blob_ref)
    .bind(&version.media_type)
    .bind(hash)
    .bind(version.byte_size)
    .bind(&version.raw)
    .fetch_one(&mut **tx)
    .await?;
    Ok((version_id, None))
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
