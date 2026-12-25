//! The projection of the first import of an export: projects, their knowledge sources and the
//! conversation graph, written inside the import transaction.

use std::collections::BTreeSet;

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::blob_protocol::release;
use crate::entity_versions::{
    PROJECT, ProjectVersion, SOURCE, SourceVersion, changed_before, earlier_reading, present,
    read_again,
};
use crate::import_conversations::{WrittenConversations, apply_conversations};
use crate::initial_import::ExportRecord;
use crate::provider_time::provider_instant_text;
use crate::record_restore::{blob_hash, restore_project, restore_sources};
use crate::reparse::ReparseError;
use crate::{
    KnowledgeFileAvailability, Project, ProjectKnowledgeFile, ProjectKnowledgeIngestResult,
};

type Tx<'a> = Transaction<'a, Postgres>;

/// What an export presents of one knowledge file (XR-021 CONTRACTS.md R4-02 rule 2).
///
/// A verified file is a backup, a quarantined file keeps its evidence blob without being one, and a
/// reference holds no blob.
fn source_version(
    file: &ProjectKnowledgeFile,
    outcome: &ProjectKnowledgeIngestResult,
) -> Result<SourceVersion, ReparseError> {
    let (blob, locally_backed_up) = match &outcome.availability {
        KnowledgeFileAvailability::Verified { blob_ref } => (Some(blob_ref), true),
        KnowledgeFileAvailability::Quarantined {
            evidence_blob_ref, ..
        } => (Some(evidence_blob_ref), false),
        KnowledgeFileAvailability::ReferencedOnly => (None, false),
    };
    let byte_size = match blob {
        Some(blob) => Some(i64::try_from(blob.length_bytes).map_err(|_| ReparseError::Conflict)?),
        None => file
            .bytes
            .as_ref()
            .and_then(|bytes| i64::try_from(bytes.len()).ok()),
    };
    Ok(SourceVersion {
        title: file.filename.clone(),
        media_type: file.media_type.clone(),
        blob_ref: blob.map(|blob| format!("sha256/{}", blob.digest_hex)),
        byte_size,
        locally_backed_up,
    })
}

/// Writes the projects, the knowledge sources and the conversations of `record`. The blobs that a
/// source names no longer go to `released`.
///
/// `outcomes` holds one ingest outcome per parsed knowledge file, in file order.
pub(crate) async fn persist_initial_projection(
    tx: &mut Tx<'_>,
    record: &ExportRecord,
    outcomes: &[ProjectKnowledgeIngestResult],
    released: &mut BTreeSet<String>,
) -> Result<WrittenConversations, ReparseError> {
    if outcomes.len() != record.parsed.project_knowledge_files.len() {
        return Err(ReparseError::Conflict);
    }
    for project in &record.parsed.projects {
        let (project_id, is_latest, mut changed) = persist_project(tx, record, project).await?;
        let files = record
            .parsed
            .project_knowledge_files
            .iter()
            .zip(outcomes)
            .filter(|(file, _)| file.project_external_id == project.external_id);
        for (file, outcome) in files {
            let version = source_version(file, outcome)?;
            let source = (project_id, file.external_id.as_str());
            changed |=
                persist_source(tx, record.export_id, source, version, is_latest, released).await?;
        }
        if changed {
            restore_project(tx, project_id).await?;
            restore_sources(tx, project_id, released).await?;
            refresh_backup_status(tx, project_id).await?;
        }
        // The conversations of this project may have come in an earlier file or part.
        sqlx::query(
            "update claude_archive.conversations set project_id = $3
             where account_id = $1 and external_project_id = $2 and project_id is null",
        )
        .bind(record.account_id)
        .bind(&project.external_id)
        .bind(project_id)
        .execute(&mut **tx)
        .await?;
    }
    apply_conversations(tx, record).await
}

/// Records what the export presents of a project, whose row it creates when the account has none.
/// Returns the row, whether this is the latest state of the project in the export, and whether the
/// export presented something else before.
async fn persist_project(
    tx: &mut Tx<'_>,
    record: &ExportRecord,
    project: &Project,
) -> Result<(Uuid, bool, bool), ReparseError> {
    let instructions = record
        .parsed
        .project_instructions
        .iter()
        .find(|instruction| instruction.project_external_id == project.external_id)
        .map(|instruction| instruction.text.clone());
    let version = ProjectVersion {
        title: Some(project.name.clone()),
        description: project.description.clone(),
        instructions,
        updated_at: project.updated_at.clone(),
        parser_name: project.parser.parser_identifier.clone(),
        parser_version: project.parser.parser_version.clone(),
    };
    let digest = version.digest();
    let id: Uuid = sqlx::query_scalar(
        "with added as (
             insert into claude_archive.projects
                 (project_id, account_id, external_project_id, title, description, instructions,
                  parser_name, parser_version, upstream_state, content_digest,
                  provider_updated_at)
             values ($1, $2, $3, $4, $5, $6, $7, $8, 'present', $9, $10::timestamptz)
             on conflict (account_id, external_project_id) do nothing returning project_id)
         select project_id from added
         union all
         select project_id from claude_archive.projects
         where account_id = $2 and external_project_id = $3",
    )
    .bind(Uuid::now_v7())
    .bind(record.account_id)
    .bind(&project.external_id)
    .bind(&version.title)
    .bind(&version.description)
    .bind(&version.instructions)
    .bind(&version.parser_name)
    .bind(&version.parser_version)
    .bind(&digest)
    .bind(provider_instant_text(version.updated_at.as_deref()))
    .fetch_one(&mut **tx)
    .await?;
    let before = earlier_reading(tx, record.export_id, (PROJECT, id)).await?;
    if let Some(before) = before {
        let earlier: ProjectVersion = serde_json::from_value(before.snapshot)?;
        let is_older = changed_before(version.updated_at.as_deref(), earlier.updated_at.as_deref());
        if before.read_now && is_older {
            return Ok((id, false, false));
        }
        if before.digest == digest {
            read_again(tx, record.export_id, (PROJECT, id)).await?;
            return Ok((id, true, false));
        }
    }
    let snapshot = serde_json::to_string(&version)?;
    present(tx, record.export_id, PROJECT, id, (&digest, snapshot), &[]).await?;
    Ok((id, true, true))
}

/// Records what the export presents of a document, whose row it creates when the project has none.
/// Returns whether the export presented something else before.
///
/// An export has one version of a document. When it holds the project twice, the later copy names
/// the document, and the bytes of the other one stay when they are better evidence. So do those
/// that an earlier parser read.
async fn persist_source(
    tx: &mut Tx<'_>,
    export_id: Uuid,
    (project_id, external_id): (Uuid, &str),
    mut version: SourceVersion,
    is_latest: bool,
    released: &mut BTreeSet<String>,
) -> Result<bool, ReparseError> {
    let id: Uuid = sqlx::query_scalar(
        "insert into claude_archive.project_sources
         (source_id, project_id, external_source_id, source_kind, title, mime_type, byte_size,
          content_hash, blob_ref, locally_backed_up)
         values ($1, $2, $3, 'file', $4, $5, $6, $7, $8, $9)
         on conflict (project_id, external_source_id) do update set last_seen_at = now()
         returning source_id",
    )
    .bind(Uuid::now_v7())
    .bind(project_id)
    .bind(external_id)
    .bind(&version.title)
    .bind(&version.media_type)
    .bind(version.byte_size)
    .bind(version.blob_ref.as_deref().and_then(blob_hash))
    .bind(&version.blob_ref)
    .bind(version.locally_backed_up)
    .fetch_one(&mut **tx)
    .await?;
    if let Some(before) = earlier_reading(tx, export_id, (SOURCE, id)).await? {
        let mut earlier: SourceVersion = serde_json::from_value(before.snapshot)?;
        if is_latest {
            version.fill(earlier);
        } else {
            earlier.fill(version);
            version = earlier;
        }
        if version.digest()? == before.digest {
            read_again(tx, export_id, (SOURCE, id)).await?;
            return Ok(false);
        }
    }
    let shown = (&*version.digest()?, serde_json::to_string(&version)?);
    let blobs: Vec<&str> = version.blob_ref.as_deref().into_iter().collect();
    for blob in present(tx, export_id, SOURCE, id, shown, &blobs).await? {
        release(released, Some(&blob));
    }
    Ok(true)
}

/// `locally_backed_up` exactly when the project has at least one source and all are verified
/// (XR-021 CONTRACTS.md R4-02 rule 5).
async fn refresh_backup_status(tx: &mut Tx<'_>, project_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query(
        "update claude_archive.projects set local_backup_status = case
             when exists (select 1 from claude_archive.project_sources s
                          where s.project_id = $1)
              and not exists (select 1 from claude_archive.project_sources s
                              where s.project_id = $1 and not s.locally_backed_up)
             then 'locally_backed_up' else 'reference_only' end
         where project_id = $1",
    )
    .bind(project_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
