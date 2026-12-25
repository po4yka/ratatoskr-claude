//! Writes a record from the versions that the archives of an account show of it.
//!
//! A project, a document of it, a conversation or an Artifact is one shared row that carries the
//! content the provider changed last, and a conversation keeps messages of older content that the
//! current one does not hold. Each export names the digest of the one version it presented
//! (see `entity_versions`).
//!
//! The versions are applied in the order in which the exports were received, so the row depends on
//! the archives alone and not on when each was read. An import, a reparse and the restore after a
//! privacy deletion use the same functions.

use std::collections::{BTreeSet, HashMap, HashSet};

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::Conversation;
use crate::blob_protocol::release;
use crate::conversation_messages::{persist_messages, record_revision};
use crate::entity_versions::{
    ARTIFACT, ArtifactVersionContent, ArtifactVersions, CONVERSATION, PROJECT, ProjectVersion,
    SOURCE, SourceVersion, changed_before,
};
use crate::import_artifacts::{order_versions, write_names, write_version};
use crate::provider_time::provider_instant_text;
use crate::reparse::{ReparseError, decode_hex};

type Tx<'a> = Transaction<'a, Postgres>;

/// The exports that present one record, each with the digest of its version, in the order in which
/// they were received.
async fn presented(
    tx: &mut Tx<'_>,
    kind: &str,
    id: Uuid,
) -> Result<Vec<(Uuid, String)>, sqlx::Error> {
    sqlx::query_as(
        "select o.export_id, o.content_digest
         from claude_archive.export_observations o
         join claude_archive.exports e on e.export_id = o.export_id
         join claude_archive.entity_versions v
           on v.entity_kind = o.subject_kind and v.entity_id = o.subject_id
          and v.content_digest = o.content_digest
         where o.subject_kind = $1 and o.subject_id = $2
         order by e.received_at, e.export_id",
    )
    .bind(kind)
    .bind(id)
    .fetch_all(&mut **tx)
    .await
}

/// One stored version. They are loaded one at a time, because the versions of a conversation
/// together can be larger than the memory of the process.
async fn version<T: serde::de::DeserializeOwned>(
    tx: &mut Tx<'_>,
    kind: &str,
    id: Uuid,
    digest: &str,
) -> Result<T, ReparseError> {
    let snapshot: serde_json::Value = sqlx::query_scalar(
        "select snapshot from claude_archive.entity_versions
         where entity_kind = $1 and entity_id = $2 and content_digest = $3",
    )
    .bind(kind)
    .bind(id)
    .bind(digest)
    .fetch_one(&mut **tx)
    .await?;
    Ok(serde_json::from_value(snapshot)?)
}

/// Whether every other export that presents the record was received before `export_id`.
pub(crate) async fn is_last_received(
    tx: &mut Tx<'_>,
    export_id: Uuid,
    (kind, id): (&str, Uuid),
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "select not exists (
             select 1 from claude_archive.export_observations o
             join claude_archive.exports e on e.export_id = o.export_id
             join claude_archive.exports own on own.export_id = $1
             where o.subject_kind = $2 and o.subject_id = $3
               and (e.received_at, e.export_id) > (own.received_at, own.export_id))",
    )
    .bind(export_id)
    .bind(kind)
    .bind(id)
    .fetch_one(&mut **tx)
    .await
}

/// The exports that present a project or conversation in the order in which they were received,
/// each with the digest of its version and whether the provider changed that version before the
/// one that was current until then. The snapshots stay in the database.
async fn standings(
    tx: &mut Tx<'_>,
    kind: &str,
    id: Uuid,
) -> Result<Vec<(Uuid, String, bool)>, sqlx::Error> {
    let clocks: Vec<(Uuid, String, Option<String>)> = sqlx::query_as(
        "with v as materialized (
             select content_digest, snapshot ->> 'updated_at' as clock
             from claude_archive.entity_versions where entity_kind = $1 and entity_id = $2)
         select o.export_id, v.content_digest, v.clock
         from claude_archive.export_observations o
         join claude_archive.exports e on e.export_id = o.export_id
         join v on v.content_digest = o.content_digest
         where o.subject_kind = $1 and o.subject_id = $2
         order by e.received_at, e.export_id",
    )
    .bind(kind)
    .bind(id)
    .fetch_all(&mut **tx)
    .await?;
    let mut current: Option<String> = None;
    let mut standings = Vec::with_capacity(clocks.len());
    for (export_id, digest, clock) in clocks {
        let past = changed_before(clock.as_deref(), current.as_deref());
        if !past {
            current = clock;
        }
        standings.push((export_id, digest, past));
    }
    Ok(standings)
}

/// The exports whose version of a project or conversation is history.
async fn past_exports(tx: &mut Tx<'_>, kind: &str, id: Uuid) -> Result<HashSet<Uuid>, sqlx::Error> {
    Ok(standings(tx, kind, id)
        .await?
        .into_iter()
        .filter_map(|(export_id, _, past)| past.then_some(export_id))
        .collect())
}

/// A project holds one state, so it takes the version the provider changed last. The parser stamp
/// changes with the content only.
pub(crate) async fn restore_project(tx: &mut Tx<'_>, id: Uuid) -> Result<(), ReparseError> {
    let current = standings(tx, PROJECT, id)
        .await?
        .into_iter()
        .rfind(|(_, _, past)| !past);
    let Some((_, digest, _)) = current else {
        return Ok(());
    };
    let version: ProjectVersion = version(tx, PROJECT, id, &digest).await?;
    sqlx::query(
        "update claude_archive.projects
         set title = $2, description = $3, instructions = $4, parser_name = $5,
             parser_version = $6, content_digest = $7, updated_at = now(),
             provider_updated_at = $8::timestamptz
         where project_id = $1 and content_digest is distinct from $7",
    )
    .bind(id)
    .bind(&version.title)
    .bind(&version.description)
    .bind(&version.instructions)
    .bind(&version.parser_name)
    .bind(&version.parser_version)
    .bind(digest)
    .bind(provider_instant_text(version.updated_at.as_deref()))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Writes the documents of a project. A document has no time of a change, so it follows the
/// project: current content brings its name, and its bytes unless they are worse evidence. An
/// older version only brings better bytes. The blobs that a row names no longer go to `released`.
pub(crate) async fn restore_sources(
    tx: &mut Tx<'_>,
    project_id: Uuid,
    released: &mut BTreeSet<String>,
) -> Result<(), ReparseError> {
    let sources: Vec<(Uuid, Option<String>)> = sqlx::query_as(
        "select source_id, blob_ref from claude_archive.project_sources where project_id = $1",
    )
    .bind(project_id)
    .fetch_all(&mut **tx)
    .await?;
    if sources.is_empty() {
        return Ok(());
    }
    let past = past_exports(tx, PROJECT, project_id).await?;
    let mut shown = source_versions(tx, project_id).await?;
    for (id, before) in sources {
        let mut current: Option<SourceVersion> = None;
        for (export_id, version) in shown.remove(&id).unwrap_or_default() {
            match &mut current {
                None => current = Some(version),
                Some(current) if past.contains(&export_id) => current.fill(version),
                Some(current) => current.follow(version),
            }
        }
        let Some(current) = current else {
            continue;
        };
        let hash = current.blob_ref.as_deref().and_then(blob_hash);
        sqlx::query(
            "update claude_archive.project_sources
             set title = $2, mime_type = $3, byte_size = $4, content_hash = $5, blob_ref = $6,
                 locally_backed_up = $7
             where source_id = $1
               and (title, mime_type, byte_size, blob_ref, locally_backed_up)
                   is distinct from ($2, $3, $4, $6, $7)",
        )
        .bind(id)
        .bind(&current.title)
        .bind(&current.media_type)
        .bind(current.byte_size)
        .bind(hash)
        .bind(&current.blob_ref)
        .bind(current.locally_backed_up)
        .execute(&mut **tx)
        .await?;
        if before != current.blob_ref {
            release(released, before.as_deref());
        }
    }
    Ok(())
}

/// What each export presented of each document of a project, in the order in which the exports were
/// received. These versions are small, because a text is only named.
async fn source_versions(
    tx: &mut Tx<'_>,
    project_id: Uuid,
) -> Result<HashMap<Uuid, Vec<(Uuid, SourceVersion)>>, ReparseError> {
    let rows: Vec<(Uuid, Uuid, serde_json::Value)> = sqlx::query_as(
        "select s.source_id, o.export_id, v.snapshot
         from claude_archive.project_sources s
         join claude_archive.export_observations o
           on o.subject_kind = $2 and o.subject_id = s.source_id
         join claude_archive.exports e on e.export_id = o.export_id
         join claude_archive.entity_versions v
           on v.entity_kind = o.subject_kind and v.entity_id = o.subject_id
          and v.content_digest = o.content_digest
         where s.project_id = $1
         order by e.received_at, e.export_id",
    )
    .bind(project_id)
    .bind(SOURCE)
    .fetch_all(&mut **tx)
    .await?;
    let mut shown: HashMap<Uuid, Vec<(Uuid, SourceVersion)>> = HashMap::new();
    for (source_id, export_id, snapshot) in rows {
        let version = serde_json::from_value(snapshot)?;
        shown
            .entry(source_id)
            .or_default()
            .push((export_id, version));
    }
    Ok(shown)
}

/// The digest that a blob key names.
pub(crate) fn blob_hash(key: &str) -> Option<Vec<u8>> {
    key.strip_prefix("sha256/").and_then(decode_hex)
}

/// Applies the versions of a conversation one after the other: the messages of current content
/// become exactly what it says, and a version that the provider changed before the current one adds
/// only the messages that are missing.
pub(crate) async fn restore_conversation(tx: &mut Tx<'_>, id: Uuid) -> Result<(), ReparseError> {
    let held = presented(tx, CONVERSATION, id).await?;
    if !held.is_empty() {
        // Each message gets its place again from the first export that has it.
        sqlx::query(
            "update claude_archive.messages set source_ordinal = null where conversation_id = $1",
        )
        .bind(id)
        .execute(&mut **tx)
        .await?;
    }
    let mut previous: Option<String> = None;
    let mut current: Option<(String, Conversation)> = None;
    let mut written = HashSet::new();
    let mut seen = HashSet::new();
    for (export_id, digest) in held {
        if previous.as_ref() == Some(&digest) {
            continue;
        }
        previous = Some(digest.clone());
        let conversation: Conversation = version(tx, CONVERSATION, id, &digest).await?;
        let past = current.as_ref().is_some_and(|(_, current)| {
            changed_before(
                conversation.updated_at.as_deref(),
                current.updated_at.as_deref(),
            )
        });
        let none = HashSet::new();
        let kept = if past { &written } else { &none };
        persist_messages(tx, export_id, id, &conversation, kept).await?;
        let new_version = if past {
            !seen.contains(&digest)
        } else {
            current.as_ref().is_none_or(|(shown, _)| *shown != digest)
        };
        if new_version && !has_revision(tx, export_id, id).await? {
            record_revision(tx, export_id, id, &conversation).await?;
        }
        seen.insert(digest.clone());
        written.extend(
            conversation
                .messages
                .iter()
                .map(|message| message.external_id.clone()),
        );
        if !past {
            current = Some((digest, conversation));
        }
    }
    let Some((digest, newest)) = current else {
        // No export names a stored version, so there is nothing to rebuild from and the row keeps
        // what it holds.
        return Ok(());
    };
    write_header(tx, id, &digest, &newest).await
}

/// Writes the title, project, times and parser stamp of the current version.
async fn write_header(
    tx: &mut Tx<'_>,
    id: Uuid,
    digest: &str,
    newest: &Conversation,
) -> Result<(), ReparseError> {
    sqlx::query(
        "update claude_archive.conversations c
         set title = $2, provider_created_at = $3::timestamptz, parser_name = $4,
             parser_version = $5, content_digest = $6, last_seen_at = now(),
             external_project_id = $7, provider_updated_at = $8::timestamptz,
             project_id = (select p.project_id from claude_archive.projects p
                           where p.account_id = c.account_id and p.external_project_id = $7)
         where c.conversation_id = $1",
    )
    .bind(id)
    .bind(&newest.title)
    .bind(provider_instant_text(newest.created_at.as_deref()))
    .bind(&newest.parser.parser_identifier)
    .bind(&newest.parser.parser_version)
    .bind(digest)
    .bind(&newest.project_external_id)
    .bind(provider_instant_text(newest.updated_at.as_deref()))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Whether an export already has a revision of the conversation. It has none when another export
/// had brought the same version before it.
async fn has_revision(
    tx: &mut Tx<'_>,
    export_id: Uuid,
    conversation_id: Uuid,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "select exists (select 1 from claude_archive.revisions
                        where subject_kind = 'conversation' and subject_id = $1
                          and export_id = $2)",
    )
    .bind(conversation_id)
    .bind(export_id)
    .fetch_one(&mut **tx)
    .await
}

/// The exports whose version of a conversation is history, for each conversation that was asked.
pub(crate) type PastExports = HashMap<Uuid, HashSet<Uuid>>;

/// Applies the versions of an Artifact one after the other. It follows its conversation: current
/// content brings its names and the text of its versions, and its new versions go after the ones
/// that are there. An export whose version of the conversation is history only puts missing
/// versions before them. A version without bytes never replaces bytes. The blobs that a row names
/// no longer go to `released`.
pub(crate) async fn restore_artifact(
    tx: &mut Tx<'_>,
    id: Uuid,
    past: &mut PastExports,
    released: &mut BTreeSet<String>,
) -> Result<(), ReparseError> {
    let conversation: Option<Uuid> = sqlx::query_scalar(
        "select coalesce(a.conversation_id, m.conversation_id) from claude_archive.artifacts a
         left join claude_archive.messages m on m.message_id = a.message_id
         where a.artifact_id = $1",
    )
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?
    .flatten();
    if let Some(conversation) = conversation
        && !past.contains_key(&conversation)
    {
        past.insert(
            conversation,
            past_exports(tx, CONVERSATION, conversation).await?,
        );
    }
    let past_exports = conversation.and_then(|conversation| past.get(&conversation));
    let mut names: Option<ArtifactVersions> = None;
    let mut loaded: Option<(String, ArtifactVersions)> = None;
    let mut order: Vec<String> = Vec::new();
    let mut contents: HashMap<String, ArtifactVersionContent> = HashMap::new();
    for (export_id, digest) in presented(tx, ARTIFACT, id).await? {
        // Most exports present what the one before them did.
        let shown = match loaded.take() {
            Some((same, shown)) if same == digest => shown,
            _ => version(tx, ARTIFACT, id, &digest).await?,
        };
        let past = past_exports.is_some_and(|past| past.contains(&export_id));
        let mut missing: Vec<String> = Vec::new();
        for version in &shown.versions {
            let name = &version.external_id;
            let held = contents.get(name);
            if held
                .is_none_or(|held| !past && (version.blob_ref.is_some() || held.blob_ref.is_none()))
            {
                if held.is_none() {
                    missing.push(name.clone());
                }
                contents.insert(name.clone(), version.clone());
            }
        }
        if past {
            missing.append(&mut order);
            order = missing;
        } else {
            order.append(&mut missing);
        }
        if names.is_none() || !past {
            names = Some(shown.clone());
        }
        loaded = Some((digest, shown));
    }
    let Some(names) = names else {
        return Ok(());
    };
    write_names(tx, id, &names).await?;
    let stored: Option<i64> = sqlx::query_scalar(
        "select max(version_index) from claude_archive.artifact_versions where artifact_id = $1",
    )
    .bind(id)
    .fetch_one(&mut **tx)
    .await?;
    // A new version is first put behind the stored ones, because the index is unique.
    for (name, place) in order.iter().zip(stored.map_or(0, |last| last + 1)..) {
        if let Some(version) = contents.get(name) {
            let replaced = write_version(tx, id, version, place).await?;
            release(released, replaced.as_deref());
        }
    }
    let places: Vec<&str> = order.iter().map(String::as_str).collect();
    Ok(order_versions(tx, id, &places).await?)
}
