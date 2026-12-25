//! Puts the records a deletion keeps back to what the retained exports hold (XR-021 CONTRACTS.md
//! R4-03).
//!
//! A project, conversation or Artifact is one shared row that carries the content the provider
//! changed last, and a conversation keeps messages of older content that the current one does not
//! hold. Deleting an export must not leave content behind that only this export presented. Each
//! export names the digest of the version it presented, so the records that the deleted exports
//! also observed, and every row whose content no retained export presented, are written again from
//! the versions that the retained exports name.
//!
//! The versions are applied in the order in which the exports were received, with the importer's
//! own rules and functions, so the result equals an import of the retained exports alone. Two
//! things stay outside: a revision that a retained export has keeps its number, and the bytes of
//! an Artifact version belong to the export that brought the version first.

use std::collections::{HashMap, HashSet};

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::PrivacyDeletionExecutionError;
use crate::Conversation;
use crate::conversation_messages::{persist_messages, record_revision};
use crate::entity_versions::{
    ARTIFACT, ArtifactVersions, CONVERSATION, PROJECT, ProjectVersion, is_older,
};
use crate::import_artifacts::write_names;
use crate::provider_time::{provider_instant, provider_instant_text};

type Tx<'a> = Transaction<'a, Postgres>;

/// One version a retained export presented: the export, the digest and the stored snapshot.
type Held = (Uuid, String, serde_json::Value);

/// Restores every surviving project that keeps content no retained export presented and every
/// surviving conversation that a deleted export observed or that keeps such content, refreshes
/// the backup status of the projects of `accounts`, and drops the versions that no export names
/// any longer. It runs in the row-removal transaction, after the scope's rows and observations
/// are gone and before any survivor fact is built.
pub(super) async fn restore_retained_versions(
    tx: &mut Tx<'_>,
    request_id: Uuid,
    accounts: &[Uuid],
) -> Result<(), PrivacyDeletionExecutionError> {
    // A record the deletion removed has no use for its versions. The request's own inventory names
    // them, so no other tenant's version is read.
    sqlx::query(
        "delete from claude_archive.entity_versions v
         using claude_archive.privacy_deletion_items i
         where i.request_id = $1 and i.action = 'remove_record'
           and i.item_kind = v.entity_kind and i.subject_id = v.entity_id::text",
    )
    .bind(request_id)
    .execute(&mut **tx)
    .await?;
    for id in stale(tx, PROJECT, accounts).await? {
        let held = retained_versions(tx, PROJECT, id).await?;
        restore_project(tx, id, &held).await?;
    }
    let mut conversations = stale(tx, CONVERSATION, accounts).await?;
    conversations.extend(survivors(tx, request_id, CONVERSATION).await?);
    conversations.sort_unstable();
    conversations.dedup();
    for id in conversations {
        let held = retained_versions(tx, CONVERSATION, id).await?;
        restore_conversation(tx, id, &held).await?;
    }
    let mut artifacts = stale(tx, ARTIFACT, accounts).await?;
    artifacts.extend(survivors(tx, request_id, ARTIFACT).await?);
    artifacts.sort_unstable();
    artifacts.dedup();
    let mut standings = HashMap::new();
    for id in artifacts {
        restore_artifact(tx, id, &mut standings).await?;
    }
    sqlx::query(
        "delete from claude_archive.entity_versions v
         where (exists (select 1 from claude_archive.projects p
                        where v.entity_kind = 'project' and p.project_id = v.entity_id
                          and p.account_id = any($1))
                or exists (select 1 from claude_archive.conversations c
                           where v.entity_kind = 'conversation' and c.conversation_id = v.entity_id
                             and c.account_id = any($1))
                or exists (select 1 from claude_archive.artifacts a
                           where v.entity_kind = 'artifact' and a.artifact_id = v.entity_id
                             and a.account_id = any($1)))
           and not exists (select 1 from claude_archive.export_observations o
                           where o.subject_kind = v.entity_kind and o.subject_id = v.entity_id
                             and o.content_digest = v.content_digest)",
    )
    .bind(accounts)
    .execute(&mut **tx)
    .await?;
    refresh_backup_status(tx, accounts).await?;
    Ok(())
}

/// The surviving records of `accounts` whose row holds content that no retained export presented,
/// among those a retained export still observes. A record no retained export observes keeps
/// whatever it holds: the scope removes it, or no export ever observed it. Only the accounts the
/// request owns (and locked) are read, so another tenant's row is never rewritten.
async fn stale(tx: &mut Tx<'_>, kind: &str, accounts: &[Uuid]) -> Result<Vec<Uuid>, sqlx::Error> {
    // One static text per table: sqlx accepts no SQL text that is built at run time.
    let query = if kind == PROJECT {
        "select r.project_id from claude_archive.projects r
         where r.account_id = any($2) and r.content_digest is not null
           and exists (select 1 from claude_archive.export_observations o
                       where o.subject_kind = $1 and o.subject_id = r.project_id)
           and not exists (select 1 from claude_archive.export_observations o
                           where o.subject_kind = $1 and o.subject_id = r.project_id
                             and o.content_digest = r.content_digest)
         order by r.project_id"
    } else if kind == ARTIFACT {
        "select r.artifact_id from claude_archive.artifacts r
         where r.account_id = any($2) and r.content_digest is not null
           and exists (select 1 from claude_archive.export_observations o
                       where o.subject_kind = $1 and o.subject_id = r.artifact_id)
           and not exists (select 1 from claude_archive.export_observations o
                           where o.subject_kind = $1 and o.subject_id = r.artifact_id
                             and o.content_digest = r.content_digest)
         order by r.artifact_id"
    } else {
        "select r.conversation_id from claude_archive.conversations r
         where r.account_id = any($2) and r.content_digest is not null
           and exists (select 1 from claude_archive.export_observations o
                       where o.subject_kind = $1 and o.subject_id = r.conversation_id)
           and not exists (select 1 from claude_archive.export_observations o
                           where o.subject_kind = $1 and o.subject_id = r.conversation_id
                             and o.content_digest = r.content_digest)
         order by r.conversation_id"
    };
    sqlx::query_scalar(query)
        .bind(kind)
        .bind(accounts)
        .fetch_all(&mut **tx)
        .await
}

/// The records of one kind that the request keeps because a retained export also observed them.
async fn survivors(
    tx: &mut Tx<'_>,
    request_id: Uuid,
    kind: &str,
) -> Result<Vec<Uuid>, sqlx::Error> {
    sqlx::query_scalar(
        "select o.subject_id from claude_archive.export_observations o
         join claude_archive.privacy_deletion_items i
           on i.subject_id = o.subject_id::text and i.item_kind = o.subject_kind
         where i.request_id = $1 and i.item_kind = $2 and i.action = 'retain_evidenced'
         group by o.subject_id order by o.subject_id",
    )
    .bind(request_id)
    .bind(kind)
    .fetch_all(&mut **tx)
    .await
}

/// The versions retained exports presented of one record, oldest export first (by `received_at`,
/// then export id).
async fn retained_versions(
    tx: &mut Tx<'_>,
    kind: &str,
    id: Uuid,
) -> Result<Vec<Held>, sqlx::Error> {
    sqlx::query_as(
        "select o.export_id, o.content_digest, v.snapshot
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

/// A project holds one state, so it takes the retained version the provider changed last.
async fn restore_project(
    tx: &mut Tx<'_>,
    id: Uuid,
    held: &[Held],
) -> Result<(), PrivacyDeletionExecutionError> {
    let mut current: Option<(&str, ProjectVersion)> = None;
    for (_, digest, snapshot) in held {
        let version: ProjectVersion = serde_json::from_value(snapshot.clone())?;
        let past = current.as_ref().is_some_and(|(_, current)| {
            changed_before(version.updated_at.as_deref(), current.updated_at.as_deref())
        });
        if !past {
            current = Some((digest, version));
        }
    }
    let Some((digest, version)) = current else {
        return Ok(());
    };
    sqlx::query(
        "update claude_archive.projects
         set title = $2, description = $3, instructions = $4, parser_name = $5,
             parser_version = $6, content_digest = $7, updated_at = now(),
             provider_updated_at = $8::timestamptz
         where project_id = $1",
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

/// Whether the provider wrote `time` before `other`.
fn changed_before(time: Option<&str>, other: Option<&str>) -> bool {
    is_older(
        time.and_then(provider_instant),
        other.and_then(provider_instant),
    )
}

/// Applies the retained versions of a conversation one after the other, as the importer does: the
/// messages of current content become exactly what it says, and a version that the provider changed
/// before the current one adds only the messages that are missing.
async fn restore_conversation(
    tx: &mut Tx<'_>,
    id: Uuid,
    held: &[Held],
) -> Result<(), PrivacyDeletionExecutionError> {
    if !held.is_empty() {
        // Each message gets its place again from the first retained export that has it.
        sqlx::query(
            "update claude_archive.messages set source_ordinal = null where conversation_id = $1",
        )
        .bind(id)
        .execute(&mut **tx)
        .await?;
    }
    let mut previous: Option<&str> = None;
    let mut current: Option<(&str, Conversation)> = None;
    let mut written = HashSet::new();
    let mut seen = HashSet::new();
    for (export_id, digest, snapshot) in held {
        if previous == Some(digest.as_str()) {
            continue;
        }
        previous = Some(digest.as_str());
        let conversation: Conversation = serde_json::from_value(snapshot.clone())?;
        let past = current.as_ref().is_some_and(|(_, current)| {
            changed_before(
                conversation.updated_at.as_deref(),
                current.updated_at.as_deref(),
            )
        });
        let none = HashSet::new();
        let kept = if past { &written } else { &none };
        persist_messages(tx, *export_id, id, &conversation, kept).await?;
        let new_version = if past {
            !seen.contains(digest.as_str())
        } else {
            current
                .as_ref()
                .is_none_or(|(shown, _)| *shown != digest.as_str())
        };
        if new_version && !has_revision(tx, *export_id, id).await? {
            record_revision(tx, *export_id, id, &conversation).await?;
        }
        seen.insert(digest.as_str());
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
        // No retained export names a stored version, so there is nothing to rebuild from and
        // the row keeps what it holds.
        return Ok(());
    };
    let created = provider_instant_text(newest.created_at.as_deref());
    let updated = provider_instant_text(newest.updated_at.as_deref());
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
    .bind(created)
    .bind(&newest.parser.parser_identifier)
    .bind(&newest.parser.parser_version)
    .bind(digest)
    .bind(&newest.project_external_id)
    .bind(updated)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Whether a retained export already has a revision of the conversation. It has none when a deleted
/// export had brought the same version before it.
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

/// The exports whose version of a conversation was history when they were imported.
type PastExports = HashSet<Uuid>;

/// Applies what the retained exports presented of an Artifact one after the other, as the importer
/// does: current content brings its names, and its new versions go after the ones that are there. An
/// export whose version of the conversation is history only puts missing versions before them.
async fn restore_artifact(
    tx: &mut Tx<'_>,
    id: Uuid,
    standings: &mut HashMap<Uuid, PastExports>,
) -> Result<(), PrivacyDeletionExecutionError> {
    let held = retained_versions(tx, ARTIFACT, id).await?;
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
        && !standings.contains_key(&conversation)
    {
        standings.insert(conversation, past_exports(tx, conversation).await?);
    }
    let past_exports = conversation.and_then(|conversation| standings.get(&conversation));
    let mut names: Option<ArtifactVersions> = None;
    let mut order: Vec<String> = Vec::new();
    for (export_id, _, snapshot) in held {
        let shown: ArtifactVersions = serde_json::from_value(snapshot)?;
        let past = past_exports.is_some_and(|past| past.contains(&export_id));
        let mut missing: Vec<String> = Vec::new();
        for version in &shown.versions {
            if !order.contains(version) && !missing.contains(version) {
                missing.push(version.clone());
            }
        }
        if past {
            missing.append(&mut order);
            order = missing;
        } else {
            order.append(&mut missing);
        }
        if names.is_none() || !past {
            names = Some(shown);
        }
    }
    let Some(names) = names else {
        return Ok(());
    };
    write_names(tx, id, &names).await?;
    order_versions(tx, id, &order).await
}

/// The retained exports whose version of the conversation the provider changed before the version
/// that was current when they arrived.
async fn past_exports(tx: &mut Tx<'_>, conversation_id: Uuid) -> Result<PastExports, sqlx::Error> {
    let clocks: Vec<(Uuid, Option<String>)> = sqlx::query_as(
        "select o.export_id, v.snapshot ->> 'updated_at'
         from claude_archive.export_observations o
         join claude_archive.exports e on e.export_id = o.export_id
         join claude_archive.entity_versions v
           on v.entity_kind = o.subject_kind and v.entity_id = o.subject_id
          and v.content_digest = o.content_digest
         where o.subject_kind = 'conversation' and o.subject_id = $1
         order by e.received_at, e.export_id",
    )
    .bind(conversation_id)
    .fetch_all(&mut **tx)
    .await?;
    let mut current: Option<String> = None;
    let mut past = PastExports::new();
    for (export_id, clock) in clocks {
        if changed_before(clock.as_deref(), current.as_deref()) {
            past.insert(export_id);
        } else {
            current = clock;
        }
    }
    Ok(past)
}

/// Numbers the versions of an Artifact in `order`. The index is unique at every moment, so all of
/// them first move behind the last one.
async fn order_versions(
    tx: &mut Tx<'_>,
    artifact_id: Uuid,
    order: &[String],
) -> Result<(), PrivacyDeletionExecutionError> {
    let stored: Vec<(String, i64)> = sqlx::query_as(
        "select external_version_id, version_index from claude_archive.artifact_versions
         where artifact_id = $1 order by version_index",
    )
    .bind(artifact_id)
    .fetch_all(&mut **tx)
    .await?;
    let numbered = order.iter().zip(0_i64..);
    if stored.len() == order.len()
        && stored
            .iter()
            .zip(numbered)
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

/// A project is `locally_backed_up` exactly when it has sources and all are verified, so the
/// removal of a source can change it (XR-021 CONTRACTS.md R4-02 rule 5).
async fn refresh_backup_status(tx: &mut Tx<'_>, accounts: &[Uuid]) -> Result<(), sqlx::Error> {
    sqlx::query(
        "update claude_archive.projects p set local_backup_status = case
             when exists (select 1 from claude_archive.project_sources s
                          where s.project_id = p.project_id)
              and not exists (select 1 from claude_archive.project_sources s
                              where s.project_id = p.project_id and not s.locally_backed_up)
             then 'locally_backed_up' else 'reference_only' end
         where p.account_id = any($1)",
    )
    .bind(accounts)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
