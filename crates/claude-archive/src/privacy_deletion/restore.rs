//! Puts the records a deletion keeps back to what the retained exports hold (XR-021 CONTRACTS.md
//! R4-03).
//!
//! A project, a document of it, a conversation or an Artifact is one shared row. Deleting an export
//! must not leave content behind that only this export presented, so the records that the deleted
//! exports also observed are written again from the versions that the retained exports name
//! ([`crate::record_restore`]). One thing stays outside: a revision that a retained export has
//! keeps its number.

use std::collections::BTreeSet;

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::PrivacyDeletionExecutionError;
use crate::entity_versions::{ARTIFACT, CONVERSATION, PROJECT};
use crate::record_restore::{
    PastExports, restore_artifact, restore_conversation, restore_project, restore_sources,
};

type Tx<'a> = Transaction<'a, Postgres>;

/// Restores every surviving project, conversation and Artifact that a deleted export observed or
/// that keeps content no retained export presented, with the documents of the projects, refreshes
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
    for id in kept(tx, request_id, PROJECT, accounts).await? {
        restore_project(tx, id).await?;
        // The blobs that a row no longer names are in the inventory of the deletion.
        restore_sources(tx, id, &mut BTreeSet::new()).await?;
    }
    for id in kept(tx, request_id, CONVERSATION, accounts).await? {
        restore_conversation(tx, id).await?;
    }
    let mut past = PastExports::default();
    for id in kept(tx, request_id, ARTIFACT, accounts).await? {
        restore_artifact(tx, id, &mut past, &mut BTreeSet::new()).await?;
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
                             and a.account_id = any($1))
                or exists (select 1 from claude_archive.project_sources s
                           join claude_archive.projects p on p.project_id = s.project_id
                           where v.entity_kind = 'project_source' and s.source_id = v.entity_id
                             and p.account_id = any($1)))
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

/// The records of one kind that must be written again: [`survivors`] and [`stale`] ones.
async fn kept(
    tx: &mut Tx<'_>,
    request_id: Uuid,
    kind: &str,
    accounts: &[Uuid],
) -> Result<BTreeSet<Uuid>, sqlx::Error> {
    let mut ids: BTreeSet<Uuid> = stale(tx, kind, accounts).await?.into_iter().collect();
    ids.extend(survivors(tx, request_id, kind).await?);
    Ok(ids)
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
