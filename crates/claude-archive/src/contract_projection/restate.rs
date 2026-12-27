//! States one unchanged project or conversation again.
//!
//! Edge asks for it when a user brings a deleted item back to the library, and Knowledge consumes the
//! fact. An import that
//! reads the same content is no news and queues nothing, so this path builds the fact from the
//! stored rows and queues it past that comparison.

use ratatoskr_identifiers::{TenantRef, UserId, WireTimestamp};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::loaders::{conversation_size, load_projects};
use super::reannounce::{RetainedImport, earliest_retained};
use super::{Omitted, claude};
use crate::{ArchiveEventFact, ArchiveOutbox, Database, ReparseError};

/// The families of sources that Edge can ask for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
pub enum SourceFamily {
    /// A conversation, by its `ai_conversation_id`.
    #[serde(rename = "ai_archive_conversation")]
    Conversation,
    /// A project, by its `ai_project_id`.
    #[serde(rename = "ai_archive_project")]
    Project,
}

/// What came of a request to state one source again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Restatement {
    /// The fact with the present content is queued.
    Stated,
    /// The archive holds the source, and announces it to nobody or not to this user, or its fact is
    /// larger than the event limit.
    Unavailable,
    /// The account holds no such source.
    NotFound,
}

impl Database {
    /// Queues the fact of one source of `account_id` again, for the Platform user `user` that the
    /// configuration maps to the account. `max_event_bytes` is the limit of the importer.
    ///
    /// # Errors
    ///
    /// [`ReparseError`] when the database fails, or when an import or a deletion of the account
    /// takes longer than five seconds. Nothing is queued then.
    pub async fn restate_source(
        &self,
        (user, account_id): (Uuid, Uuid),
        (family, source_id): (SourceFamily, Uuid),
        max_event_bytes: usize,
    ) -> Result<Restatement, ReparseError> {
        let mut transaction = self.pool().begin().await?;
        // An import and a deletion hold this lock while they change what the fact says. An import
        // can take minutes, so the caller gets a refusal that it can retry instead of a long wait.
        sqlx::query("set local lock_timeout = '5s'")
            .execute(&mut *transaction)
            .await?;
        sqlx::query("select pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(account_id.to_string())
            .execute(&mut *transaction)
            .await?;
        let (kind, held) = match family {
            SourceFamily::Conversation => (
                "conversation",
                "select exists (select 1 from claude_archive.conversations
                                where conversation_id = $1 and account_id = $2)",
            ),
            SourceFamily::Project => (
                "project",
                "select exists (select 1 from claude_archive.projects
                                where project_id = $1 and account_id = $2)",
            ),
        };
        let held: bool = sqlx::query_scalar(held)
            .bind(source_id)
            .bind(account_id)
            .fetch_one(&mut *transaction)
            .await?;
        if !held {
            return Ok(Restatement::NotFound);
        }
        let now = WireTimestamp::now();
        let evidence = earliest_retained(&mut transaction, kind, &[source_id]).await?;
        let Some(export_id) = evidence.into_keys().next() else {
            return Ok(Restatement::Unavailable);
        };
        // The archive that is the evidence went to the owner of its time. After a changed mapping
        // that is another user, who must not get a fact that this one asked for.
        let owner = TenantRef::of_user(UserId(user));
        let import = RetainedImport::load(&mut transaction, export_id, now).await?;
        let Some(import) = import.filter(|import| import.owner == owner) else {
            return Ok(Restatement::Unavailable);
        };
        let content = present_fact(
            &mut transaction,
            (&import, export_id),
            (family, source_id),
            max_event_bytes,
        )
        .await?;
        let Some(fact) = content else {
            return Ok(Restatement::Unavailable);
        };
        if fact.wire_len(now)? > max_event_bytes {
            return Ok(Restatement::Unavailable);
        }
        ArchiveOutbox::enqueue_restated_in(&mut transaction, &fact, now).await?;
        transaction.commit().await?;
        Ok(Restatement::Stated)
    }
}

/// The fact of the source as its row now stands, or `None` when an import would not announce it.
async fn present_fact(
    transaction: &mut Transaction<'_, Postgres>,
    (import, export_id): (&RetainedImport, Uuid),
    (family, source_id): (SourceFamily, Uuid),
    max_event_bytes: usize,
) -> Result<Option<ArchiveEventFact>, ReparseError> {
    let provider = claude()?;
    match family {
        SourceFamily::Project => load_projects(
            transaction,
            export_id,
            &provider,
            &mut Omitted::default(),
            Some(&[source_id]),
        )
        .await?
        .pop()
        .map(|record| import.project_fact(&provider, record))
        .transpose(),
        SourceFamily::Conversation => {
            // Too large without its attachments already, so it is not loaded.
            if conversation_size(transaction, source_id).await?.bytes > max_event_bytes {
                return Ok(None);
            }
            let conversation = import
                .conversation(transaction, &provider, source_id, max_event_bytes)
                .await?;
            Ok(conversation.map(|loaded| import.conversation_fact(&provider, loaded)))
        }
    }
}
