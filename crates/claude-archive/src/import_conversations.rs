//! Writes the conversations that an import or a reparse reads.
//!
//! An export that was received last changes the rows by its own content. Everything else is written
//! again from the versions of all exports ([`crate::record_restore`]), with the same result.

use std::collections::{BTreeSet, HashSet};

use uuid::Uuid;

use crate::Conversation;
use crate::conversation_messages::{
    mark_messages_read, persist_messages, record_revision, stored_messages,
};
use crate::entity_versions::{self, CONVERSATION, Reading, changed_before, conversation_digest};
use crate::initial_import::ExportRecord;
use crate::provider_time::provider_instant_text;
use crate::record_restore::{is_last_received, restore_conversation};
use crate::reparse::ReparseError;

type Tx<'a> = sqlx::Transaction<'a, sqlx::Postgres>;

/// What writing the conversations of a record found.
#[derive(Debug, Default)]
pub(crate) struct WrittenConversations {
    /// The provider ids of those of which the same export already brought later content.
    pub(crate) repeated: BTreeSet<String>,
    /// Those that were written again from all exports, so their Artifacts must be too.
    pub(crate) rebuilt: BTreeSet<Uuid>,
}

/// Writes each conversation of `record` that the export did not present with this content before.
pub(crate) async fn apply_conversations(
    tx: &mut Tx<'_>,
    record: &ExportRecord,
) -> Result<WrittenConversations, ReparseError> {
    let mut written = WrittenConversations::default();
    for parsed in &record.parsed.conversations {
        let digest = conversation_digest(parsed)?;
        let held = held_conversation(tx, record, parsed, &digest).await?;
        if let Some(held) = held.as_ref().filter(|held| held.is_presented) {
            read_again(tx, record.export_id, held.id, parsed).await?;
            continue;
        }
        let Some(held) = held else {
            write_next(tx, record, parsed, &digest, None).await?;
            continue;
        };
        let subject = (CONVERSATION, held.id);
        let before = entity_versions::earlier_reading(tx, record.export_id, subject).await?;
        if before.is_none() && is_last_received(tx, record.export_id, subject).await? {
            write_next(tx, record, parsed, &digest, Some(&held)).await?;
            continue;
        }
        let read_before = before.is_some();
        let (version, is_latest) = with_earlier_reading(parsed, before.as_ref())?;
        if !is_latest {
            written.repeated.insert(parsed.external_id.clone());
        }
        let digest = conversation_digest(&version)?;
        if before.is_some_and(|before| before.digest == digest) {
            read_again(tx, record.export_id, held.id, parsed).await?;
            continue;
        }
        let known = is_known(tx, held.id, &digest).await?;
        present(tx, record.export_id, held.id, &version, &digest).await?;
        if read_before && !known {
            record_revision(tx, record.export_id, held.id, &version).await?;
        }
        restore_conversation(tx, held.id).await?;
        mark_messages_read(tx, record.export_id, held.id, parsed).await?;
        written.rebuilt.insert(held.id);
    }
    Ok(written)
}

/// The version that an export presents once `parsed` is read, and whether its header is that of
/// `parsed`.
///
/// An export has one version of a record. Of two copies in one archive the later `updated_at`
/// counts, and a newer reading replaces an earlier one. The messages that only the other one has
/// are added, so no text is lost and a deletion can write them again.
fn with_earlier_reading(
    parsed: &Conversation,
    before: Option<&Reading>,
) -> Result<(Conversation, bool), serde_json::Error> {
    let Some(before) = before else {
        return Ok((parsed.clone(), true));
    };
    let earlier: Conversation = serde_json::from_value(before.snapshot.clone())?;
    let is_latest = !(before.read_now
        && changed_before(parsed.updated_at.as_deref(), earlier.updated_at.as_deref()));
    let (mut version, other) = if is_latest {
        (parsed.clone(), earlier)
    } else {
        (earlier, parsed.clone())
    };
    let known: HashSet<String> = version
        .messages
        .iter()
        .map(|message| message.external_id.clone())
        .collect();
    version.messages.extend(
        other
            .messages
            .into_iter()
            .filter(|message| !known.contains(&message.external_id)),
    );
    Ok((version, is_latest))
}

/// The row of a conversation that the account already has.
struct Held {
    id: Uuid,
    /// Whether the export already presented this content.
    is_presented: bool,
    /// Whether the provider changed the content of the row after this one.
    is_later: bool,
    /// Whether the row holds this version now.
    is_shown: bool,
}

async fn held_conversation(
    tx: &mut Tx<'_>,
    record: &ExportRecord,
    parsed: &Conversation,
    digest: &str,
) -> Result<Option<Held>, sqlx::Error> {
    let found: Option<(Uuid, bool, bool, bool)> = sqlx::query_as(
        "select c.conversation_id,
                exists (select 1 from claude_archive.export_observations o
                        where o.export_id = $3 and o.subject_kind = 'conversation'
                          and o.subject_id = c.conversation_id and o.content_digest = $4),
                coalesce(c.provider_updated_at > $5::timestamptz, false),
                c.content_digest is not distinct from $4
         from claude_archive.conversations c
         where c.account_id = $1 and c.external_conversation_id = $2",
    )
    .bind(record.account_id)
    .bind(&parsed.external_id)
    .bind(record.export_id)
    .bind(digest)
    .bind(provider_instant_text(parsed.updated_at.as_deref()))
    .fetch_optional(&mut **tx)
    .await?;
    Ok(found.map(|(id, is_presented, is_later, is_shown)| Held {
        id,
        is_presented,
        is_later,
        is_shown,
    }))
}

/// Whether any archive showed the version `digest`.
async fn is_known(tx: &mut Tx<'_>, id: Uuid, digest: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "select exists (select 1 from claude_archive.entity_versions
                        where entity_kind = 'conversation' and entity_id = $1
                          and content_digest = $2)",
    )
    .bind(id)
    .bind(digest)
    .fetch_one(&mut **tx)
    .await
}

async fn read_again(
    tx: &mut Tx<'_>,
    export_id: Uuid,
    id: Uuid,
    parsed: &Conversation,
) -> Result<(), sqlx::Error> {
    entity_versions::read_again(tx, export_id, (CONVERSATION, id)).await?;
    mark_messages_read(tx, export_id, id, parsed).await
}

async fn present(
    tx: &mut Tx<'_>,
    export_id: Uuid,
    id: Uuid,
    version: &Conversation,
    digest: &str,
) -> Result<(), ReparseError> {
    let snapshot = serde_json::to_string(version)?;
    entity_versions::present(tx, export_id, CONVERSATION, id, (digest, snapshot), &[]).await?;
    Ok(())
}

/// Writes the content of the export that was received last. Content that the provider changed
/// before that of the row only adds the messages that are missing.
async fn write_next(
    tx: &mut Tx<'_>,
    record: &ExportRecord,
    parsed: &Conversation,
    digest: &str,
    held: Option<&Held>,
) -> Result<(), ReparseError> {
    let past = held.filter(|held| held.is_later);
    let (id, new_version, kept) = match past {
        Some(held) => (
            held.id,
            !is_known(tx, held.id, digest).await?,
            stored_messages(tx, held.id).await?,
        ),
        None => (
            write_current(tx, record, parsed, digest).await?,
            !held.is_some_and(|held| held.is_shown),
            HashSet::new(),
        ),
    };
    present(tx, record.export_id, id, parsed, digest).await?;
    persist_messages(tx, record.export_id, id, parsed, &kept).await?;
    if new_version {
        record_revision(tx, record.export_id, id, parsed).await?;
    }
    Ok(())
}

/// Writes the shared conversation row. The parser stamp changes with the content only, so a newer
/// parser that reads identical content leaves the published content digest stable.
async fn write_current(
    tx: &mut Tx<'_>,
    record: &ExportRecord,
    parsed: &Conversation,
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
