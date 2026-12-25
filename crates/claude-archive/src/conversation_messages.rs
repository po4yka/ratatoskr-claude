//! The messages of a conversation and the revision that records a change of it.
//!
//! An import, a reparse and the restore after a privacy deletion write the messages through
//! [`persist_messages`], so all three end with the same rows.

use std::collections::{BTreeMap, HashSet};

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::provider_time::provider_instant_text;
use crate::reparse::ReparseError;
use crate::{ContentPart, Conversation, Message};

type Tx<'a> = Transaction<'a, Postgres>;

/// The provider ids of the messages a conversation holds.
pub(crate) async fn stored_messages(
    tx: &mut Tx<'_>,
    conversation_id: Uuid,
) -> Result<HashSet<String>, sqlx::Error> {
    let ids: Vec<String> = sqlx::query_scalar(
        "select external_message_id from claude_archive.messages
         where conversation_id = $1 and external_message_id is not null",
    )
    .bind(conversation_id)
    .fetch_all(&mut **tx)
    .await?;
    Ok(ids.into_iter().collect())
}

/// Records that this transaction read the messages of `parsed` in the export again, by which a
/// reparse tells the ones that its parser does not read.
pub(crate) async fn mark_messages_read(
    tx: &mut Tx<'_>,
    export_id: Uuid,
    conversation_id: Uuid,
    parsed: &Conversation,
) -> Result<(), sqlx::Error> {
    let read: Vec<&str> = parsed
        .messages
        .iter()
        .map(|message| message.external_id.as_str())
        .collect();
    sqlx::query(
        "update claude_archive.export_observations o set observed_at = now()
         from claude_archive.messages m
         where o.export_id = $1 and o.subject_kind = 'message' and o.subject_id = m.message_id
           and m.conversation_id = $2 and m.external_message_id = any($3)",
    )
    .bind(export_id)
    .bind(conversation_id)
    .bind(&read)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Makes each message of `conversation` exactly what the conversation says: role, model, time,
/// parent and parts. Messages it does not hold stay as they are.
///
/// A message in `kept` belongs to later content: it is only recorded as observed. Equal content
/// changes no row but the time of the last observation. The parser stamp of a message changes with its content only, so an equal message publishes nothing.
pub(crate) async fn persist_messages(
    tx: &mut Tx<'_>,
    export_id: Uuid,
    conversation_id: Uuid,
    conversation: &Conversation,
    kept: &HashSet<String>,
) -> Result<(), ReparseError> {
    let mut message_ids = BTreeMap::new();
    let mut changed = HashSet::new();
    for (ordinal, message) in conversation.messages.iter().enumerate() {
        let message_id = if kept.contains(&message.external_id) {
            sqlx::query_scalar(
                "select message_id from claude_archive.messages
                 where conversation_id = $1 and external_message_id = $2",
            )
            .bind(conversation_id)
            .bind(&message.external_id)
            .fetch_one(&mut **tx)
            .await?
        } else {
            let (id, differs) = write_message(tx, conversation_id, ordinal, message).await?;
            if write_parts(tx, id, &message.content).await? || differs {
                changed.insert(id);
            }
            id
        };
        message_ids.insert(message.external_id.as_str(), message_id);
        sqlx::query(
            "insert into claude_archive.export_observations (export_id, subject_kind, subject_id)
             values ($1, 'message', $2) on conflict do nothing",
        )
        .bind(export_id)
        .bind(message_id)
        .execute(&mut **tx)
        .await?;
    }
    for message in &conversation.messages {
        let Some(message_id) = message_ids
            .get(message.external_id.as_str())
            .filter(|_| !kept.contains(&message.external_id))
        else {
            continue;
        };
        let parent = message
            .parent_external_id
            .as_deref()
            .and_then(|parent| message_ids.get(parent));
        let moved = sqlx::query(
            "update claude_archive.messages set parent_message_id = $2
             where message_id = $1 and parent_message_id is distinct from $2",
        )
        .bind(message_id)
        .bind(parent)
        .execute(&mut **tx)
        .await?
        .rows_affected();
        if moved > 0 || changed.contains(message_id) {
            sqlx::query(
                "update claude_archive.messages set parser_name = $2, parser_version = $3
                 where message_id = $1",
            )
            .bind(message_id)
            .bind(&message.parser.parser_identifier)
            .bind(&message.parser.parser_version)
            .execute(&mut **tx)
            .await?;
        }
    }
    Ok(())
}

/// Writes the row of one message and returns its id and whether its content differs from what the
/// row held. The place that its first import gave it stays, because a cursor of the reading routes
/// names it.
async fn write_message(
    tx: &mut Tx<'_>,
    conversation_id: Uuid,
    ordinal: usize,
    message: &Message,
) -> Result<(Uuid, bool), sqlx::Error> {
    let role = match message.role.as_str() {
        "user" | "assistant" | "system" | "tool" | "internal" => message.role.as_str(),
        _ => "unknown",
    };
    let created = provider_instant_text(message.created_at.as_deref());
    let differs: Option<bool> = sqlx::query_scalar(
        "select (role, model, provider_created_at) is distinct from ($3, $4, $5::timestamptz)
         from claude_archive.messages where conversation_id = $1 and external_message_id = $2",
    )
    .bind(conversation_id)
    .bind(&message.external_id)
    .bind(role)
    .bind(&message.model)
    .bind(&created)
    .fetch_optional(&mut **tx)
    .await?;
    let id = sqlx::query_scalar(
        "insert into claude_archive.messages
         (message_id, conversation_id, external_message_id, role, model, provider_created_at,
          source_ordinal, parser_name, parser_version)
         values ($1, $2, $3, $4, $5, $6::timestamptz, $7, $8, $9)
         on conflict (conversation_id, external_message_id) do update set
             role = excluded.role, model = excluded.model,
             provider_created_at = excluded.provider_created_at,
             source_ordinal = coalesce(claude_archive.messages.source_ordinal,
                                       excluded.source_ordinal),
             last_seen_at = now()
         returning message_id",
    )
    .bind(Uuid::now_v7())
    .bind(conversation_id)
    .bind(&message.external_id)
    .bind(role)
    .bind(&message.model)
    .bind(created)
    .bind(i32::try_from(ordinal).unwrap_or(i32::MAX))
    .bind(&message.parser.parser_identifier)
    .bind(&message.parser.parser_version)
    .fetch_one(&mut **tx)
    .await?;
    Ok((id, differs.unwrap_or(true)))
}

/// Makes the parts of a message exactly `parts` and returns whether that changed any. An equal part
/// keeps its id and a changed one gets a new id, by which a cursor inside its text shows as stale.
async fn write_parts(
    tx: &mut Tx<'_>,
    message_id: Uuid,
    parts: &[ContentPart],
) -> Result<bool, sqlx::Error> {
    let mut rows = 0;
    for (index, part) in parts.iter().enumerate() {
        let (kind, body, payload) = match part {
            ContentPart::Text { text, .. } => ("text", Some(text.as_str()), None),
            ContentPart::Markdown { markdown, .. } => ("markdown", Some(markdown.as_str()), None),
            ContentPart::Block { block, raw, .. } => (block.as_str(), None, Some(raw)),
            ContentPart::Unknown { raw, .. } => ("unknown", None, Some(raw)),
        };
        rows += sqlx::query(
            "insert into claude_archive.content_parts as p
             (content_part_id, message_id, part_index, part_kind, body, payload)
             values ($1, $2, $3, $4, $5, $6)
             on conflict (message_id, part_index) do update set
                 content_part_id = excluded.content_part_id, part_kind = excluded.part_kind, body = excluded.body, payload = excluded.payload,
                 blob_ref = null, mime_type = null
             where (p.part_kind, p.body, p.payload, p.blob_ref, p.mime_type)
                   is distinct from (excluded.part_kind, excluded.body, excluded.payload, null, null)",
        )
        .bind(Uuid::now_v7())
        .bind(message_id)
        .bind(i32::try_from(index).unwrap_or(i32::MAX))
        .bind(kind)
        .bind(body)
        .bind(payload)
        .execute(&mut **tx)
        .await?
        .rows_affected();
    }
    rows += sqlx::query(
        "delete from claude_archive.content_parts where message_id = $1 and part_index >= $2",
    )
    .bind(message_id)
    .bind(i32::try_from(parts.len()).unwrap_or(i32::MAX))
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows > 0)
}

/// Records that `export_id` brought a version of the conversation that changed it, or that no
/// archive had shown before.
pub(crate) async fn record_revision(
    tx: &mut Tx<'_>,
    export_id: Uuid,
    conversation_id: Uuid,
    conversation: &Conversation,
) -> Result<(), sqlx::Error> {
    let parser = format!(
        "{}@{}",
        conversation.parser.parser_identifier, conversation.parser.parser_version
    );
    sqlx::query(
        "insert into claude_archive.revisions
         (revision_id, subject_kind, subject_id, export_id, revision_index, raw_record)
         select $1, 'conversation', $2, $3, coalesce(max(revision_index), -1) + 1, $4
         from claude_archive.revisions
         where subject_kind = 'conversation' and subject_id = $2",
    )
    .bind(Uuid::now_v7())
    .bind(conversation_id)
    .bind(export_id)
    .bind(serde_json::json!({
        "external_id": conversation.external_id,
        "title": conversation.title,
        "parser": parser,
    }))
    .execute(&mut **tx)
    .await?;
    Ok(())
}
