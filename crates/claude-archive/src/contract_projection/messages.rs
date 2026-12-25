//! The persisted messages of one conversation as contract messages.

use ratatoskr_ai_archive_contracts::{AiToolCall, AiToolName, AiToolOutcome, AiToolResult};

use super::attachments::{self, Attachment, AttachmentText};
use super::loaders::{conversation_size, timestamp_text};
use super::*;

const ROLE_WARNING_CODE: &str = "ai_archive.message_role_unrepresentable";

type MessageRow = (
    Uuid,
    Option<String>,
    Option<Uuid>,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);
/// Message, kind, body, payload, then the size of the text of an attachment, its name and the text.
type PartRow = (
    Uuid,
    String,
    Option<String>,
    Option<serde_json::Value>,
    Option<i32>,
    Option<String>,
    Option<String>,
);

pub(super) struct Messages {
    pub(super) items: Vec<AiMessage>,
    pub(super) warnings: Vec<WarningEnvelope>,
    /// The attachments with text. Each has a withheld part in its message for now.
    pub(super) attachments: Vec<Attachment>,
}

/// The message rows of one conversation in presentation order.
const MESSAGE_ROWS: &str = concat!(
    "select message_id, external_message_id, parent_message_id, role, model,
            to_char(provider_created_at at time zone 'UTC', ",
    timestamp_text!(),
    "),
            parser_name, parser_version
     from claude_archive.messages where conversation_id = $1
     order by source_ordinal nulls last, first_seen_at, message_id"
);

/// The messages of one conversation in presentation order, or `None` when a row has no stamp.
///
/// A message whose provider role is `internal` or unknown has no contract author role: it is left
/// out, the conversation records one warning, and its children are re-parented to the nearest
/// represented ancestor.
pub(super) async fn load_messages(
    transaction: &mut Transaction<'_, Postgres>,
    conversation_id: Uuid,
    max_event_bytes: usize,
) -> Result<Option<Messages>, ReparseError> {
    let rows: Vec<MessageRow> = sqlx::query_as(MESSAGE_ROWS)
        .bind(conversation_id)
        .fetch_all(&mut **transaction)
        .await?;
    let message_ids: Vec<Uuid> = rows.iter().map(|row| row.0).collect();
    let own = conversation_size(transaction, conversation_id).await?.bytes;
    let room = max_event_bytes.saturating_sub(own);
    let mut parts = load_parts(transaction, &message_ids, room).await?;
    let parents: HashMap<Uuid, Option<Uuid>> = rows.iter().map(|row| (row.0, row.2)).collect();
    let represented: HashSet<Uuid> = rows
        .iter()
        .filter(|row| author_role(&row.3).is_some())
        .map(|row| row.0)
        .collect();
    let externals: HashMap<Uuid, EntityLocalId> = rows
        .iter()
        .filter_map(|row| {
            let id = row
                .1
                .as_deref()
                .and_then(|value| EntityLocalId::parse(value).ok());
            id.map(|id| (row.0, id))
        })
        .collect();
    let mut messages = Vec::new();
    let mut attachments = Vec::new();
    let mut left_out = false;
    for (message_id, _, parent, role, model, created, name, version) in &rows {
        let Some(author_role) = author_role(role) else {
            left_out = true;
            continue;
        };
        let Some((parser_name, parser_version)) = stamp(name.clone(), version.clone())? else {
            tracing::warn!(
                class = "message_unstamped",
                "a message row has no parser stamp"
            );
            return Ok(None);
        };
        let Some(external) = externals.get(message_id) else {
            tracing::warn!(
                class = "message_unidentified",
                "a message row has no usable provider id"
            );
            return Ok(None);
        };
        let mut ancestor = *parent;
        let mut hops = 0_usize;
        while let Some(candidate) = ancestor {
            if represented.contains(&candidate) || hops > rows.len() {
                break;
            }
            ancestor = parents.get(&candidate).copied().flatten();
            hops += 1;
        }
        let MessageParts { parts, texts } = parts.remove(message_id).unwrap_or_default();
        attachments.extend(texts.into_iter().map(|(part, text)| Attachment {
            message: messages.len(),
            part,
            text,
        }));
        messages.push(AiMessage {
            external_message_id: external.clone(),
            author_role,
            parent_message_id: ancestor
                .filter(|candidate| represented.contains(candidate))
                .and_then(|candidate| externals.get(&candidate).cloned()),
            parts,
            model: model
                .as_deref()
                .and_then(|value| AiModelName::parse(value).ok()),
            provider_created_at: instant(created.clone()),
            parser_name,
            parser_version,
            extensions: Extensions::new(),
        });
    }
    let warnings = if left_out {
        warning(
            ROLE_WARNING_CODE,
            "A message with an author role the contract cannot represent was left out.",
        )
        .into_iter()
        .collect()
    } else {
        Vec::new()
    };
    Ok(Some(Messages {
        items: messages,
        warnings,
        attachments,
    }))
}

/// The parts of one message, and the texts of its attachments by the place of their part.
#[derive(Default)]
struct MessageParts {
    parts: Vec<AiContentPart>,
    texts: Vec<(usize, AttachmentText)>,
}

/// Reads the parts of these messages. Of the attachments it reads only as much text as can be in
/// one fact, the smallest texts first: together they can be larger than the memory of the process.
async fn load_parts(
    transaction: &mut Transaction<'_, Postgres>,
    message_ids: &[Uuid],
    room: usize,
) -> Result<HashMap<Uuid, MessageParts>, ReparseError> {
    let rows: Vec<PartRow> = sqlx::query_as(
        "with sized as (
             select content_part_id,
                    sum(least(octet_length(payload ->> 'extracted_content'), $2))
                        over (order by octet_length(payload ->> 'extracted_content'),
                                       array_position($1, message_id), part_index) as total
             from claude_archive.content_parts
             where message_id = any($1) and part_kind = 'attachment'
               and jsonb_typeof(payload -> 'extracted_content') = 'string'
         )
         select p.message_id, p.part_kind, p.body,
                case when p.payload is null or p.part_kind = 'unknown' then p.payload
                     when p.part_kind in ('tool_call', 'tool_result') then jsonb_build_object(
                         'id', coalesce(p.payload -> 'tool_use_id', p.payload -> 'id'),
                         'name', p.payload -> 'name', 'is_error', p.payload -> 'is_error')
                     else jsonb_build_object('byte_size', octet_length(p.payload::text)) end,
                case when s.content_part_id is not null
                     then octet_length(p.payload ->> 'extracted_content') end,
                case when s.content_part_id is not null
                     then left(p.payload ->> 'file_name', $4) end,
                case when s.total <= $3 then left(p.payload ->> 'extracted_content', $2) end
         from claude_archive.content_parts p
         left join sized s on s.content_part_id = p.content_part_id
         where p.message_id = any($1) order by p.message_id, p.part_index",
    )
    .bind(message_ids)
    .bind(i32::try_from(AiText::MAX_LEN).unwrap_or(i32::MAX))
    .bind(i64::try_from(room).unwrap_or(i64::MAX))
    .bind(attachments::NAME_CHARACTERS)
    .fetch_all(&mut **transaction)
    .await?;
    let mut parts: HashMap<Uuid, MessageParts> = HashMap::new();
    for (message_id, kind, body, payload, text_bytes, name, text) in rows {
        let entry = parts.entry(message_id).or_default();
        if let Some(bytes) = text_bytes.and_then(|bytes| usize::try_from(bytes).ok())
            && bytes > 0
        {
            let text = AttachmentText { bytes, name, text };
            entry.texts.push((entry.parts.len(), text));
        }
        match payload {
            Some(payload) => entry.parts.push(content_part(&kind, payload)),
            None => entry
                .parts
                .extend(prose_parts(&kind, body.as_deref().unwrap_or_default())),
        }
    }
    Ok(parts)
}

fn author_role(role: &str) -> Option<AiAuthorRole> {
    match role {
        "user" => Some(AiAuthorRole::User),
        "assistant" => Some(AiAuthorRole::Assistant),
        "system" => Some(AiAuthorRole::System),
        "tool" => Some(AiAuthorRole::Tool),
        _ => None,
    }
}

/// One persisted block that is not prose as a contract part. A part the contract grammar cannot hold travels
/// verbatim as an unknown part instead of being dropped or rewritten.
///
/// The block is named without its content. The text of an attachment comes after, see
/// [`attachments::insert`].
fn content_part(kind: &str, payload: serde_json::Value) -> AiContentPart {
    if kind == "unknown" {
        return AiContentPart::Unknown(payload);
    }
    let field = |name: &str| payload.get(name).and_then(serde_json::Value::as_str);
    let tool_call_id = field("id").and_then(|id| EntityLocalId::parse(id).ok());
    let tool_name = field("name").and_then(|name| AiToolName::parse(name).ok());
    match (kind, tool_name) {
        ("tool_call", Some(tool_name)) => AiContentPart::ToolCall {
            tool_call: AiToolCall {
                tool_call_id,
                tool_name,
            },
        },
        ("tool_result", _) => AiContentPart::ToolResult {
            tool_result: AiToolResult {
                tool_call_id,
                outcome: if payload.get("is_error") == Some(&serde_json::Value::Bool(true)) {
                    AiToolOutcome::Failed
                } else {
                    AiToolOutcome::Succeeded
                },
                output_text: None,
            },
        },
        _ => AiContentPart::Unknown(serde_json::json!({
            "part_kind": "withheld_part",
            "source_kind": kind,
            "byte_size": payload.get("byte_size"),
        })),
    }
}

/// The whole prose of one block, as many parts as it needs. The archive keeps the text as it came.
fn prose_parts(kind: &str, text: &str) -> Vec<AiContentPart> {
    let text = representable(text);
    let mut rest = text.as_str();
    let mut parts = Vec::new();
    while let Some((part, after)) = split_long(rest) {
        parts.push(prose_part(kind, part));
        rest = after;
    }
    parts.push(prose_part(kind, rest));
    parts
}

/// The text of a field that the contract has once: the start of it when it is too long, and nothing
/// for an empty text.
pub(super) fn field_text(text: &str) -> Option<AiText> {
    let text = representable(text);
    let start = split_long(&text).map_or(text.as_str(), |(start, _)| start);
    AiText::parse(start).ok()
}

/// The next part of a text that one part cannot hold, and what comes after it.
///
/// The cut is after the last white space that fits, because a reader puts a line break between two
/// parts and that would split a word. A text without white space is cut at a character.
fn split_long(text: &str) -> Option<(&str, &str)> {
    if text.len() <= AiText::MAX_LEN {
        return None;
    }
    let (head, _) = text.split_at_checked(text.floor_char_boundary(AiText::MAX_LEN))?;
    text.split_at_checked(match head.trim_end_matches(|c: char| !c.is_whitespace()) {
        "" => head.len(),
        words => words.len(),
    })
}

/// `text` with a space for each control character that the contract refuses. It takes line breaks
/// and tabs.
pub(super) fn representable(text: &str) -> String {
    text.replace(
        |c: char| c.is_ascii_control() && !matches!(c, '\n' | '\r' | '\t'),
        " ",
    )
}

fn prose_part(kind: &str, text: &str) -> AiContentPart {
    match (kind, AiText::parse(text)) {
        ("text", Ok(text)) => AiContentPart::Text { text },
        ("markdown", Ok(markdown)) => AiContentPart::Markdown { markdown },
        _ => AiContentPart::Unknown(serde_json::json!({
            "part_kind": "unrepresentable_part",
            "source_kind": kind,
            "text": text,
        })),
    }
}
