//! Conversations, their messages and the parts of a message.

use std::collections::HashMap;

use ratatoskr_identifiers::WireTimestamp;
use serde::Serialize;
use uuid::Uuid;

use super::{
    Key, Library, LibraryError, Page, TEXT_PAGE_BYTES, TextFormat, TextPage, instant, micros,
    named_row, page_of, short, text_page, wire,
};

/// The JSON size of the start of a part inside a page of messages.
const PART_START_BYTES: usize = 8 * 1024;
/// What the parts of a page of messages may take together.
const PAGE_BYTES: usize = 160 * 1024;
/// What the names and numbers of one part take at most, its short name included.
const PART_FRAME_BYTES: usize = 1300;

/// The text of a content part. Only prose and the texts named here have a plain form.
macro_rules! part_text {
    () => {
        "coalesce(p.body,
                  case p.part_kind when 'thinking' then p.payload ->> 'thinking'
                                   when 'attachment' then p.payload ->> 'extracted_content' end,
                  p.payload::text)"
    };
}
/// Whether [`part_text`] is plain.
macro_rules! part_is_plain {
    () => {
        "(p.body is not null
          or p.part_kind = 'thinking' and p.payload ->> 'thinking' is not null
          or p.part_kind = 'attachment' and p.payload ->> 'extracted_content' is not null)"
    };
}
/// The tool or file that a block names.
macro_rules! part_name {
    () => {
        "left(coalesce(p.payload ->> 'name', p.payload ->> 'file_name', p.payload ->> 'title'), 1001)"
    };
}
macro_rules! conversation_columns {
    () => {
        concat!(
            "c.conversation_id, left(c.title, 1001), c.project_id, c.upstream_state, ",
            micros!("c.provider_created_at"),
            ", ",
            micros!("c.provider_updated_at"),
            ", ",
            micros!("c.listed_at")
        )
    };
}

/// One conversation in a listing.
#[derive(Debug, Serialize)]
pub struct Conversation {
    /// The identity with which the published facts name the conversation.
    pub source_id: Uuid,
    /// The title that the provider gave.
    pub title: Option<String>,
    /// The project, when it was imported.
    pub project_id: Option<Uuid>,
    /// When the conversation began, as the export says.
    pub created_at: Option<WireTimestamp>,
    /// When the conversation last changed, as the export says.
    pub updated_at: Option<WireTimestamp>,
    /// What the archive knows about the original.
    pub upstream_state: String,
}

/// One conversation on its own.
#[derive(Debug, Serialize)]
pub struct ConversationDetail {
    /// The fields of the listing.
    #[serde(flatten)]
    pub conversation: Conversation,
    /// How many messages the archive holds, all branches together.
    pub message_count: i64,
}

/// One message with the start of its content.
#[derive(Debug, Serialize)]
pub struct Message {
    /// The identity of the message.
    pub message_id: Uuid,
    /// The message that this one follows. Two messages with one parent are two branches.
    pub parent_message_id: Option<Uuid>,
    /// Who wrote it.
    pub role: String,
    /// When it was written, as the export says.
    pub created_at: Option<WireTimestamp>,
    /// How many parts the message has.
    pub part_count: i64,
    /// The first parts, all of them unless the page is full.
    #[serde(skip)]
    pub parts: Vec<Part>,
}

/// One part of a message.
#[derive(Debug)]
pub struct Part {
    /// The place of the part in its message.
    pub index: i32,
    /// What the part is.
    pub kind: String,
    /// The tool or the file that the part names.
    pub name: Option<String>,
    /// How to read the text.
    pub format: TextFormat,
    /// The text, or its first page.
    pub content: TextPage,
}

type ConversationRow = (
    Uuid,
    Option<String>,
    Option<Uuid>,
    String,
    Option<i64>,
    Option<i64>,
    i64,
);

fn conversation(row: ConversationRow) -> Conversation {
    let (source_id, title, project_id, upstream_state, created, updated, _) = row;
    Conversation {
        source_id,
        title: short(title),
        project_id,
        created_at: wire(created),
        updated_at: wire(updated),
        upstream_state,
    }
}

named_row! {
    struct MessageRow {
        message_id: Uuid,
        parent_message_id: Option<Uuid>,
        role: String,
        created: Option<i64>,
        ordinal: i32,
        part_count: i64,
    }
}

impl MessageRow {
    fn key(&self) -> Key {
        Key {
            position: i64::from(self.ordinal),
            id: self.message_id,
        }
    }
}

named_row! {
    struct PartRow {
        message_id: Uuid,
        content_part_id: Uuid,
        part_index: i32,
        part_kind: String,
        name: Option<String>,
        plain: bool,
        content: String,
        more: bool,
    }
}

impl PartRow {
    fn into_part(self, offset: i64, budget: usize) -> Part {
        Part {
            index: self.part_index,
            kind: self.part_kind,
            name: short(self.name),
            format: if self.plain {
                TextFormat::Plain
            } else {
                TextFormat::Json
            },
            content: text_page(
                &self.content,
                self.more,
                offset,
                self.content_part_id,
                budget,
            ),
        }
    }
}

impl Library<'_> {
    /// Conversations of the account, or of one project of it, newest first.
    ///
    /// # Errors
    ///
    /// Returns [`LibraryError`] when the database fails.
    pub async fn conversations(
        &self,
        project: Option<Uuid>,
        after: Option<Key>,
        limit: u8,
    ) -> Result<Page<Conversation>, LibraryError> {
        let query = if project.is_some() {
            sqlx::query_as(concat!(
                "select ",
                conversation_columns!(),
                " from claude_archive.conversations c
                 where c.account_id = $1 and c.project_id = $5
                   and (c.listed_at, c.conversation_id) < (coalesce(",
                instant!("$2"),
                ", 'infinity'), $3)
                 order by c.listed_at desc, c.conversation_id desc limit $4"
            ))
        } else {
            sqlx::query_as(concat!(
                "select ",
                conversation_columns!(),
                " from claude_archive.conversations c
                 where c.account_id = $1 and $5::uuid is null
                   and (c.listed_at, c.conversation_id) < (coalesce(",
                instant!("$2"),
                ", 'infinity'), $3)
                 order by c.listed_at desc, c.conversation_id desc limit $4"
            ))
        };
        let rows: Vec<ConversationRow> = query
            .bind(self.account)
            .bind(after.map(|key| key.position))
            .bind(after.map_or(Uuid::nil(), |key| key.id))
            .bind(i64::from(limit) + 1)
            .bind(project)
            .fetch_all(self.pool)
            .await?;
        Ok(page_of(
            rows,
            limit,
            |row| Key {
                position: row.6,
                id: row.0,
            },
            conversation,
        ))
    }

    /// One conversation of the account.
    ///
    /// # Errors
    ///
    /// Returns [`LibraryError`] when the database fails.
    pub async fn conversation(
        &self,
        source_id: Uuid,
    ) -> Result<Option<ConversationDetail>, LibraryError> {
        let row: Option<ConversationRow> = sqlx::query_as(concat!(
            "select ",
            conversation_columns!(),
            " from claude_archive.conversations c
             where c.account_id = $1 and c.conversation_id = $2"
        ))
        .bind(self.account)
        .bind(source_id)
        .fetch_optional(self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let message_count = sqlx::query_scalar(
            "select count(*) from claude_archive.messages where conversation_id = $1",
        )
        .bind(source_id)
        .fetch_one(self.pool)
        .await?;
        Ok(Some(ConversationDetail {
            conversation: conversation(row),
            message_count,
        }))
    }

    /// Messages of one conversation in the order of the export, or `None` when the account has no
    /// such conversation.
    ///
    /// The page ends early when its parts fill an answer. A message that fills an answer alone
    /// brings its first parts only, and `part_count` says how many there are.
    ///
    /// # Errors
    ///
    /// Returns [`LibraryError`] when the database fails.
    pub async fn messages(
        &self,
        source_id: Uuid,
        after: Option<Key>,
        limit: u8,
    ) -> Result<Option<Page<Message>>, LibraryError> {
        let known: bool = sqlx::query_scalar(
            "select exists (select 1 from claude_archive.conversations
                            where account_id = $1 and conversation_id = $2)",
        )
        .bind(self.account)
        .bind(source_id)
        .fetch_one(self.pool)
        .await?;
        if !known {
            return Ok(None);
        }
        let rows: Vec<MessageRow> = sqlx::query_as(concat!(
            "select message_id, parent_message_id, role, ",
            micros!("provider_created_at"),
            " as created, coalesce(source_ordinal, 2147483647) as ordinal,
                    (select count(*) from claude_archive.content_parts p
                     where p.message_id = m.message_id) as part_count
             from claude_archive.messages m
             where conversation_id = $1
               and (coalesce(source_ordinal, 2147483647), message_id) > ($2, $3)
             order by coalesce(source_ordinal, 2147483647), message_id limit $4"
        ))
        .bind(source_id)
        .bind(after.map_or(-1, |key| i32::try_from(key.position).unwrap_or(i32::MAX)))
        .bind(after.map_or(Uuid::nil(), |key| key.id))
        .bind(i64::from(limit) + 1)
        .fetch_all(self.pool)
        .await?;
        let page = page_of(rows, limit, MessageRow::key, |row| row);
        let ids: Vec<Uuid> = page.items.iter().map(|row| row.message_id).collect();
        let mut parts = self.first_parts(&ids).await?;
        let mut items = Vec::with_capacity(page.items.len());
        let mut last = None;
        for row in page.items {
            let found = parts.remove(&row.message_id).unwrap_or_default();
            let whole = i64::try_from(found.len()).is_ok_and(|count| count == row.part_count);
            // Parts are read in order until the answer is full, so everything after an incomplete
            // message is missing too. Such a message stands alone or starts the next page.
            let alone = !whole && items.is_empty();
            if !whole && !alone {
                return Ok(Some(Page { items, next: last }));
            }
            last = Some(row.key());
            items.push(Message {
                message_id: row.message_id,
                parent_message_id: row.parent_message_id,
                role: row.role,
                created_at: wire(row.created),
                part_count: row.part_count,
                parts: found
                    .into_iter()
                    .map(|part| part.into_part(0, PART_START_BYTES))
                    .collect(),
            });
            if alone && ids.last() != Some(&row.message_id) {
                return Ok(Some(Page { items, next: last }));
            }
        }
        Ok(Some(Page {
            items,
            next: page.next,
        }))
    }

    /// The starts of the parts of `messages`, in the order of the page, until they fill an answer.
    /// The first message always brings a part.
    async fn first_parts(
        &self,
        messages: &[Uuid],
    ) -> Result<HashMap<Uuid, Vec<PartRow>>, LibraryError> {
        let start = i32::try_from(PART_START_BYTES).unwrap_or(i32::MAX);
        let rows: Vec<PartRow> = sqlx::query_as(concat!(
            "select message_id, content_part_id, part_index, part_kind, name, plain, content, more
             from (select t.*,
                          sum($3 + least(octet_length(to_json(content)::text), $2))
                            over (order by place, part_index) as spent
                   from (select p.message_id, p.content_part_id, p.part_index, p.part_kind, ",
            part_name!(),
            " as name, ",
            part_is_plain!(),
            " as plain, wanted.place, left(whole.text, $2) as content,
                                length(whole.text) > $2 as more
                         from unnest($1::uuid[]) with ordinality as wanted (message_id, place)
                         join claude_archive.content_parts p using (message_id)
                         cross join lateral (select coalesce(",
            part_text!(),
            ", '') as text) whole) t) sized
             where spent <= $4 order by place, part_index"
        ))
        .bind(messages)
        .bind(start)
        .bind(i32::try_from(PART_FRAME_BYTES).unwrap_or(i32::MAX))
        .bind(i64::try_from(PAGE_BYTES).unwrap_or(i64::MAX))
        .fetch_all(self.pool)
        .await?;
        let mut parts: HashMap<Uuid, Vec<PartRow>> = HashMap::new();
        for row in rows {
            parts.entry(row.message_id).or_default().push(row);
        }
        Ok(parts)
    }

    /// One part of a message of the account, from the place that `after` names in its text.
    ///
    /// # Errors
    ///
    /// Returns [`LibraryError`] when the database fails or the cursor belongs to another text.
    pub async fn part(
        &self,
        source_id: Uuid,
        message_id: Uuid,
        index: i32,
        after: Option<Key>,
    ) -> Result<Option<Part>, LibraryError> {
        let offset = after.map_or(0, |key| key.position);
        let start = i32::try_from(offset).map_err(|_| LibraryError::StaleCursor)?;
        let row: Option<PartRow> = sqlx::query_as(concat!(
            "select p.message_id, p.content_part_id, p.part_index, p.part_kind, ",
            part_name!(),
            " as name, ",
            part_is_plain!(),
            " as plain, substr(whole.text, $5 + 1, $6) as content,
                    length(whole.text)::bigint > $5::bigint + $6 as more
             from claude_archive.content_parts p
             join claude_archive.messages m on m.message_id = p.message_id
             join claude_archive.conversations c on c.conversation_id = m.conversation_id
             cross join lateral (select coalesce(",
            part_text!(),
            ", '') as text) whole
             where c.account_id = $1 and c.conversation_id = $2 and p.message_id = $3
               and p.part_index = $4"
        ))
        .bind(self.account)
        .bind(source_id)
        .bind(message_id)
        .bind(index)
        .bind(start)
        .bind(i32::try_from(TEXT_PAGE_BYTES).unwrap_or(i32::MAX))
        .fetch_optional(self.pool)
        .await?;
        if let (Some(key), Some(row)) = (after, &row)
            && key.id != row.content_part_id
        {
            return Err(LibraryError::StaleCursor);
        }
        Ok(row.map(|row| row.into_part(offset, TEXT_PAGE_BYTES)))
    }
}
