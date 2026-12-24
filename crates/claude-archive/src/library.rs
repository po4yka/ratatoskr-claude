//! What an owner reads back from their archive.
//!
//! Every query names the account, so an object of another account is as absent as a missing one. A
//! page costs a fixed number of queries, and its place is a key that never changes. No answer grows
//! past [`MAX_ANSWER_BYTES`]: a title is cut, and a long text comes in pages of its own.

mod artifacts;
mod conversations;
mod imports;
mod projects;

use jiff::Timestamp;
use ratatoskr_identifiers::WireTimestamp;
use serde::Serialize;
use sqlx::PgPool;
use uuid::Uuid;

pub use artifacts::{Artifact, ArtifactVersion, ArtifactVersionText};
pub use conversations::{Conversation, ConversationDetail, Message, Part};
pub use imports::{Completeness, Import};
pub use projects::{Project, ProjectDetail};

use crate::blob_store::{BlobStore, StoreError};

/// The size that no serialized answer passes.
pub const MAX_ANSWER_BYTES: usize = 256 * 1024;
/// The JSON size of one page of a long text.
const TEXT_PAGE_BYTES: usize = 192 * 1024;
/// The JSON size of a title, a name or an excerpt.
const SHORT_TEXT_BYTES: usize = 1000;

/// Microseconds since the epoch, or null.
macro_rules! micros {
    ($column:literal) => {
        concat!("(extract(epoch from ", $column, ") * 1000000)::bigint")
    };
}
/// The instant of a bound number of microseconds. An interval is multiplied as a floating number, so
/// the seconds and the rest are multiplied apart to keep every microsecond.
macro_rules! instant {
    ($parameter:literal) => {
        concat!(
            "(timestamptz 'epoch' + ",
            $parameter,
            " / 1000000 * interval '1 second' + ",
            $parameter,
            " % 1000000 * interval '1 microsecond')"
        )
    };
}
/// A row that is read by the names of its columns.
macro_rules! named_row {
    (struct $name:ident { $($field:ident: $kind:ty,)* }) => {
        struct $name { $($field: $kind,)* }

        impl sqlx::FromRow<'_, sqlx::postgres::PgRow> for $name {
            fn from_row(row: &sqlx::postgres::PgRow) -> Result<Self, sqlx::Error> {
                use sqlx::Row as _;
                Ok(Self { $($field: row.try_get(stringify!($field))?,)* })
            }
        }
    };
}
use {instant, micros, named_row};

/// Why the archive did not answer.
#[derive(Debug, thiserror::Error)]
pub enum LibraryError {
    /// The database failed.
    #[error("the archive database did not answer")]
    Database(#[from] sqlx::Error),
    /// The stored bytes of a text could not be read.
    #[error("a stored text could not be read")]
    Store(#[from] StoreError),
    /// The task that reads a stored text ended early.
    #[error("the reader of a stored text ended early")]
    Reader(#[from] tokio::task::JoinError),
    /// The text that a cursor belongs to is another one now.
    #[error("the cursor belongs to another text")]
    StaleCursor,
}

/// The place of a row in its listing, or a place in a text. Both parts never change for a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Key {
    /// Microseconds of the listing time, the position of a message or version, or the offset in a
    /// text.
    pub position: i64,
    /// The identity of the row or of the text.
    pub id: Uuid,
}

/// One page of a listing.
#[derive(Debug)]
pub struct Page<T> {
    /// The rows, in the order of the listing.
    pub items: Vec<T>,
    /// The last row of this page when more rows follow.
    pub next: Option<Key>,
}

/// One page of a long text.
#[derive(Debug)]
pub struct TextPage {
    /// Plain text of the source.
    pub text: String,
    /// Where the text goes on.
    pub next: Option<Key>,
}

/// The archive of one account.
#[derive(Debug, Clone)]
pub struct Library<'a> {
    pool: &'a PgPool,
    blobs: &'a BlobStore,
    account: Uuid,
}

impl<'a> Library<'a> {
    /// Opens what `account` holds.
    #[must_use]
    pub const fn new(pool: &'a PgPool, blobs: &'a BlobStore, account: Uuid) -> Self {
        Self {
            pool,
            blobs,
            account,
        }
    }
}

/// How much of a content part or a text there is to read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TextFormat {
    /// Plain text of the source.
    Plain,
    /// The block as the provider wrote it, serialized as JSON.
    Json,
}

fn wire(micros: Option<i64>) -> Option<WireTimestamp> {
    Timestamp::from_microsecond(micros?)
        .ok()
        .map(WireTimestamp::from_jiff)
}

/// Turns one row more than the page holds into the page and its key.
fn page_of<R, T>(
    mut rows: Vec<R>,
    limit: u8,
    key: impl Fn(&R) -> Key,
    item: impl Fn(R) -> T,
) -> Page<T> {
    let more = rows.len() > usize::from(limit);
    rows.truncate(usize::from(limit));
    Page {
        next: rows.last().filter(|_| more).map(key),
        items: rows.into_iter().map(item).collect(),
    }
}

/// The bytes that `character` takes in a JSON string.
const fn json_size(character: char) -> usize {
    match character {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
        '\0'..='\u{1f}' => 6,
        _ => character.len_utf8(),
    }
}

/// The longest start of `text` that takes at most `budget` bytes in JSON, and its characters.
fn fitting(text: &str, budget: usize) -> (&str, usize) {
    let mut spent = 0;
    for (count, (index, character)) in text.char_indices().enumerate() {
        spent += json_size(character);
        if spent > budget {
            return (text.get(..index).unwrap_or_default(), count);
        }
    }
    (text, text.chars().count())
}

/// A title, a name or an excerpt, with an ellipsis where it was cut.
fn short(text: Option<String>) -> Option<String> {
    text.map(|text| {
        let (kept, _) = fitting(&text, SHORT_TEXT_BYTES);
        if kept.len() == text.len() {
            text
        } else {
            format!("{kept}…")
        }
    })
}

/// Cuts a page from `text`, which starts at character `offset` of the text `id` and is followed by
/// more when `more` is set.
fn text_page(text: &str, more: bool, offset: i64, id: Uuid, budget: usize) -> TextPage {
    let (kept, characters) = fitting(text, budget);
    let next = (more || kept.len() < text.len()).then(|| Key {
        position: offset.saturating_add(i64::try_from(characters).unwrap_or(i64::MAX)),
        id,
    });
    TextPage {
        text: kept.to_owned(),
        next,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cut_counts_the_bytes_of_the_json_string() {
        for text in ["plain", "\"quoted\"\n\t\\", "\u{1}\u{1f}\u{7f}", "ключ 🗝"] {
            let written = serde_json::to_string(text)
                .expect("a text serializes")
                .len()
                - 2;
            assert_eq!(fitting(text, written).0, text);
            assert!(fitting(text, written - 1).0.len() < text.len());
        }
        assert_eq!(fitting("ключ", 3), ("к", 1));
    }
}
