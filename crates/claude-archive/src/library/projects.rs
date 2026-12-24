//! Projects and their instructions.

use ratatoskr_identifiers::WireTimestamp;
use serde::Serialize;
use uuid::Uuid;

use super::{
    Key, Library, LibraryError, Page, TEXT_PAGE_BYTES, TextPage, instant, micros, named_row,
    page_of, short, text_page, wire,
};

/// One project in a listing.
#[derive(Debug, Serialize)]
pub struct Project {
    /// The identity with which the published facts name the project.
    pub source_id: Uuid,
    /// The name of the project.
    pub title: Option<String>,
    /// The start of the description.
    pub description: Option<String>,
    /// When the archive first saw the project. The listing follows this time.
    pub first_seen_at: Option<WireTimestamp>,
    /// What the archive knows about the original.
    pub upstream_state: String,
}

/// One project on its own.
#[derive(Debug)]
pub struct ProjectDetail {
    /// The fields of the listing.
    pub project: Project,
    /// How many conversations of the project the archive holds.
    pub conversation_count: i64,
    /// How many knowledge documents of the project the archive knows.
    pub document_count: i64,
    /// The instructions, or a page of them.
    pub instructions: Option<TextPage>,
}

type ProjectRow = (Uuid, Option<String>, Option<String>, i64, String);

fn project(row: ProjectRow) -> Project {
    let (source_id, title, description, first_seen, upstream_state) = row;
    Project {
        source_id,
        title: short(title),
        description: short(description),
        first_seen_at: wire(Some(first_seen)),
        upstream_state,
    }
}

/// The version of a project as an identity: the start of its content digest.
fn version_id(digest: Option<&str>) -> Uuid {
    digest
        .and_then(|digest| digest.get(..32))
        .and_then(|start| Uuid::try_parse(start).ok())
        .unwrap_or_default()
}

named_row! {
    struct InstructionsRow {
        content_digest: Option<String>,
        content: Option<String>,
        more: Option<bool>,
        conversation_count: i64,
        document_count: i64,
    }
}

impl Library<'_> {
    /// Projects of the account, the newest in the archive first.
    ///
    /// # Errors
    ///
    /// Returns [`LibraryError`] when the database fails.
    pub async fn projects(
        &self,
        after: Option<Key>,
        limit: u8,
    ) -> Result<Page<Project>, LibraryError> {
        let rows: Vec<ProjectRow> = sqlx::query_as(concat!(
            "select project_id, left(title, 1001), left(description, 1001), ",
            micros!("created_at"),
            ", upstream_state
             from claude_archive.projects
             where account_id = $1
               and (created_at, project_id) < (coalesce(",
            instant!("$2"),
            ", 'infinity'), $3)
             order by created_at desc, project_id desc limit $4"
        ))
        .bind(self.account)
        .bind(after.map(|key| key.position))
        .bind(after.map_or(Uuid::nil(), |key| key.id))
        .bind(i64::from(limit) + 1)
        .fetch_all(self.pool)
        .await?;
        Ok(page_of(
            rows,
            limit,
            |row| Key {
                position: row.3,
                id: row.0,
            },
            project,
        ))
    }

    /// One project of the account, with its instructions from the place that `after` names.
    ///
    /// # Errors
    ///
    /// Returns [`LibraryError`] when the database fails, or when the project changed since the
    /// cursor was made.
    pub async fn project(
        &self,
        source_id: Uuid,
        after: Option<Key>,
    ) -> Result<Option<ProjectDetail>, LibraryError> {
        let offset = after.map_or(0, |key| key.position);
        let start = i32::try_from(offset).map_err(|_| LibraryError::StaleCursor)?;
        let row: Option<ProjectRow> = sqlx::query_as(concat!(
            "select project_id, left(title, 1001), left(description, 1001), ",
            micros!("created_at"),
            ", upstream_state
             from claude_archive.projects where account_id = $1 and project_id = $2"
        ))
        .bind(self.account)
        .bind(source_id)
        .fetch_optional(self.pool)
        .await?;
        let detail: Option<InstructionsRow> = sqlx::query_as(
            "select content_digest, substr(instructions, $3 + 1, $4) as content,
                    length(instructions)::bigint > $3::bigint + $4 as more,
                    (select count(*) from claude_archive.conversations c
                     where c.project_id = p.project_id) as conversation_count,
                    (select count(*) from claude_archive.project_sources s
                     where s.project_id = p.project_id) as document_count
             from claude_archive.projects p where account_id = $1 and project_id = $2",
        )
        .bind(self.account)
        .bind(source_id)
        .bind(start)
        .bind(i32::try_from(TEXT_PAGE_BYTES).unwrap_or(i32::MAX))
        .fetch_optional(self.pool)
        .await?;
        let (Some(row), Some(detail)) = (row, detail) else {
            return Ok(None);
        };
        let version = version_id(detail.content_digest.as_deref());
        if after.is_some_and(|key| key.id != version) {
            return Err(LibraryError::StaleCursor);
        }
        Ok(Some(ProjectDetail {
            project: project(row),
            conversation_count: detail.conversation_count,
            document_count: detail.document_count,
            instructions: detail.content.map(|content| {
                text_page(
                    &content,
                    detail.more == Some(true),
                    offset,
                    version,
                    TEXT_PAGE_BYTES,
                )
            }),
        }))
    }
}
