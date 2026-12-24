//! Artifacts and their versions.

use ratatoskr_identifiers::WireTimestamp;
use serde::Serialize;
use uuid::Uuid;

use super::{
    Key, Library, LibraryError, Page, TEXT_PAGE_BYTES, TextPage, instant, micros, named_row,
    page_of, short, text_page, wire,
};

macro_rules! artifact_columns {
    () => {
        concat!(
            "select a.artifact_id, left(a.title, 1001) as title,
                    left(a.artifact_type, 1001) as artifact_type,
                    left(a.language, 1001) as language,
                    coalesce(a.conversation_id, m.conversation_id) as conversation_id,
                    a.message_id, a.project_id, ",
            micros!("a.first_seen_at"),
            " as first_seen, a.upstream_state,
                    (select count(*) from claude_archive.artifact_versions v
                     where v.artifact_id = a.artifact_id) as version_count,
                    (select v.version_id from claude_archive.artifact_versions v
                     where v.artifact_id = a.artifact_id
                     order by v.version_index desc limit 1) as latest_version_id"
        )
    };
}
macro_rules! version_columns {
    () => {
        concat!(
            "v.version_id, v.version_index, left(v.media_type, 1001) as media_type,
             v.byte_size, v.blob_ref, ",
            micros!("v.observed_at"),
            " as observed"
        )
    };
}

/// One Artifact.
#[derive(Debug, Serialize)]
pub struct Artifact {
    /// The identity of the Artifact.
    pub artifact_id: Uuid,
    /// The title that the provider gave.
    pub title: Option<String>,
    /// The type that the provider gave, for example a media type.
    #[serde(rename = "type")]
    pub artifact_type: Option<String>,
    /// The programming language, when the provider named one.
    pub language: Option<String>,
    /// The conversation it was made in.
    pub conversation_id: Option<Uuid>,
    /// The project it belongs to when it belongs to no conversation.
    pub project_id: Option<Uuid>,
    /// When the archive first saw it. The listing follows this time.
    pub first_seen_at: Option<WireTimestamp>,
    /// What the archive knows about the original.
    pub upstream_state: String,
    /// How many versions the archive holds.
    pub version_count: i64,
    /// The newest version.
    pub latest_version_id: Option<Uuid>,
}

/// One version of an Artifact.
#[derive(Debug, Serialize)]
pub struct ArtifactVersion {
    /// The identity of the version.
    pub version_id: Uuid,
    /// The place of the version, counted from 0 for the oldest.
    pub index: i64,
    /// The media type of the text.
    pub media_type: Option<String>,
    /// The size of the text, or `null` when the archive has no text for this version.
    pub size_bytes: Option<i64>,
    /// When the archive first saw it.
    pub first_seen_at: Option<WireTimestamp>,
}

/// One version with its text.
#[derive(Debug)]
pub struct ArtifactVersionText {
    /// The fields of the listing.
    pub version: ArtifactVersion,
    /// The text or a page of it. Absent when the archive has no bytes, or bytes that are no text.
    pub content: Option<TextPage>,
}

named_row! {
    struct ArtifactRow {
        artifact_id: Uuid,
        title: Option<String>,
        artifact_type: Option<String>,
        language: Option<String>,
        conversation_id: Option<Uuid>,
        project_id: Option<Uuid>,
        first_seen: i64,
        upstream_state: String,
        version_count: i64,
        latest_version_id: Option<Uuid>,
    }
}

impl ArtifactRow {
    const fn key(&self) -> Key {
        Key {
            position: self.first_seen,
            id: self.artifact_id,
        }
    }

    fn into_artifact(self) -> Artifact {
        Artifact {
            artifact_id: self.artifact_id,
            title: short(self.title),
            artifact_type: short(self.artifact_type),
            language: short(self.language),
            conversation_id: self.conversation_id,
            project_id: self.project_id,
            first_seen_at: wire(Some(self.first_seen)),
            upstream_state: self.upstream_state,
            version_count: self.version_count,
            latest_version_id: self.latest_version_id,
        }
    }
}

named_row! {
    struct VersionRow {
        version_id: Uuid,
        version_index: i64,
        media_type: Option<String>,
        byte_size: Option<i64>,
        blob_ref: Option<String>,
        observed: i64,
    }
}

impl VersionRow {
    fn into_version(self) -> ArtifactVersion {
        ArtifactVersion {
            version_id: self.version_id,
            index: self.version_index,
            media_type: short(self.media_type),
            size_bytes: self.byte_size,
            first_seen_at: wire(Some(self.observed)),
        }
    }
}

impl Library<'_> {
    /// Artifacts of the account, or of one conversation of it, the newest in the archive first.
    ///
    /// # Errors
    ///
    /// Returns [`LibraryError`] when the database fails.
    pub async fn artifacts(
        &self,
        conversation: Option<Uuid>,
        after: Option<Key>,
        limit: u8,
    ) -> Result<Page<Artifact>, LibraryError> {
        let query = if conversation.is_some() {
            // An Artifact names its message or its conversation, never both.
            sqlx::query_as(concat!(
                artifact_columns!(),
                " from (select * from claude_archive.artifacts where conversation_id = $5
                        union all
                        select own.* from claude_archive.artifacts own
                        join claude_archive.messages said on said.message_id = own.message_id
                        where said.conversation_id = $5) a
                 left join claude_archive.messages m on m.message_id = a.message_id
                 where a.account_id = $1 and (a.first_seen_at, a.artifact_id) < (coalesce(",
                instant!("$2"),
                ", 'infinity'), $3)
                 order by a.first_seen_at desc, a.artifact_id desc limit $4"
            ))
        } else {
            sqlx::query_as(concat!(
                artifact_columns!(),
                " from claude_archive.artifacts a
                 left join claude_archive.messages m on m.message_id = a.message_id
                 where a.account_id = $1 and $5::uuid is null
                   and (a.first_seen_at, a.artifact_id) < (coalesce(",
                instant!("$2"),
                ", 'infinity'), $3)
                 order by a.first_seen_at desc, a.artifact_id desc limit $4"
            ))
        };
        let rows: Vec<ArtifactRow> = query
            .bind(self.account)
            .bind(after.map(|key| key.position))
            .bind(after.map_or(Uuid::nil(), |key| key.id))
            .bind(i64::from(limit) + 1)
            .bind(conversation)
            .fetch_all(self.pool)
            .await?;
        Ok(page_of(
            rows,
            limit,
            ArtifactRow::key,
            ArtifactRow::into_artifact,
        ))
    }

    /// One Artifact of the account.
    ///
    /// # Errors
    ///
    /// Returns [`LibraryError`] when the database fails.
    pub async fn artifact(&self, artifact_id: Uuid) -> Result<Option<Artifact>, LibraryError> {
        let row: Option<ArtifactRow> = sqlx::query_as(concat!(
            artifact_columns!(),
            " from claude_archive.artifacts a
             left join claude_archive.messages m on m.message_id = a.message_id
             where a.account_id = $1 and a.artifact_id = $2"
        ))
        .bind(self.account)
        .bind(artifact_id)
        .fetch_optional(self.pool)
        .await?;
        Ok(row.map(ArtifactRow::into_artifact))
    }

    /// Versions of one Artifact, newest first, or `None` when the account has no such Artifact.
    ///
    /// # Errors
    ///
    /// Returns [`LibraryError`] when the database fails.
    pub async fn artifact_versions(
        &self,
        artifact_id: Uuid,
        after: Option<Key>,
        limit: u8,
    ) -> Result<Option<Page<ArtifactVersion>>, LibraryError> {
        let known: bool = sqlx::query_scalar(
            "select exists (select 1 from claude_archive.artifacts
                            where account_id = $1 and artifact_id = $2)",
        )
        .bind(self.account)
        .bind(artifact_id)
        .fetch_one(self.pool)
        .await?;
        if !known {
            return Ok(None);
        }
        let rows: Vec<VersionRow> = sqlx::query_as(concat!(
            "select ",
            version_columns!(),
            " from claude_archive.artifact_versions v
             where v.artifact_id = $1 and v.version_index < $2
             order by v.version_index desc limit $3"
        ))
        .bind(artifact_id)
        .bind(after.map_or(i64::MAX, |key| key.position))
        .bind(i64::from(limit) + 1)
        .fetch_all(self.pool)
        .await?;
        Ok(Some(page_of(
            rows,
            limit,
            |row| Key {
                position: row.version_index,
                id: row.version_id,
            },
            VersionRow::into_version,
        )))
    }

    /// One version of an Artifact of the account, with its text from the place that `after` names.
    ///
    /// # Errors
    ///
    /// Returns [`LibraryError`] when the database or the store fails, or the cursor belongs to
    /// another version.
    pub async fn artifact_version(
        &self,
        artifact_id: Uuid,
        version_id: Uuid,
        after: Option<Key>,
    ) -> Result<Option<ArtifactVersionText>, LibraryError> {
        let row: Option<VersionRow> = sqlx::query_as(concat!(
            "select ",
            version_columns!(),
            " from claude_archive.artifact_versions v
             join claude_archive.artifacts a on a.artifact_id = v.artifact_id
             where a.account_id = $1 and a.artifact_id = $2 and v.version_id = $3"
        ))
        .bind(self.account)
        .bind(artifact_id)
        .bind(version_id)
        .fetch_optional(self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        if after.is_some_and(|key| key.id != version_id) {
            return Err(LibraryError::StaleCursor);
        }
        let content = match row.blob_ref.as_deref() {
            Some(blob) => {
                self.stored_text(blob, after.map_or(0, |key| key.position), version_id)
                    .await?
            }
            None => None,
        };
        Ok(Some(ArtifactVersionText {
            version: row.into_version(),
            content,
        }))
    }

    /// A page of a stored text from byte `offset`, or `None` when the bytes there are no text.
    async fn stored_text(
        &self,
        blob_ref: &str,
        offset: i64,
        id: Uuid,
    ) -> Result<Option<TextPage>, LibraryError> {
        let digest = blob_ref
            .strip_prefix("sha256/")
            .unwrap_or(blob_ref)
            .to_owned();
        let blobs = self.blobs.clone();
        let start = u64::try_from(offset).map_err(|_| LibraryError::StaleCursor)?;
        let budget = u64::try_from(TEXT_PAGE_BYTES).unwrap_or(u64::MAX);
        let (bytes, length) = tokio::task::spawn_blocking(move || {
            let reference = blobs.locate(&digest)?;
            let bytes = blobs.read_range(&reference, start, budget)?;
            Ok::<_, crate::StoreError>((bytes, reference.length_bytes))
        })
        .await??;
        let more = start.saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX)) < length;
        let text = match std::str::from_utf8(&bytes) {
            Ok(text) => text,
            // The page may end inside a character. Anything else is no text.
            Err(error) if more && error.error_len().is_none() => bytes
                .get(..error.valid_up_to())
                .and_then(|start| std::str::from_utf8(start).ok())
                .unwrap_or_default(),
            Err(_) => return Ok(None),
        };
        let mut page = text_page(text, more, offset, id, TEXT_PAGE_BYTES);
        // A place in stored bytes is counted in bytes.
        if let Some(next) = &mut page.next {
            next.position = offset.saturating_add(i64::try_from(page.text.len()).unwrap_or(0));
        }
        Ok(Some(page))
    }
}
