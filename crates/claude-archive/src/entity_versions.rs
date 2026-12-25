//! The versions of the records that cumulative exports share (XR-021 CONTRACTS.md R4-03).
//!
//! A project, a document of it, a conversation or an Artifact is one row per account however many
//! exports contain it, and the row holds the content that the provider changed last
//! (see `record_restore`). Each export that observes the record names the
//! digest of the version it presented, and `entity_versions` keeps one snapshot per distinct
//! digest while some export names it. A privacy deletion that removes the export which wrote the
//! content of the row restores the record from the snapshots the retained exports still name, so
//! no content that only a deleted export held survives (see `record_restore`).

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use ratatoskr_identifiers::WireTimestamp;

use crate::provider_time::provider_instant;
use crate::reparse::encode_hex;
use crate::{ContentPart, Conversation};

type Tx<'a> = Transaction<'a, Postgres>;

/// The observation kinds that carry a version.
pub(crate) const PROJECT: &str = "project";
pub(crate) const SOURCE: &str = "project_source";
pub(crate) const CONVERSATION: &str = "conversation";
pub(crate) const ARTIFACT: &str = "artifact";

/// What one export presented of an Artifact: the names on its row and its versions in order.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ArtifactVersions {
    pub(crate) title: Option<String>,
    pub(crate) artifact_type: Option<String>,
    pub(crate) language: Option<String>,
    pub(crate) versions: Vec<ArtifactVersionContent>,
    pub(crate) parser_name: String,
    pub(crate) parser_version: String,
}

/// One version of an Artifact as an export presented it. Its text is the blob.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ArtifactVersionContent {
    pub(crate) external_id: String,
    pub(crate) previous_external_id: Option<String>,
    pub(crate) media_type: String,
    pub(crate) blob_ref: Option<String>,
    pub(crate) byte_size: Option<i64>,
    pub(crate) raw: serde_json::Value,
}

impl ArtifactVersions {
    /// The blobs that the versions name.
    pub(crate) fn blob_refs(&self) -> Vec<&str> {
        self.versions
            .iter()
            .filter_map(|version| version.blob_ref.as_deref())
            .collect()
    }

    /// The digest of the names and versions, which excludes the parser stamp.
    pub(crate) fn digest(&self) -> String {
        let content =
            serde_json::json!([self.title, self.artifact_type, self.language, self.versions]);
        encode_hex(&Sha256::digest(content.to_string().as_bytes()))
    }
}

/// What one export presented of a project document. Its text is the blob.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SourceVersion {
    pub(crate) title: String,
    pub(crate) media_type: String,
    pub(crate) blob_ref: Option<String>,
    pub(crate) byte_size: Option<i64>,
    pub(crate) locally_backed_up: bool,
}

impl SourceVersion {
    pub(crate) fn digest(&self) -> Result<String, serde_json::Error> {
        Ok(encode_hex(&Sha256::digest(&serde_json::to_vec(self)?)))
    }

    /// Verified over quarantined over reference only.
    const fn rank(&self) -> u8 {
        if self.locally_backed_up {
            2
        } else if self.blob_ref.is_some() {
            1
        } else {
            0
        }
    }

    /// Takes the names of `other`, and its bytes when they are not worse evidence.
    pub(crate) fn follow(&mut self, other: Self) {
        self.title.clone_from(&other.title);
        self.media_type.clone_from(&other.media_type);
        if other.rank() >= self.rank() {
            self.take_bytes(other);
        }
    }

    /// Takes the bytes of `other` when they are better evidence.
    pub(crate) fn fill(&mut self, other: Self) {
        if other.rank() > self.rank() {
            self.take_bytes(other);
        }
    }

    fn take_bytes(&mut self, other: Self) {
        self.blob_ref = other.blob_ref;
        self.byte_size = other.byte_size;
        self.locally_backed_up = other.locally_backed_up;
    }
}

/// What one export presented of a project: the content of the project row and the parser stamp
/// the row carries with it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ProjectVersion {
    pub(crate) title: Option<String>,
    pub(crate) description: Option<String>,
    pub(crate) instructions: Option<String>,
    /// When the provider changed the project last, as the export wrote it.
    pub(crate) updated_at: Option<String>,
    pub(crate) parser_name: String,
    pub(crate) parser_version: String,
}

impl ProjectVersion {
    /// The digest of the content and its provider time, which excludes the parser stamp: a newer parser release that
    /// reads identical content presents the same version.
    pub(crate) fn digest(&self) -> String {
        let content = serde_json::json!([
            self.title,
            self.description,
            self.instructions,
            self.updated_at
        ]);
        encode_hex(&Sha256::digest(content.to_string().as_bytes()))
    }
}

/// The digest of the version of a conversation an export presented: its title, project, provider
/// times and the ordered messages with their parts. The parser stamps and the inert unknown fields
/// are not content, so a newer parser that reads the same conversation presents the same version.
///
/// The content goes into the hash as it is read, because one conversation can be tens of megabytes.
pub(crate) fn conversation_digest(
    conversation: &Conversation,
) -> Result<String, serde_json::Error> {
    #[derive(Serialize)]
    #[serde(untagged)]
    enum Substance<'a> {
        Text(&'a str),
        Raw(&'a serde_json::Value),
    }
    let messages: Vec<_> = conversation
        .messages
        .iter()
        .map(|message| {
            let parts: Vec<(&str, Substance<'_>)> = message
                .content
                .iter()
                .map(|part| match part {
                    ContentPart::Text { text, .. } => ("text", Substance::Text(text)),
                    ContentPart::Markdown { markdown, .. } => {
                        ("markdown", Substance::Text(markdown))
                    }
                    ContentPart::Block { block, raw, .. } => (block.as_str(), Substance::Raw(raw)),
                    ContentPart::Unknown { raw, .. } => ("unknown", Substance::Raw(raw)),
                })
                .collect();
            (
                &message.external_id,
                &message.parent_external_id,
                &message.role,
                &message.model,
                &message.created_at,
                parts,
            )
        })
        .collect();
    let mut hasher = Hashing(Sha256::new());
    serde_json::to_writer(
        &mut hasher,
        &(
            &conversation.title,
            &conversation.project_external_id,
            &conversation.created_at,
            &conversation.updated_at,
            messages,
        ),
    )?;
    Ok(encode_hex(&hasher.0.finalize()))
}

/// Feeds what is written into a hash.
struct Hashing(Sha256);

impl std::io::Write for Hashing {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Whether the provider wrote `clock` before `other`. Without two times there is no answer, and
/// the version that comes last is the current one.
pub(crate) fn is_older(clock: Option<WireTimestamp>, other: Option<WireTimestamp>) -> bool {
    matches!((clock, other), (Some(clock), Some(other)) if clock < other)
}

/// Whether the provider wrote the text `time` before `other`.
pub(crate) fn changed_before(time: Option<&str>, other: Option<&str>) -> bool {
    is_older(
        time.and_then(provider_instant),
        other.and_then(provider_instant),
    )
}

/// The version of a record that an export presented until now.
#[derive(Debug)]
pub(crate) struct Reading {
    pub(crate) digest: String,
    pub(crate) snapshot: serde_json::Value,
    /// Whether this transaction read it, so that the archive holds the record twice. Otherwise
    /// another parser read it.
    pub(crate) read_now: bool,
}

/// What `export_id` presented of the record until now.
pub(crate) async fn earlier_reading(
    tx: &mut Tx<'_>,
    export_id: Uuid,
    (kind, entity_id): (&str, Uuid),
) -> Result<Option<Reading>, sqlx::Error> {
    let row: Option<(String, serde_json::Value, bool)> = sqlx::query_as(
        "select v.content_digest, v.snapshot, o.observed_at = now()
         from claude_archive.export_observations o
         join claude_archive.entity_versions v
           on v.entity_kind = o.subject_kind and v.entity_id = o.subject_id
          and v.content_digest = o.content_digest
         where o.export_id = $1 and o.subject_kind = $2 and o.subject_id = $3",
    )
    .bind(export_id)
    .bind(kind)
    .bind(entity_id)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(|(digest, snapshot, read_now)| Reading {
        digest,
        snapshot,
        read_now,
    }))
}

/// Records that this transaction read again the version that `export_id` presented.
pub(crate) async fn read_again(
    tx: &mut Tx<'_>,
    export_id: Uuid,
    (kind, entity_id): (&str, Uuid),
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "update claude_archive.export_observations set observed_at = now()
         where export_id = $1 and subject_kind = $2 and subject_id = $3",
    )
    .bind(export_id)
    .bind(kind)
    .bind(entity_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Records that `export_id` observed the record and which version of it the export presented,
/// keeps the snapshot of that version, which is JSON text, and drops the versions no export names
/// any longer. The time of the observation becomes that of this transaction, by which a reparse
/// tells what it read.
///
/// `blob_refs` are the blobs that the snapshot names. Returns those of the dropped versions.
pub(crate) async fn present(
    tx: &mut Tx<'_>,
    export_id: Uuid,
    kind: &str,
    entity_id: Uuid,
    (digest, snapshot): (&str, String),
    blob_refs: &[&str],
) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query(
        "insert into claude_archive.export_observations
         (export_id, subject_kind, subject_id, content_digest) values ($1, $2, $3, $4)
         on conflict (export_id, subject_kind, subject_id)
         do update set content_digest = excluded.content_digest, observed_at = now()",
    )
    .bind(export_id)
    .bind(kind)
    .bind(entity_id)
    .bind(digest)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "insert into claude_archive.entity_versions
         (entity_kind, entity_id, content_digest, snapshot, blob_refs)
         values ($1, $2, $3, $4::jsonb, $5)
         on conflict do nothing",
    )
    .bind(kind)
    .bind(entity_id)
    .bind(digest)
    .bind(snapshot)
    .bind(blob_refs)
    .execute(&mut **tx)
    .await?;
    prune(tx, kind, entity_id).await
}

/// Drops the versions of one record that no export names. The export no longer presents its
/// earlier version, and a version nobody presents is not evidence of anything. Returns the blobs
/// that they named.
async fn prune(tx: &mut Tx<'_>, kind: &str, entity_id: Uuid) -> Result<Vec<String>, sqlx::Error> {
    let dropped: Vec<Vec<String>> = sqlx::query_scalar(
        "delete from claude_archive.entity_versions v
         where v.entity_kind = $1 and v.entity_id = $2
           and not exists (select 1 from claude_archive.export_observations o
                           where o.subject_kind = v.entity_kind and o.subject_id = v.entity_id
                             and o.content_digest = v.content_digest)
         returning v.blob_refs",
    )
    .bind(kind)
    .bind(entity_id)
    .fetch_all(&mut **tx)
    .await?;
    Ok(dropped.into_iter().flatten().collect())
}
