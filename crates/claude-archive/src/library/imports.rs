//! Imports and what they found.

use ratatoskr_identifiers::WireTimestamp;
use serde::Serialize;
use uuid::Uuid;

use super::{Key, Library, LibraryError, Page, instant, micros, named_row, page_of, short, wire};

/// How many names of missing parts one import shows.
const MAX_PART_NAMES: usize = 20;

macro_rules! import_columns {
    () => {
        concat!(
            "select r.run_id, e.ai_archive_id, e.acquisition, r.state, e.byte_size, ",
            micros!("e.received_at"),
            " as received, ",
            micros!("r.finished_at"),
            " as finished, c.status, c.discovered_counts, c.warnings
             from claude_archive.exports e
             join claude_archive.import_runs r on r.export_id = e.export_id
             left join claude_archive.completeness_reports c on c.run_id = r.run_id "
        )
    };
}

/// One import of one archive.
#[derive(Debug, Serialize)]
pub struct Import {
    /// The identity of the import.
    pub import_id: Uuid,
    /// The identity with which the published facts name the archive.
    pub archive_id: Uuid,
    /// How the archive was obtained.
    pub acquisition: String,
    /// `pending` until the import ended, then how it ended.
    pub state: String,
    /// When the archive arrived. The listing follows this time.
    pub received_at: Option<WireTimestamp>,
    /// When the import ended.
    pub finished_at: Option<WireTimestamp>,
    /// The size of the archive.
    pub size_bytes: i64,
    /// What the import found. Absent until it ended with a result.
    pub completeness: Option<Completeness>,
}

/// The completeness report of one import.
#[derive(Debug, Serialize)]
pub struct Completeness {
    /// How much of the archive was read.
    pub status: String,
    /// The counts of the report, by name.
    pub counts: std::collections::BTreeMap<String, u64>,
    /// Codes of what is missing or was not understood.
    pub warnings: Vec<String>,
    /// Files of the same export that are not proven to have arrived, at most 20 of them. The count
    /// `unconfirmed_parts` has them all.
    pub unconfirmed_part_names: Vec<String>,
}

named_row! {
    struct ImportRow {
        run_id: Uuid,
        ai_archive_id: Uuid,
        acquisition: String,
        state: String,
        byte_size: i64,
        received: i64,
        finished: Option<i64>,
        status: Option<String>,
        discovered_counts: Option<serde_json::Value>,
        warnings: Option<serde_json::Value>,
    }
}

/// The texts of a JSON list.
fn texts(value: Option<&serde_json::Value>) -> Vec<String> {
    value
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .take(MAX_PART_NAMES)
        .filter_map(|text| short(Some(text.to_owned())))
        .collect()
}

impl ImportRow {
    const fn key(&self) -> Key {
        Key {
            position: self.received,
            id: self.run_id,
        }
    }

    fn into_import(self) -> Import {
        let counts = self.discovered_counts.unwrap_or_default();
        let completeness = self.status.map(|status| Completeness {
            status,
            counts: counts
                .as_object()
                .into_iter()
                .flatten()
                .filter_map(|(name, count)| Some((name.clone(), count.as_u64()?)))
                .collect(),
            warnings: texts(self.warnings.as_ref()),
            unconfirmed_part_names: texts(counts.get("unconfirmed_part_names")),
        });
        Import {
            import_id: self.run_id,
            archive_id: self.ai_archive_id,
            acquisition: self.acquisition,
            // An import is one transaction, so nobody sees the steps between.
            state: match self.state.as_str() {
                "completed" | "partial" | "failed" | "quarantined" | "cancelled" => self.state,
                _ => "pending".to_owned(),
            },
            received_at: wire(Some(self.received)),
            finished_at: wire(self.finished),
            size_bytes: self.byte_size,
            completeness,
        }
    }
}

impl Library<'_> {
    /// Imports of the account, the archive that arrived last first.
    ///
    /// # Errors
    ///
    /// Returns [`LibraryError`] when the database fails.
    pub async fn imports(
        &self,
        after: Option<Key>,
        limit: u8,
    ) -> Result<Page<Import>, LibraryError> {
        let rows: Vec<ImportRow> = sqlx::query_as(concat!(
            import_columns!(),
            "where e.account_ref = $1 and e.received_at <= coalesce(",
            instant!("$2"),
            ", 'infinity')
               and (e.received_at, r.run_id) < (coalesce(",
            instant!("$2"),
            ", 'infinity'), $3)
             order by e.received_at desc, r.run_id desc limit $4"
        ))
        .bind(self.account)
        .bind(after.map(|key| key.position))
        .bind(after.map_or(Uuid::nil(), |key| key.id))
        .bind(i64::from(limit) + 1)
        .fetch_all(self.pool)
        .await?;
        Ok(page_of(rows, limit, ImportRow::key, ImportRow::into_import))
    }

    /// One import of the account.
    ///
    /// # Errors
    ///
    /// Returns [`LibraryError`] when the database fails.
    pub async fn import(&self, import_id: Uuid) -> Result<Option<Import>, LibraryError> {
        let row: Option<ImportRow> = sqlx::query_as(concat!(
            import_columns!(),
            "where e.account_ref = $1 and r.run_id = $2"
        ))
        .bind(self.account)
        .bind(import_id)
        .fetch_optional(self.pool)
        .await?;
        Ok(row.map(ImportRow::into_import))
    }
}
