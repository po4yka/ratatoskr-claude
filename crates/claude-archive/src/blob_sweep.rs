//! The pass that erases blobs that no row names.
//!
//! A process can end between the commit or the rollback of its work and the erasure of the bytes
//! that the work left, and an erasure can fail. No row names such a blob, so no deletion finds it.

use std::time::{Duration, SystemTime};

use sqlx::PgPool;

use crate::blob_protocol::{ERASE_BATCH, erase_batch, referenced_among};
use crate::{BlobStore, StoreError};

/// Counts the blobs that the passes erased.
const ERASED_METRIC: &str = "claude_archive_swept_blobs_total";

/// What one pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Blobs that no row named.
    pub erased: u64,
    /// Files of uploads that ended without a blob.
    pub erased_staging: u64,
    /// Raw archives that no row names and that are still there: this database saw them first in this
    /// pass, or they are not old enough.
    pub raw_archives_kept: u64,
    /// Blobs that no row names and that could not be erased, for example damaged ones.
    pub failed: u64,
    /// Files and folders whose name is not one of this store.
    pub unrecognized: u64,
    /// Blobs that no row names and that were written before the database was created.
    pub older_than_database: u64,
}

/// For how long a file is left alone after it was written.
#[derive(Debug, Clone, Copy)]
pub struct SweepAges {
    /// A raw archive. Nothing can make it again, and after a restore of an older database it is
    /// the only trace of an export that came after the backup.
    pub raw_archive: Duration,
    /// Everything else, which a raw archive can bring back.
    pub other: Duration,
}

/// The limits of one pass.
#[derive(Debug, Clone, Copy)]
struct Limits {
    /// When the database was created.
    origin: SystemTime,
    /// When this pass began, in whole seconds.
    start: SystemTime,
    /// When the last complete pass began. A raw archive that was written later is new to this
    /// database.
    last_sweep: Option<SystemTime>,
    raw_archive: SystemTime,
    other: SystemTime,
}

/// Why a pass stopped.
#[derive(Debug, thiserror::Error)]
pub enum SweepError {
    /// `PostgreSQL` refused a read or a lock.
    #[error("the blob references could not be read")]
    Database(#[from] sqlx::Error),
    /// The files of the store could not be listed.
    #[error("the blob store could not be listed")]
    Store(#[from] StoreError),
    /// The task that lists files stopped.
    #[error("the listing of the blob store stopped")]
    Stopped(#[from] tokio::task::JoinError),
}

/// Erases blobs that no row names.
#[derive(Debug, Clone)]
pub struct BlobSweeper {
    pool: PgPool,
    store: BlobStore,
}

impl BlobSweeper {
    /// Creates a sweeper over the database and the blob store of this service.
    #[must_use]
    pub const fn new(pool: PgPool, store: BlobStore) -> Self {
        Self { pool, store }
    }

    /// Reads the names in the store folder by folder, and erases each blob that no row names and
    /// that was not written for the time in `ages`. Staging files go by age alone.
    ///
    /// The first look takes no lock. What it finds goes through the erasure protocol, one batch in
    /// one transaction, which waits for a running import and looks at the rows and the age again.
    ///
    /// # Errors
    ///
    /// Returns [`SweepError`] when the database or the listing fails. What was erased until then
    /// stays erased, and a repeated call is safe.
    pub async fn sweep(&self, ages: SweepAges) -> Result<SweepReport, SweepError> {
        let (created, last_sweep): (f64, Option<f64>) = sqlx::query_as(
            "select extract(epoch from created_at)::float8,
                    extract(epoch from last_sweep_at)::float8
             from claude_archive.database_origin",
        )
        .fetch_one(&self.pool)
        .await?;
        let at = |seconds: f64| SystemTime::UNIX_EPOCH + Duration::from_secs_f64(seconds.max(0.0));
        // Whole seconds, so that the file system and the database keep the time as it is.
        let started = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let start = SystemTime::UNIX_EPOCH + Duration::from_secs(started);
        let before = |age| start.checked_sub(age).unwrap_or(SystemTime::UNIX_EPOCH);
        let limits = Limits {
            origin: at(created),
            start,
            last_sweep: last_sweep.map(at),
            raw_archive: before(ages.raw_archive),
            other: before(ages.other),
        };
        let store = self.store.clone();
        let (erased_staging, foreign_staging) =
            tokio::task::spawn_blocking(move || store.erase_staging(limits.other)).await??;
        let store = self.store.clone();
        let folders = tokio::task::spawn_blocking(move || store.folders()).await??;
        let mut report = SweepReport {
            erased_staging,
            unrecognized: folders.unrecognized + foreign_staging,
            ..SweepReport::default()
        };
        let mut complete = true;
        for folder in folders.names {
            let store = self.store.clone();
            let listed = tokio::task::spawn_blocking(move || store.objects(&folder)).await??;
            report.unrecognized += listed.unrecognized;
            let old: Vec<(String, SystemTime)> = listed
                .names
                .into_iter()
                .filter(|(_, written)| *written < limits.other)
                .collect();
            for batch in old.chunks(ERASE_BATCH) {
                complete &= self.sweep_batch(batch, limits, &mut report).await?;
            }
        }
        if complete {
            sqlx::query(
                "update claude_archive.database_origin
                 set last_sweep_at = to_timestamp($1::bigint::float8)",
            )
            .bind(i64::try_from(started).unwrap_or(i64::MAX))
            .execute(&self.pool)
            .await?;
        }
        metrics::counter!(ERASED_METRIC).increment(report.erased);
        tracing::info!(
            erased = report.erased,
            erased_staging = report.erased_staging,
            raw_archives_without_row = report.raw_archives_kept,
            failed = report.failed,
            unrecognized = report.unrecognized,
            older_than_database = report.older_than_database,
            "blob sweep finished"
        );
        Ok(report)
    }

    /// Returns whether each raw archive of the batch that is new to this database got its new age.
    async fn sweep_batch(
        &self,
        batch: &[(String, SystemTime)],
        limits: Limits,
        report: &mut SweepReport,
    ) -> Result<bool, SweepError> {
        let keys: Vec<String> = batch
            .iter()
            .map(|(digest, _)| format!("sha256/{digest}"))
            .collect();
        let named = referenced_among(&mut *self.pool.acquire().await?, &keys).await?;
        let (mut raw_archives, mut others) = (Vec::new(), Vec::new());
        let mut complete = true;
        for ((digest, written), key) in batch.iter().zip(&keys) {
            if named.contains(key) {
                continue;
            }
            if *written < limits.origin {
                report.older_than_database += 1;
                continue;
            }
            let is_new = limits.last_sweep.is_none_or(|last| *written > last);
            let kept = match self.store.is_zip(digest) {
                Ok(false) => {
                    others.push(digest.clone());
                    continue;
                }
                // Not later than the time of this pass, so the next one does not take it for new.
                Ok(true) if is_new => self.store.renew(digest, limits.start),
                Ok(true) if *written < limits.raw_archive => {
                    raw_archives.push(digest.clone());
                    continue;
                }
                Ok(true) => Ok(()),
                Err(error) => Err(error),
            };
            if kept.is_ok() {
                report.raw_archives_kept += 1;
            } else {
                report.failed += 1;
                complete = false;
            }
        }
        for (mut unnamed, limit) in [(raw_archives, limits.raw_archive), (others, limits.other)] {
            if unnamed.is_empty() {
                continue;
            }
            // The locks are taken in the order of the digests.
            unnamed.sort_unstable();
            let outcome = erase_batch(&self.pool, &self.store, &unnamed, Some(limit)).await?;
            report.erased += outcome.erased;
            report.failed += outcome.failed.len() as u64;
        }
        Ok(complete)
    }
}
