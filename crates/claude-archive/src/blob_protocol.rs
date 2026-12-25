//! The one blob reference protocol for registration and erasure (XR-021 CONTRACTS.md R2-07).
//!
//! The blob store is content-addressed, so two actors can race on one digest: a deletion that asks whether anything still references a digest and then erases it, and an import that stores identical bytes (a no-op, because they exist) and registers a reference afterwards. Both follow one protocol over one lock per digest, `pg_advisory_xact_lock(hashtextextended('blob:' || digest_hex, 0))` in this service's own database.
//!
//! - The eraser, per blob and in one transaction, takes the digest lock, recomputes the references with [`referenced_among`], then either keeps the blob or erases it, and commits while still holding the lock.
//! - The registrar, in the transaction that inserts the first row referencing a digest, takes the digest lock before that insert and checks the blob is present. A missing blob means an eraser won: the registrar stores the bytes again when it still holds them and otherwise fails with [`BlobRegistrationError::Erased`], a retryable class, and registers nothing.
//!
//! The invariant is that no committed row references a missing blob.
//!
//! A streamed import registers more blobs in one transaction than the lock table holds. It takes the erasure gate shared instead of the digest locks, and the eraser takes the gate exclusively before its digest lock, so the two still exclude each other.
//!
//! Acquisition order, for every transaction in this crate: the tenant lock first (the archive account id for importers, the request's tenant reference for deletion), then the erasure gate, then digest locks in ascending digest order. No path takes them in another order, so the order has no cycle.

use std::collections::BTreeSet;
use std::time::SystemTime;

use sha2::{Digest as _, Sha256};
use sqlx::{Postgres, Transaction};

use crate::{BlobRef, BlobStore, StoreError};

/// Why a blob could not be registered.
#[derive(Debug, thiserror::Error)]
pub enum BlobRegistrationError {
    /// `PostgreSQL` refused the lock.
    #[error("the blob lock could not be taken")]
    Database(#[from] sqlx::Error),
    /// The blob store failed.
    #[error("the blob store could not confirm the blob")]
    Store(#[from] StoreError),
    /// An erasure removed the blob and the registrar holds no bytes to store it again. The operation is safe to retry from the beginning.
    #[error("the blob was erased and cannot be stored again")]
    Erased {
        /// Lowercase hexadecimal digest of the missing blob.
        digest_hex: String,
    },
}

/// Takes the transaction-scoped lock of one digest.
pub(crate) async fn blob_lock(
    tx: &mut Transaction<'_, Postgres>,
    digest_hex: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("select pg_advisory_xact_lock(hashtextextended('blob:' || $1, 0))")
        .bind(digest_hex)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Lets a transaction register any number of blobs without a lock for each.
///
/// `PostgreSQL` holds every advisory lock until the transaction ends, in a table of fixed size, and a
/// streamed import can register more blobs than that table has room for. It shares this one gate
/// instead, and an eraser takes the gate alone before its digest lock.
pub(crate) async fn share_erasure_gate(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<(), sqlx::Error> {
    sqlx::query("select pg_advisory_xact_lock_shared(hashtextextended('blob-erasure', 0))")
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Waits until no streamed import is registering blobs, and keeps new ones out.
pub(crate) async fn close_erasure_gate(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<(), sqlx::Error> {
    sqlx::query("select pg_advisory_xact_lock(hashtextextended('blob-erasure', 0))")
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Reads every column that names a blob. A test compares it with the columns of the schema.
///
/// `privacy_deletion_items.blob_ref` is not here: it names what a deletion erases.
pub const REFERENCES: &str =
    "select k.key from unnest($1::text[]) as k(key)
     where exists (select 1 from claude_archive.exports e where e.blob_ref = k.key)
        or exists (select 1 from claude_archive.extracted_artifacts x where x.blob_ref = k.key)
        or exists (select 1 from claude_archive.project_sources s where s.blob_ref = k.key)
        or exists (select 1 from claude_archive.content_parts p where p.blob_ref = k.key)
        or exists (select 1 from claude_archive.artifact_versions v where v.blob_ref = k.key)
        or exists (select 1 from claude_archive.entity_versions n where n.blob_refs @> array[k.key])
        or exists (select 1 from claude_archive.assets a where a.blob_ref = k.key)
        or exists (select 1 from claude_archive.projects pr where pr.instructions_blob_ref = k.key)
        or exists (select 1 from claude_archive.privacy_deletion_requests r where r.evidence_blob_ref = k.key)
        or exists (select 1 from claude_archive.privacy_deletion_audits d where d.evidence_blob_ref = k.key)
        or exists (select 1 from claude_archive.portable_exports o where o.output_blob_ref = k.key)";

/// The keys (`sha256/<hex>`) among `keys` that a surviving row still references.
///
/// This is the one reference check: the row-removal phase of a deletion and the eraser both call it, so what planning retains and what erasure re-checks cannot disagree.
pub(crate) async fn referenced_among(
    tx: &mut sqlx::PgConnection,
    keys: &[String],
) -> Result<BTreeSet<String>, sqlx::Error> {
    let referenced: Vec<String> = sqlx::query_scalar(REFERENCES)
        .bind(keys)
        .fetch_all(tx)
        .await?;
    Ok(referenced.into_iter().collect())
}

/// Registers the references a transaction is about to insert.
///
/// Call it after the tenant lock and before the first insert that references any of `references`. It takes the digest locks in ascending order and checks every blob is present (by metadata, so a multi-gigabyte archive is not hashed again). `staged` is every byte sequence the caller still holds; a missing blob whose digest one of them has is stored again.
///
/// # Errors
///
/// Returns [`BlobRegistrationError`] when a lock or the store fails, or when a blob is missing and no staged bytes can restore it.
pub async fn register(
    tx: &mut Transaction<'_, Postgres>,
    store: &BlobStore,
    references: &[&BlobRef],
    staged: &[&[u8]],
) -> Result<(), BlobRegistrationError> {
    let mut ordered: Vec<&BlobRef> = references.to_vec();
    ordered.sort_by(|left, right| left.digest_hex.cmp(&right.digest_hex));
    ordered.dedup_by(|left, right| left.digest_hex == right.digest_hex);
    for reference in &ordered {
        blob_lock(tx, &reference.digest_hex).await?;
    }
    confirm(store, &ordered, staged)
}

/// Checks that every blob is present and stores a missing one again from `staged`.
///
/// The caller holds either the digest lock of each reference or the shared erasure gate.
pub(crate) fn confirm(
    store: &BlobStore,
    references: &[&BlobRef],
    staged: &[&[u8]],
) -> Result<(), BlobRegistrationError> {
    for reference in references {
        match store.locate(&reference.digest_hex) {
            Ok(_) => {}
            Err(StoreError::Missing { digest_hex }) => {
                restore(store, reference, staged, digest_hex)?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

/// How many digests one transaction of [`erase_unreferenced`] locks.
pub(crate) const ERASE_BATCH: usize = 100;

/// Notes that a row stopped naming the blob `key`. After the commit, [`erase_unreferenced`] decides
/// whether another row still names it.
pub(crate) fn release(released: &mut BTreeSet<String>, key: Option<&str>) {
    released.extend(
        key.and_then(|key| key.strip_prefix("sha256/"))
            .map(str::to_owned),
    );
}

/// Erases each blob among `digests` that no row names: the bytes of an import that was stopped, and
/// those that a changed row named before.
///
/// # Errors
///
/// Returns [`BlobRegistrationError`] when a lock or the store fails. A repeated call is safe.
pub(crate) async fn erase_unreferenced(
    pool: &sqlx::PgPool,
    store: &BlobStore,
    digests: BTreeSet<String>,
) -> Result<(), BlobRegistrationError> {
    let digests: Vec<String> = digests.into_iter().collect();
    for batch in digests.chunks(ERASE_BATCH) {
        let outcome = erase_batch(pool, store, batch, None).await?;
        if let Some(error) = outcome.failed.into_iter().next() {
            return Err(error.into());
        }
    }
    Ok(())
}

/// What [`erase_batch`] did.
#[derive(Debug, Default)]
pub(crate) struct Erasure {
    pub(crate) erased: u64,
    /// One error for each blob that no row names and that is still there.
    pub(crate) failed: Vec<StoreError>,
}

/// Erases each blob of one sorted batch that no row names, and that was written before
/// `written_before` when there is such a limit. It looks at both under the locks.
pub(crate) async fn erase_batch(
    pool: &sqlx::PgPool,
    store: &BlobStore,
    batch: &[String],
    written_before: Option<SystemTime>,
) -> Result<Erasure, sqlx::Error> {
    let mut outcome = Erasure::default();
    let mut tx = pool.begin().await?;
    close_erasure_gate(&mut tx).await?;
    for digest in batch {
        blob_lock(&mut tx, digest).await?;
    }
    let keys: Vec<String> = batch.iter().map(|hex| format!("sha256/{hex}")).collect();
    let named = referenced_among(&mut tx, &keys).await?;
    for (digest, key) in batch.iter().zip(&keys) {
        if named.contains(key) {
            continue;
        }
        if let Some(limit) = written_before
            && store
                .written_at(digest)
                .is_ok_and(|written| written >= limit)
        {
            continue;
        }
        match store.locate(digest).and_then(|blob| store.erase(&blob)) {
            Ok(_) => outcome.erased += 1,
            Err(StoreError::Missing { .. }) => {}
            Err(error) => outcome.failed.push(error),
        }
    }
    tx.commit().await?;
    Ok(outcome)
}

/// [`erase_unreferenced`] after a commit. The commit stands when the erasure fails, so that is not an
/// error of the work: the blob stays without a row.
pub(crate) async fn erase_released(
    pool: &sqlx::PgPool,
    store: &BlobStore,
    digests: BTreeSet<String>,
) {
    if erase_unreferenced(pool, store, digests).await.is_err() {
        tracing::warn!(
            class = "blob_kept",
            "a blob that no row names could not be erased"
        );
    }
}

/// Stores the bytes of `reference` again from the staged bytes that hash to its digest.
fn restore(
    store: &BlobStore,
    reference: &BlobRef,
    staged: &[&[u8]],
    digest_hex: String,
) -> Result<(), BlobRegistrationError> {
    let bytes = staged
        .iter()
        .find(|bytes| {
            crate::blob_store::encode_digest(&Sha256::digest(bytes)) == reference.digest_hex
        })
        .ok_or(BlobRegistrationError::Erased { digest_hex })?;
    store.store(reference.media_type.clone(), bytes)?;
    Ok(())
}

#[cfg(all(test, feature = "test-support"))]
mod tests {
    use super::*;
    use crate::MediaType;
    use crate::blob_store::scratch;
    use crate::test_support::TestDatabase;

    #[tokio::test]
    async fn a_blob_that_cannot_be_located_is_counted_and_a_missing_one_is_not() {
        let db = TestDatabase::create().await.expect("a disposable database");
        let (root, outside) = (
            scratch::temp_root("erase-link"),
            scratch::temp_root("erase-outside"),
        );
        let store = BlobStore::open(&root).expect("the blob store opens");
        let media_type = MediaType::parse("text/plain").expect("a media type");
        let linked = store
            .store(media_type, b"linked")
            .expect("the bytes are stored")
            .digest_hex;
        let folder = root.join("sha256").join(linked.split_at(2).0);
        let moved = outside.join("folder");
        std::fs::create_dir_all(&outside).expect("the other folder is made");
        std::fs::rename(&folder, &moved).expect("the folder moves");
        std::os::unix::fs::symlink(&moved, &folder).expect("the folder becomes a link");
        let batch = [linked, "0".repeat(64)];
        let outcome = erase_batch(db.database.pool(), &store, &batch, None).await;
        let left = moved.read_dir().map_or(0, Iterator::count);
        db.cleanup().await.expect("cleanup succeeds");
        scratch::remove(&root);
        scratch::remove(&outside);

        let counts = outcome.map(|outcome| (outcome.erased, outcome.failed.len()));
        assert_eq!(counts.ok(), Some((0, 1)));
        assert_eq!(left, 1, "nothing outside the store is erased");
    }
}
