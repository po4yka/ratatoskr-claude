//! The daily pass over the blob store erases what no row names (`docs/specs/blob-store.md`).

#[allow(
    dead_code,
    reason = "the shared setup also has helpers this file does not use"
)]
mod archive_series;
#[allow(
    dead_code,
    reason = "the shared fixtures also build records this file does not use"
)]
mod claude_export;
#[allow(
    dead_code,
    reason = "the shared setup also builds records this file does not use"
)]
mod synthetic_import;

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use archive_series::{NEW, OLD, Setup, chats, project, talk};
use claude_export::{archive, bytes};
use ratatoskr_claude_archive::blob_protocol::REFERENCES;
use ratatoskr_claude_archive::blob_sweep::{BlobSweeper, SweepAges, SweepReport};
use ratatoskr_claude_archive::test_support::sha256_hex;
use ratatoskr_claude_archive::{MediaType, StoreError};
use serde_json::json;

const DAY: Duration = Duration::from_hours(24);

fn path_of(setup: &Setup, digest: &str) -> PathBuf {
    let (folder, name) = digest.split_at(2);
    setup.root.join("sha256").join(folder).join(name)
}

/// Makes a file look as if it was written `age` ago.
fn age(path: &std::path::Path, age: Duration) -> bool {
    let now = SystemTime::now(); // wall-clock: the file system gives every new file this time
    std::fs::File::open(path)
        .and_then(|file| file.set_modified(now - age))
        .is_ok()
}

fn age_all(setup: &Setup) {
    for digest in setup.blobs() {
        assert!(age(&path_of(setup, &digest), DAY * 2));
    }
}

/// Stores bytes that no row names, as a process leaves them that ends before it erases them.
fn leave(setup: &Setup, text: &str) -> Result<String, StoreError> {
    let media_type = MediaType::parse("text/plain")?;
    Ok(setup.store.store(media_type, text.as_bytes())?.digest_hex)
}

async fn sweep(setup: &Setup) -> Option<SweepReport> {
    // The disposable database is younger than the files that a test makes old.
    let _aged = setup
        .texts(
            "update claude_archive.database_origin set created_at = now() - interval '1 year'
             returning created_at::text",
        )
        .await;
    BlobSweeper::new(setup.db.database.pool().clone(), setup.store.clone())
        .sweep(SweepAges {
            raw_archive: DAY * 30,
            other: DAY,
        })
        .await
        .ok()
}

fn home(content: &str, clock: &str) -> Vec<u8> {
    let mut home = project("Home", clock, &[("d-1", "one.md")]);
    if let Some(text) = home.pointer_mut("/docs/0/content") {
        *text = json!(content);
    }
    archive(&[("projects.json", &bytes(&json!([home])))])
}

#[tokio::test]
async fn an_old_blob_without_a_row_goes_and_every_other_one_stays() {
    let setup = Setup::new("sweep-rows").await;
    setup.import(&home("kept text", OLD)).await;
    age_all(&setup);
    let named = setup.blobs();
    let old = leave(&setup, "old").unwrap_or_default();
    assert!(age(&path_of(&setup, &old), DAY * 2));
    let young = leave(&setup, "young").unwrap_or_default();
    let report = sweep(&setup).await;
    let left = setup.blobs();
    let again = sweep(&setup).await;
    setup.finish().await;

    let expected: BTreeSet<String> = named.into_iter().chain([young]).collect();
    assert_eq!(left, expected);
    assert_eq!(report.map(|report| report.erased), Some(1));
    assert_eq!(again.map(|report| report.erased), Some(0));
}

#[tokio::test]
async fn a_deletion_after_a_failed_erasure_leaves_no_byte_after_the_next_pass() {
    let setup = Setup::new("sweep-deletion").await;
    let (first, second) = (home("first text", OLD), home("second text", NEW));
    setup.import(&first).await;
    setup.import(&second).await;
    // The import erased the replaced text after its commit. Here that did not happen.
    let replaced = leave(&setup, "first text").unwrap_or_default();
    setup.delete(&first).await;
    setup.delete(&second).await;
    let before = setup.blobs();
    age_all(&setup);
    let report = sweep(&setup).await;
    let left = setup.blobs();
    let evidence: BTreeSet<String> = setup
        .texts(
            "select replace(evidence_blob_ref, 'sha256/', '')
             from claude_archive.privacy_deletion_audits",
        )
        .await
        .into_iter()
        .collect();
    setup.finish().await;

    assert!(before.contains(&replaced), "no deletion finds the text");
    assert_eq!(report.map(|report| report.erased), Some(1));
    assert_eq!(left, evidence, "only the evidence of the deletions stays");
    assert_eq!(evidence.len(), 2);
}

#[tokio::test]
async fn bytes_that_are_stored_again_count_as_new() {
    let setup = Setup::new("sweep-again").await;
    let digest = leave(&setup, "again").unwrap_or_default();
    assert!(age(&path_of(&setup, &digest), DAY * 2));
    let again = leave(&setup, "again").unwrap_or_default();
    let report = sweep(&setup).await;
    let left = setup.blobs();
    setup.finish().await;

    assert_eq!(again, digest);
    assert_eq!(report.map(|report| report.erased), Some(0));
    assert!(left.contains(&digest));
}

#[tokio::test]
async fn an_old_file_that_gets_a_row_while_the_pass_waits_stays() {
    let setup = Setup::new("sweep-lock").await;
    let digest = leave(&setup, "late row").unwrap_or_default();
    assert!(age(&path_of(&setup, &digest), DAY * 2));
    setup
        .import(&chats(&[talk("c-1", "Plan", OLD, &[("m-1", "hi")])]))
        .await;
    // An import holds the gate and has not committed the row that names the blob.
    let mut import = setup
        .db
        .database
        .pool()
        .begin()
        .await
        .expect("a transaction begins");
    sqlx::query("select pg_advisory_xact_lock_shared(hashtextextended('blob-erasure', 0))")
        .execute(&mut *import)
        .await
        .expect("the gate is shared");
    sqlx::query("update claude_archive.content_parts set blob_ref = 'sha256/' || $1")
        .bind(&digest)
        .execute(&mut *import)
        .await
        .expect("the part names the blob");
    let (report, waited) = tokio::join!(sweep(&setup), async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let present = setup.blobs().contains(&digest);
        import.commit().await.expect("the import commits");
        present
    });
    let left = setup.blobs();
    setup.finish().await;

    assert!(waited, "nothing goes while the import runs");
    assert_eq!(report.map(|report| report.erased), Some(0));
    assert!(left.contains(&digest));
}

#[tokio::test]
async fn a_file_that_is_not_ours_stays_and_is_counted() {
    let setup = Setup::new("sweep-foreign").await;
    let digest = sha256_hex(b"foreign");
    let folder = setup.root.join("sha256");
    let foreign = [
        folder.join("notes.txt"),
        folder.join("ab").join("short"),
        folder.join("ab").join("C".repeat(62)),
        folder.join("zz").join(digest.split_at(2).1),
    ];
    for path in &foreign {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("the folder is made");
        }
        std::fs::write(path, b"foreign").expect("the file is written");
        assert!(age(path, DAY * 2));
    }
    let report = sweep(&setup).await;
    let left = foreign.iter().filter(|path| path.exists()).count();
    setup.finish().await;

    // The folder with the foreign name counts once.
    assert_eq!(
        report.map(|report| (report.erased, report.unrecognized)),
        Some((0, 4))
    );
    assert_eq!(left, 4);
}

#[tokio::test]
async fn a_damaged_blob_does_not_stop_the_pass() {
    let setup = Setup::new("sweep-damaged").await;
    let damaged = leave(&setup, "damaged").unwrap_or_default();
    let other = leave(&setup, "other").unwrap_or_default();
    std::fs::write(path_of(&setup, &damaged), b"changed").expect("the file is changed");
    age_all(&setup);
    let report = sweep(&setup).await;
    let left = setup.blobs();
    setup.finish().await;

    assert_eq!(
        report.map(|report| (report.erased, report.failed)),
        Some((1, 1))
    );
    assert!(left.contains(&damaged) && !left.contains(&other));
}

#[tokio::test]
async fn a_file_from_before_the_database_stays() {
    let setup = Setup::new("sweep-origin").await;
    let digest = leave(&setup, "an archive of an earlier database").unwrap_or_default();
    assert!(age(&path_of(&setup, &digest), DAY * 400));
    let report = sweep(&setup).await;
    let left = setup.blobs();
    setup.finish().await;

    assert_eq!(
        report.map(|report| (report.erased, report.older_than_database)),
        Some((0, 1))
    );
    assert!(left.contains(&digest));
}

#[tokio::test]
async fn a_raw_archive_without_a_row_stays_for_a_month_and_is_counted() {
    let setup = Setup::new("sweep-raw").await;
    let raw = home("not received", OLD);
    let media_type = MediaType::parse("application/zip").expect("a media type");
    let digest = setup
        .store
        .store(media_type, &raw)
        .expect("the archive is stored")
        .digest_hex;
    assert!(age(&path_of(&setup, &digest), DAY * 29));
    let month = sweep(&setup).await;
    let kept = setup.blobs().contains(&digest);
    assert!(age(&path_of(&setup, &digest), DAY * 31));
    let later = sweep(&setup).await;
    let left = setup.blobs().contains(&digest);
    setup.finish().await;

    let counts = |report: SweepReport| (report.erased, report.raw_archives_kept);
    assert_eq!(month.map(counts), Some((0, 1)));
    assert_eq!(later.map(counts), Some((1, 0)));
    assert_eq!((kept, left), (true, false));
}

#[tokio::test]
async fn the_file_of_an_upload_that_ended_goes_and_a_running_one_stays() {
    let setup = Setup::new("sweep-staging").await;
    let staging = setup.root.join("staging");
    let file = |name: &str, hours: u64| {
        let path = staging.join(name);
        std::fs::write(&path, b"a part of an upload").expect("the file is written");
        assert!(age(&path, Duration::from_hours(hours)));
        path
    };
    let ended = file("019b5000-0000-7000-8000-000000000001", 25);
    let running = file("019b5000-0000-7000-8000-000000000002", 23);
    let foreign = file("notes.txt", 25);
    let report = sweep(&setup).await;
    let left = (ended.exists(), running.exists(), foreign.exists());
    setup.finish().await;

    assert_eq!(left, (false, true, true));
    assert_eq!(
        report.map(|report| (report.erased_staging, report.unrecognized)),
        Some((1, 1))
    );
}

#[tokio::test]
async fn the_reference_check_reads_every_column_that_names_a_blob() {
    let setup = Setup::new("sweep-columns").await;
    let columns: Vec<(String, String)> = sqlx::query_as(
        "select table_name::text, column_name::text from information_schema.columns
         where table_schema = 'claude_archive'
           and (column_name like '%blob\\_ref' or column_name like '%blob\\_refs')
         order by table_name, column_name",
    )
    .fetch_all(setup.db.database.pool())
    .await
    .unwrap_or_default();
    setup.finish().await;

    let unread: Vec<(String, String)> = columns
        .iter()
        .filter(|(table, column)| {
            !REFERENCES.split("exists (").any(|part| {
                part.contains(&format!("claude_archive.{table} "))
                    && part.contains(&format!(".{column} "))
            })
        })
        .cloned()
        .collect();
    assert!(columns.len() > 10, "{columns:?}");
    assert_eq!(
        unread,
        [("privacy_deletion_items".to_owned(), "blob_ref".to_owned())],
        "an item names what a deletion erases, and no other column may be left out"
    );
}
