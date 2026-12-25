//! The real process erases a blob that an earlier process left without a row.

#![expect(
    clippy::expect_used,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

#[allow(dead_code, reason = "each file uses a part of the shared helper")]
mod running;

use std::time::{Duration, SystemTime};

use ratatoskr_claude_archive::blob_store::scratch;
use ratatoskr_claude_archive::test_support::{TestDatabase, database_url};
use ratatoskr_claude_archive::{BlobStore, MediaType};
use running::Running;

#[tokio::test]
async fn a_new_start_erases_an_old_blob_that_no_row_names() {
    let db = TestDatabase::create().await.expect("a disposable database");
    sqlx::query("update claude_archive.database_origin set created_at = now() - interval '1 year'")
        .execute(db.database.pool())
        .await
        .expect("the database looks old");
    let root = scratch::temp_root("sweep-start");
    let store = BlobStore::open(&root).expect("the blob store opens");
    let now = SystemTime::now(); // wall-clock: the real process compares file times with it
    let left = |text: &[u8], hours: u64| {
        let media_type = MediaType::parse("text/plain").expect("a media type");
        let blob = store.store(media_type, text).expect("the bytes are stored");
        let (folder, name) = blob.digest_hex.split_at(2);
        let path = root.join("sha256").join(folder).join(name);
        std::fs::File::open(&path)
            .and_then(|file| file.set_modified(now - Duration::from_hours(hours)))
            .expect("the file gets its age");
        path
    };
    let (old, young) = (left(b"old", 25), left(b"young", 23));

    let running = Running::start(&root, &database_url(db.name()), &[]);
    for _ in 0..300 {
        if !old.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let result = (old.exists(), young.exists());
    let log = running.log();
    drop(running);
    db.cleanup().await.expect("cleanup succeeds");
    scratch::remove(&root);

    assert_eq!(result, (false, true), "{log}");
}
