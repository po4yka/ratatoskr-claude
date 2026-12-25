//! The real process erases a blob that an earlier process left without a row.

#![expect(
    clippy::expect_used,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime};

use ratatoskr_claude_archive::blob_store::scratch;
use ratatoskr_claude_archive::test_support::{TestDatabase, database_url};
use ratatoskr_claude_archive::{BlobStore, MediaType};

fn free_address() -> String {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a loopback port is free")
        .to_string()
}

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

    let mut process = Command::new(env!("CARGO_BIN_EXE_ratatoskr-claude-archive"))
        .env_clear()
        .env("RATATOSKR__ADMIN__LISTEN_ADDRESS", free_address())
        .env("RATATOSKR__RECEIPT__LISTEN_ADDRESS", free_address())
        .env("RATATOSKR__STORAGE__BLOB_ROOT", &root)
        .env("RATATOSKR__STORAGE__DATABASE_URL", database_url(db.name()))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("the service starts");
    for _ in 0..300 {
        if !old.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let result = (old.exists(), young.exists());
    process.kill().expect("the service stops");
    let _status = process.wait();
    db.cleanup().await.expect("cleanup succeeds");
    scratch::remove(&root);

    assert_eq!(result, (false, true));
}
