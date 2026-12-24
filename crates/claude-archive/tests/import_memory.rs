//! The memory of a streamed import, measured as the peak resident set of this process.
//!
//! This file holds one test, because every test of a file shares the process that is measured.
//! `CLAUDE_ARCHIVE_TEST_EXPORT_MIB` and `CLAUDE_ARCHIVE_TEST_CONVERSATION_MIB` repeat the
//! measurement at another size, for example 452 and 65 with `--release`.
#![cfg(target_os = "linux")]
#![expect(
    clippy::expect_used,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

#[allow(
    dead_code,
    reason = "the shared setup also builds the synthetic export, which this file does not use"
)]
mod synthetic_import;

use std::io::Write as _;
use std::sync::Arc;

use ratatoskr_claude_archive::blob_store::scratch::{remove, temp_root};
use ratatoskr_claude_archive::test_support::TestDatabase;
use ratatoskr_claude_archive::{
    BlobStore, InitialImportWorker, Limits, ParserRegistry, PlatformUsers,
};
use synthetic_import::{account, limits, receive};
use uuid::Uuid;

const MIB: usize = 1024 * 1024;
const MESSAGE_BYTES: usize = 32 * 1024;

#[expect(
    clippy::disallowed_methods,
    reason = "the size of a measurement is no configuration of the service"
)]
fn size(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// The peak resident set since the last [`reset_peak`], in bytes.
fn peak() -> usize {
    std::fs::read_to_string("/proc/self/status")
        .expect("the kernel reports this process")
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|value| value.trim().strip_suffix("kB"))
        .and_then(|value| value.trim().parse::<usize>().ok())
        .expect("the peak is a number")
        * 1024
}

fn reset_peak() {
    std::fs::write("/proc/self/clear_refs", "5").expect("the kernel resets the peak");
}

/// Writes one conversation of about `bytes` bytes.
fn conversation(out: &mut impl std::io::Write, number: usize, bytes: usize) {
    write!(
        out,
        "{{\"uuid\":\"c-{number}\",\"name\":\"n\",\"chat_messages\":["
    )
    .expect("the entry writes");
    for index in 0..bytes.div_ceil(MESSAGE_BYTES) {
        let mut text = String::with_capacity(MESSAGE_BYTES + 64);
        let mut word = number * 1_000_003 + index;
        while text.len() < MESSAGE_BYTES {
            word = word.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            text.push_str(&(word >> 40).to_string());
            text.push(' ');
        }
        write!(
            out,
            "{}{{\"uuid\":\"m-{index}\",\"sender\":\"human\",\"content\":[{{\"type\":\"text\",\"text\":\"{text}\"}}]}}",
            if index == 0 { "" } else { "," }
        )
        .expect("the entry writes");
    }
    out.write_all(b"]}").expect("the entry writes");
}

fn export(total: usize, largest: usize) -> Vec<u8> {
    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    writer
        .start_file(
            "conversations.json",
            zip::write::SimpleFileOptions::default().compression_level(Some(1)),
        )
        .expect("the entry starts");
    writer.write_all(b"[").expect("the entry writes");
    conversation(&mut writer, 0, largest);
    let small = MIB.min(largest);
    for number in 1..=total.saturating_sub(largest).div_ceil(small) {
        writer.write_all(b",").expect("the entry writes");
        conversation(&mut writer, number, small);
    }
    writer.write_all(b"]").expect("the entry writes");
    writer.finish().expect("the archive closes").into_inner()
}

#[tokio::test]
async fn the_peak_follows_the_largest_conversation_and_not_the_export() {
    let total = size("CLAUDE_ARCHIVE_TEST_EXPORT_MIB", 32) * MIB;
    let largest = size("CLAUDE_ARCHIVE_TEST_CONVERSATION_MIB", 1) * MIB;
    let db = TestDatabase::create()
        .await
        .expect("a disposable database applies the definition");
    let root = temp_root("import-memory");
    let store = BlobStore::open(&root).expect("the store opens");
    let account = account(&db).await;
    receive(&db, &store, account, &export(total, largest)).await;
    let worker = InitialImportWorker::new(
        db.database.pool().clone(),
        store,
        Arc::new(ParserRegistry::runtime().expect("the runtime registry is valid")),
        Limits {
            max_archive_bytes: 1024 * 1024 * 1024,
            max_entry_bytes: 1024 * 1024 * 1024,
            max_total_extracted_bytes: 1024 * 1024 * 1024,
            max_record_bytes: 100 * 1024 * 1024,
            ..limits()
        },
        PlatformUsers::new(&[(Uuid::now_v7(), account)]),
    );
    reset_peak();
    let before = peak();
    let started = std::time::Instant::now();
    let imported = worker.process_pending_once().await;
    let grown = peak().saturating_sub(before);
    let elapsed = started.elapsed();
    let (state, stored): (String, i64) = sqlx::query_as(
        "select (select state from claude_archive.import_runs),
                (select count(*) from claude_archive.conversations)",
    )
    .fetch_one(db.database.pool())
    .await
    .expect("the import is readable");
    remove(&root);
    db.cleanup().await.expect("cleanup succeeds");

    let summary = format!(
        "export {} MiB, largest conversation {} MiB, {stored} conversations: the peak grew by {} \
         MiB in {elapsed:.1?}",
        total / MIB,
        largest / MIB,
        grown / MIB
    );
    let _written = writeln!(std::io::stderr(), "{summary}");
    assert!(matches!(imported, Ok(1)), "{imported:?}");
    assert_eq!(state, "completed", "{summary}");
    assert!(grown < 6 * largest + 22 * MIB, "{summary}");
}
