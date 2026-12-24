//! Reads the export from its raw archive, one record per request.
//!
//! The reader owns the archive on a blocking thread and answers one request at a time. The importer
//! asks for the next record only after it stored the last one, so exactly one record is in memory
//! whatever the size of the export.

use std::io::Read as _;

use tokio::sync::{mpsc, oneshot};

use super::records::{Record, Records};
use super::{Fragment, ListedPart, RecordKind, escapes, manifest, parse_record};
use crate::archive_inspection::ArchiveInventory;
use crate::{ArchiveError, BlobRef, BlobStore};

/// The largest `manifest.json` that is read.
const MAX_MANIFEST_BYTES: u64 = 16 * 1024 * 1024;

/// One thing the reader found.
#[derive(Debug)]
pub(crate) enum Item {
    /// The records of one project or conversation, or the count of something that was not stored.
    Fragment(Box<Fragment>),
    /// The parts of the export that `manifest.json` lists.
    Manifest(Vec<ListedPart>),
}

/// The importer's side of the reader.
#[derive(Debug)]
pub(crate) struct ExportStream {
    requests: mpsc::Sender<oneshot::Sender<Result<Option<Item>, ArchiveError>>>,
    recognized: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl ExportStream {
    /// Starts to read the accepted `inventory` of `raw`. The thread ends when this value is dropped.
    pub(crate) fn open(
        store: BlobStore,
        raw: BlobRef,
        inventory: ArchiveInventory,
        max_record_bytes: u64,
    ) -> Self {
        let (requests, mut incoming) =
            mpsc::channel::<oneshot::Sender<Result<Option<Item>, ArchiveError>>>(1);
        let recognized = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let seen = std::sync::Arc::clone(&recognized);
        tokio::task::spawn_blocking(move || {
            let limit = usize::try_from(max_record_bytes).unwrap_or(usize::MAX);
            let mut answer = |result: Result<Option<Item>, ArchiveError>| {
                incoming
                    .blocking_recv()
                    .is_some_and(|request| request.send(result).is_ok())
            };
            let mut emit = |item: Item| answer(Ok(Some(item)));
            let result = read(&store, &raw, &inventory, limit, &seen, &mut emit);
            match result {
                Ok(()) => while answer(Ok(None)) {},
                Err(error) => {
                    let _delivered = answer(Err(error));
                }
            }
        });
        Self {
            requests,
            recognized,
        }
    }

    /// The next record, or `None` at the end of the export.
    ///
    /// # Errors
    ///
    /// Returns [`ArchiveError`] when the archive cannot be read, or when the reader stopped.
    pub(crate) async fn next(&mut self) -> Result<Option<Item>, ArchiveError> {
        let stopped = || ArchiveError::Io(std::io::Error::other("the export reader stopped"));
        let (sender, receiver) = oneshot::channel();
        self.requests.send(sender).await.map_err(|_| stopped())?;
        receiver.await.map_err(|_| stopped())?
    }

    /// Whether anything read so far belongs to a Claude export.
    pub(crate) fn recognized(&self) -> bool {
        self.recognized.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// Whether the first JSON entry is one object with a `schema` text.
pub(crate) fn names_its_schema(
    store: &BlobStore,
    raw: &BlobRef,
    inventory: &ArchiveInventory,
    max_record_bytes: u64,
) -> Result<bool, ArchiveError> {
    let Some(first) = inventory.entries().iter().find(|entry| {
        std::path::Path::new(entry.path())
            .extension()
            .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
    }) else {
        return Ok(false);
    };
    let file = std::io::BufReader::new(store.open_verified(raw)?);
    let mut archive = zip::ZipArchive::new(file).map_err(|_| ArchiveError::InvalidZip)?;
    let entry = archive
        .by_index(first.index())
        .map_err(|_| ArchiveError::InvalidZip)?;
    let limit = usize::try_from(max_record_bytes).unwrap_or(usize::MAX);
    let mut records = Records::new(entry.take(first.uncompressed_size()), limit);
    if records.is_root_array().unwrap_or(false) {
        return Ok(false);
    }
    Ok(match records.next() {
        Ok(Some(Record::Bytes(bytes))) => serde_json::from_slice::<serde_json::Value>(&bytes)
            .is_ok_and(|root| root.get("schema").is_some_and(serde_json::Value::is_string)),
        _ => false,
    })
}

/// Reads every entry. `emit` returns `false` when nobody listens any longer.
fn read(
    store: &BlobStore,
    raw: &BlobRef,
    inventory: &ArchiveInventory,
    limit: usize,
    recognized: &std::sync::atomic::AtomicBool,
    emit: &mut impl FnMut(Item) -> bool,
) -> Result<(), ArchiveError> {
    let recognize = || recognized.store(true, std::sync::atomic::Ordering::Release);
    let file = std::io::BufReader::new(store.open_verified(raw)?);
    let mut archive = zip::ZipArchive::new(file).map_err(|_| ArchiveError::InvalidZip)?;
    for planned in inventory.entries() {
        let name = planned
            .path()
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase();
        if std::path::Path::new(&name)
            .extension()
            .is_none_or(|extension| extension != "json")
        {
            if !emit(count(|findings| findings.unknown_files = 1)) {
                return Ok(());
            }
            continue;
        }
        let entry = archive
            .by_index(planned.index())
            .map_err(|_| ArchiveError::InvalidZip)?;
        // An entry that delivers more than it declared is cut, and is then not whole.
        let mut entry = entry.take(planned.uncompressed_size().saturating_add(1));
        if name == "manifest.json" {
            let mut bytes = Vec::new();
            let complete = entry
                .by_ref()
                .take(MAX_MANIFEST_BYTES + 1)
                .read_to_end(&mut bytes);
            let parsed = match complete {
                Ok(length)
                    if u64::try_from(length).is_ok_and(|size| size <= MAX_MANIFEST_BYTES) =>
                {
                    serde_json::from_slice::<serde_json::Value>(&bytes).ok()
                }
                Ok(_) => None,
                Err(error) => unreadable_entry(error)?,
            };
            let item = match parsed {
                Some(value) => {
                    recognize();
                    Item::Manifest(manifest::listed_parts(&value))
                }
                None => count(|findings| findings.unreadable_records = 1),
            };
            if !emit(item) {
                return Ok(());
            }
            continue;
        }
        let mut records = Records::new(entry, limit);
        loop {
            let record = match records.next() {
                Ok(Some(record)) => record,
                Ok(None) => break,
                Err(error) => {
                    unreadable_entry::<()>(error)?;
                    if !emit(count(|findings| findings.unreadable_records = 1)) {
                        return Ok(());
                    }
                    break;
                }
            };
            let item = item_of(record, limit, recognized);
            if !emit(item) {
                return Ok(());
            }
        }
        if records.is_array() && matches!(name.as_str(), "conversations.json" | "projects.json") {
            recognize();
        }
    }
    Ok(())
}

fn item_of(record: Record, limit: usize, recognized: &std::sync::atomic::AtomicBool) -> Item {
    let Record::Bytes(mut bytes) = record else {
        return count(|findings| findings.unreadable_records = 1);
    };
    let replaced = escapes::repair(&mut bytes);
    let value = serde_json::from_slice::<serde_json::Value>(&bytes);
    drop(bytes);
    let Some((kind, mut fragment)) = value.ok().and_then(|value| parse_record(value, limit)) else {
        return count(|findings| findings.unreadable_records = 1);
    };
    if matches!(
        kind,
        RecordKind::Conversation | RecordKind::Project | RecordKind::User
    ) {
        recognized.store(true, std::sync::atomic::Ordering::Release);
    }
    fragment.findings.replaced_characters = replaced;
    Item::Fragment(Box::new(fragment))
}

fn count(set: impl FnOnce(&mut crate::CompletenessCounts)) -> Item {
    let mut fragment = Fragment::default();
    set(&mut fragment.findings);
    Item::Fragment(Box::new(fragment))
}

/// `None` when the bytes of the entry are damaged: that entry ends, and the next one is read. A
/// failure of the disk is an error, because it says nothing about the export.
fn unreadable_entry<T>(error: std::io::Error) -> Result<Option<T>, ArchiveError> {
    match error.kind() {
        std::io::ErrorKind::InvalidData
        | std::io::ErrorKind::InvalidInput
        | std::io::ErrorKind::UnexpectedEof => Ok(None),
        _ => Err(ArchiveError::Io(error)),
    }
}
