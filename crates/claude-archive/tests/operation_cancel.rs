//! A cancel stops a queued or a running import, leaves nothing of it but the raw archive, and is
//! reported once (`docs/specs/import-cancel.md`).

#![expect(
    clippy::expect_used,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

#[allow(
    dead_code,
    reason = "the shared fixtures also build records this file does not use"
)]
mod claude_export;
#[allow(
    dead_code,
    reason = "the shared setup also builds the synthetic export, which this file uses once"
)]
mod synthetic_import;

use std::sync::Arc;

use claude_export::{archive, bytes, conversation, message, text};
use ratatoskr_claude_archive::blob_store::scratch::{remove, temp_root};
use ratatoskr_claude_archive::operation_cancel::{self, CancelOutcome, CancelRequest, Rejection};
use ratatoskr_claude_archive::test_support::{TestDatabase, database_url, sha256_hex};
use ratatoskr_claude_archive::{BlobStore, Database, InitialImportWorker, PlatformUsers};
use serde_json::{Value, json};
use synthetic_import::{account, receive_for, versions, worker_on, zip};
use uuid::Uuid;

struct Setup {
    db: TestDatabase,
    /// The connections of the importer. The pool of the test database is too small for both sides.
    importer: Database,
    store: BlobStore,
    root: std::path::PathBuf,
    account: Uuid,
    user: Uuid,
    users: PlatformUsers,
    worker: Arc<InitialImportWorker>,
}

impl Setup {
    async fn new(label: &str) -> Self {
        let db = TestDatabase::create()
            .await
            .expect("a disposable database applies the definition");
        let root = temp_root(label);
        let store = BlobStore::open(&root).expect("the store opens");
        let account = account(&db).await;
        let user = Uuid::now_v7();
        let users = PlatformUsers::new(&[(user, account)]);
        let importer = Database::connect(
            &database_url(db.name()),
            2,
            std::time::Duration::from_secs(10),
        )
        .await
        .expect("the pool of the importer connects");
        let worker = Arc::new(worker_on(&importer, &store, users.clone()));
        Self {
            db,
            importer,
            store,
            root,
            account,
            user,
            users,
            worker,
        }
    }

    async fn receive(&self, archive: &[u8]) -> Uuid {
        let operation = Uuid::now_v7();
        receive_for(&self.db, &self.store, self.account, archive, operation).await;
        operation
    }

    async fn cancel(&self, operation: Uuid) -> CancelOutcome {
        self.cancel_as(operation, self.user).await
    }

    async fn cancel_as(&self, operation: Uuid, user: Uuid) -> CancelOutcome {
        let request =
            operation_cancel::decode(&command(operation, user)).expect("the command is valid");
        let mut tx = self
            .db
            .database
            .pool()
            .begin()
            .await
            .expect("a transaction");
        let outcome = operation_cancel::record(&mut tx, &self.users, &request)
            .await
            .expect("the cancel is recorded");
        tx.commit().await.expect("the cancel commits");
        outcome
    }

    async fn pass(&self) -> usize {
        self.worker
            .process_pending_once()
            .await
            .expect("the pass runs")
    }

    async fn drain(&self) {
        while self.pass().await > 0 {}
    }

    /// The states of all runs, oldest first.
    async fn states(&self) -> Vec<String> {
        sqlx::query_scalar("select state from claude_archive.import_runs order by started_at")
            .fetch_all(self.db.database.pool())
            .await
            .expect("the runs are readable")
    }

    /// The statuses reported for `operation`.
    async fn reports(&self, operation: Uuid) -> Vec<String> {
        sqlx::query_scalar(
            "select envelope #>> '{payload,status}' from claude_archive.outbox_events
             where aggregate_type = 'operation' and aggregate_id = $1 order by occurred_at",
        )
        .bind(operation.to_string())
        .fetch_all(self.db.database.pool())
        .await
        .expect("the reports are readable")
    }

    async fn count(&self, query: &'static str) -> i64 {
        sqlx::query_scalar(query)
            .fetch_one(self.db.database.pool())
            .await
            .expect("the number is readable")
    }

    async fn finish(self) {
        self.importer.close().await;
        remove(&self.root);
        self.db.cleanup().await.expect("cleanup succeeds");
    }
}

fn command(operation: Uuid, user: Uuid) -> Vec<u8> {
    bytes(&json!({
        "command_id": Uuid::now_v7(),
        "command_type": "platform.operation.cancel_requested.v1",
        "issued_at": "2026-12-24T10:15:30Z",
        "producer": "ratatoskr-platform",
        "aggregate_id": format!("operation:{operation}"),
        "correlation_id": format!("operation:{operation}"),
        "tenant_id": format!("user:{user}"),
        "schema_version": 1,
        "payload": {"operation_id": operation}
    }))
}

fn chat(uuid: &str) -> Value {
    conversation(
        uuid,
        &json!([message("m-1", None, "human", &json!([text("hi")]))]),
    )
}

/// One project with a document and five conversations.
fn export() -> Vec<u8> {
    archive(&[
        (
            "projects.json",
            &bytes(&json!([{
                "uuid": "p-1", "name": "Garden", "prompt_template": "",
                "docs": [{"uuid": "d-1", "filename": "soil.txt", "content": "Clay"}]
            }])),
        ),
        (
            "conversations.json",
            &bytes(&json!([
                chat("c-1"),
                chat("c-2"),
                chat("c-3"),
                chat("c-4"),
                chat("c-5")
            ])),
        ),
    ])
}

const ROWS: &str = "select (select count(*) from claude_archive.conversations)
                         + (select count(*) from claude_archive.projects)
                         + (select count(*) from claude_archive.completeness_reports)
                         + (select count(*) from claude_archive.outbox_events
                            where aggregate_type <> 'operation')";

#[tokio::test]
async fn a_queued_import_ends_cancelled_at_once_and_is_reported_once() {
    let setup = Setup::new("cancel-queued").await;
    let operation = setup.receive(&export()).await;
    let first = setup.cancel(operation).await;
    let states = setup.states().await;
    let second = setup.cancel(operation).await;
    setup.drain().await;
    let reports = setup.reports(operation).await;
    let rows = setup.count(ROWS).await;
    let after = setup.states().await;
    let raw = setup.store.locate(&sha256_hex(export()));
    let left = setup
        .count("select count(*) from claude_archive.operation_cancels")
        .await;
    setup.finish().await;

    assert_eq!(first, CancelOutcome::Cancelled);
    assert_eq!(states, ["cancelled"], "no pass of the importer is needed");
    assert_eq!(second, CancelOutcome::Finished);
    assert_eq!(after, ["cancelled"]);
    assert_eq!(reports, ["cancelled"]);
    assert_eq!(rows, 0);
    assert!(raw.is_ok(), "the raw archive is evidence and stays");
    assert_eq!(left, 0, "a settled cancel leaves no row");
}

#[tokio::test]
async fn a_cancel_that_overtakes_the_receipt_still_stops_the_import() {
    let setup = Setup::new("cancel-early").await;
    let operation = Uuid::now_v7();
    let early = setup.cancel(operation).await;
    receive_for(&setup.db, &setup.store, setup.account, &export(), operation).await;
    setup.drain().await;
    let states = setup.states().await;
    let reports = setup.reports(operation).await;
    setup.finish().await;

    assert_eq!(early, CancelOutcome::Recorded);
    assert_eq!(states, ["cancelled"]);
    assert_eq!(reports, ["cancelled"]);
}

/// Holds an import inside its second conversation.
const IN_THE_SECOND_CONVERSATION: [&str; 3] = [
    "create sequence claude_archive.held_rows",
    "create function claude_archive.hold_row() returns trigger language plpgsql as $$
     begin
       if nextval('claude_archive.held_rows') = 2 then
         perform pg_advisory_xact_lock(4711);
       end if;
       return new;
     end $$",
    "create trigger hold_row before insert on claude_archive.conversations
     for each row execute function claude_archive.hold_row()",
];
/// Holds an import after its last record.
const AFTER_THE_LAST_RECORD: [&str; 3] = [
    "create sequence claude_archive.held_rows",
    "create function claude_archive.hold_row() returns trigger language plpgsql as $$
     begin
       perform nextval('claude_archive.held_rows');
       perform pg_advisory_xact_lock(4711);
       return new;
     end $$",
    "create trigger hold_row before insert on claude_archive.completeness_reports
     for each row execute function claude_archive.hold_row()",
];

/// The synthetic export with one Artifact.
fn synthetic_export() -> Vec<u8> {
    let artifact = json!([{
        "id": "react-component",
        "project_id": "project-garden",
        "conversation_id": "conversation-roses",
        "message_id": "message-assistant-1",
        "type": "react",
        "title": "Garden sketch",
        "versions": versions()
    }]);
    zip("cancel", artifact, false)
}

/// What was left of an import that was cancelled while it was held.
struct Stopped {
    /// Whether the import was in the held place when the cancel came.
    held: bool,
    /// Whether the bytes that the import stores were there at that moment, and at the end.
    bytes: (bool, bool),
    requested: CancelOutcome,
    states: Vec<String>,
    reports: Vec<String>,
    rows: i64,
    /// The rows that reached the held place. A rollback does not take the count back.
    reached: i64,
    raw: bool,
}

/// Imports `archive`, cancels it at the place where `trigger` stops it, and lets it go on. `digest`
/// names bytes that the import stores.
async fn cancel_while_held(
    label: &str,
    archive: &[u8],
    digest: &str,
    trigger: [&'static str; 3],
) -> Stopped {
    let setup = Setup::new(label).await;
    for statement in trigger {
        sqlx::query(statement)
            .execute(setup.db.database.pool())
            .await
            .expect("the pause is installed");
    }
    let mut pause = setup
        .db
        .database
        .pool()
        .acquire()
        .await
        .expect("a connection holds the pause");
    sqlx::query("select pg_advisory_lock(4711)")
        .execute(&mut *pause)
        .await
        .expect("the pause is held");
    let operation = setup.receive(archive).await;
    let import = tokio::spawn({
        let worker = Arc::clone(&setup.worker);
        async move { worker.process_pending_once().await }
    });
    let mut held = false;
    for _ in 0..100 {
        held = setup
            .count(
                "select count(*) from pg_locks l join pg_database d on d.oid = l.database
                 where l.locktype = 'advisory' and not l.granted and l.objid = 4711
                   and d.datname = current_database()",
            )
            .await
            > 0;
        if held {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let before = setup.store.locate(digest).is_ok();
    let requested = setup.cancel(operation).await;
    sqlx::query("select pg_advisory_unlock(4711)")
        .execute(&mut *pause)
        .await
        .expect("the pause ends");
    drop(pause);
    let passed = import.await.expect("the import task ends");
    assert!(matches!(passed, Ok(1)), "{passed:?}");
    setup.drain().await;
    let stopped = Stopped {
        held,
        bytes: (before, setup.store.locate(digest).is_ok()),
        requested,
        states: setup.states().await,
        reports: setup.reports(operation).await,
        rows: setup.count(ROWS).await,
        reached: setup
            .count("select last_value from claude_archive.held_rows")
            .await,
        raw: setup.store.locate(&sha256_hex(archive)).is_ok(),
    };
    setup.finish().await;
    stopped
}

impl Stopped {
    fn assert_nothing_is_left(&self) {
        assert!(self.held, "the import reached the held place");
        assert_eq!(self.requested, CancelOutcome::Recorded);
        assert_eq!(self.states, ["cancelled"]);
        assert_eq!(self.reports, ["cancelled"]);
        assert_eq!(self.rows, 0);
        assert_eq!(
            self.bytes,
            (true, false),
            "bytes that no row names are erased"
        );
        assert!(self.raw, "the raw archive stays");
    }
}

#[tokio::test]
async fn a_running_import_stops_at_the_next_conversation_and_leaves_nothing() {
    let stopped = cancel_while_held(
        "cancel-running",
        &export(),
        &sha256_hex(b"Clay"),
        IN_THE_SECOND_CONVERSATION,
    )
    .await;
    stopped.assert_nothing_is_left();
    assert_eq!(stopped.reached, 2, "the third conversation was never tried");
}

#[tokio::test]
async fn a_cancel_after_the_last_record_still_stops_the_import() {
    let stopped = cancel_while_held(
        "cancel-last",
        &export(),
        &sha256_hex(b"Clay"),
        AFTER_THE_LAST_RECORD,
    )
    .await;
    stopped.assert_nothing_is_left();
}

#[tokio::test]
async fn a_running_import_of_the_synthetic_export_stops_before_it_commits() {
    let stopped = cancel_while_held(
        "cancel-synthetic-running",
        &synthetic_export(),
        &sha256_hex(b"# Garden\n"),
        AFTER_THE_LAST_RECORD,
    )
    .await;
    stopped.assert_nothing_is_left();
}

#[tokio::test]
async fn a_cancel_after_the_end_changes_nothing() {
    let setup = Setup::new("cancel-late").await;
    let operation = setup.receive(&export()).await;
    setup.drain().await;
    let outcome = setup.cancel(operation).await;
    setup.drain().await;
    let states = setup.states().await;
    let reports = setup.reports(operation).await;
    let conversations = setup
        .count("select count(*) from claude_archive.conversations")
        .await;
    setup.finish().await;

    assert_eq!(outcome, CancelOutcome::Finished);
    assert_eq!(states, ["completed"]);
    assert_eq!(reports, ["succeeded"]);
    assert_eq!(conversations, 5);
}

#[tokio::test]
async fn a_cancel_of_another_user_stops_nothing() {
    let setup = Setup::new("cancel-foreign").await;
    let operation = setup.receive(&export()).await;
    let outcome = setup.cancel_as(operation, Uuid::now_v7()).await;
    setup.drain().await;
    let reports = setup.reports(operation).await;
    let left = setup
        .count("select count(*) from claude_archive.operation_cancels")
        .await;
    setup.finish().await;

    assert_eq!(outcome, CancelOutcome::Foreign);
    assert_eq!(reports, ["succeeded"]);
    assert_eq!(left, 0);
}

#[tokio::test]
async fn an_import_goes_on_while_another_operation_waits_for_it() {
    let setup = Setup::new("cancel-shared").await;
    let first = setup.receive(&export()).await;
    let second = setup.receive(&export()).await;
    let outcome = setup.cancel(first).await;
    setup.drain().await;
    let states = setup.states().await;
    let reports = (setup.reports(first).await, setup.reports(second).await);
    setup.finish().await;

    assert_eq!(outcome, CancelOutcome::Cancelled);
    assert_eq!(states, ["completed"]);
    assert_eq!(reports.0, ["cancelled"]);
    assert_eq!(reports.1, ["succeeded"]);
}

#[tokio::test]
async fn the_same_archive_can_be_sent_again_after_a_cancel() {
    let setup = Setup::new("cancel-again").await;
    let first = setup.receive(&export()).await;
    setup.cancel(first).await;
    let second = setup.receive(&export()).await;
    setup.drain().await;
    let third = setup.receive(&export()).await;
    setup.drain().await;
    let states = setup.states().await;
    let mut reports = Vec::new();
    for operation in [first, second, third] {
        reports.extend(setup.reports(operation).await);
    }
    setup.finish().await;

    assert_eq!(
        states,
        ["cancelled", "completed"],
        "one new import, not two"
    );
    assert_eq!(reports, ["cancelled", "succeeded", "succeeded"]);
}

#[tokio::test]
async fn an_import_of_the_synthetic_export_obeys_as_well() {
    let setup = Setup::new("cancel-synthetic").await;
    let operation = setup.receive(&synthetic_export()).await;
    setup.cancel(operation).await;
    setup.drain().await;
    let states = setup.states().await;
    let rows = setup.count(ROWS).await;
    setup.finish().await;

    assert_eq!(states, ["cancelled"]);
    assert_eq!(rows, 0);
}

#[test]
fn only_a_cancel_of_platform_is_read() {
    let (operation, user) = (Uuid::now_v7(), Uuid::now_v7());
    let changed = |name: &str, value: Value| {
        let mut envelope: Value =
            serde_json::from_slice(&command(operation, user)).expect("the command is JSON");
        envelope[name] = value;
        operation_cancel::decode(&bytes(&envelope))
    };
    assert_eq!(
        operation_cancel::decode(&command(operation, user)),
        Ok(CancelRequest {
            operation_id: operation,
            tenant_ref: format!("user:{user}"),
        })
    );
    assert_eq!(
        operation_cancel::decode(b"{ not json"),
        Err(Rejection::Undecodable)
    );
    assert_eq!(
        changed("producer", json!("ratatoskr-chatgpt")),
        Err(Rejection::WrongProducer)
    );
    assert_eq!(
        changed("command_type", json!("platform.operation.other.v1")),
        Err(Rejection::WrongType)
    );
    assert_eq!(
        changed("tenant_id", Value::Null),
        Err(Rejection::MissingTenant)
    );
    assert_eq!(
        changed("payload", json!({})),
        Err(Rejection::InvalidPayload)
    );
}
