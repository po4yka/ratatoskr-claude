//! An archive whose import ended without a result can be sent again: the new operation gets a new
//! import (`docs/specs/archive-receipt.md`).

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
    reason = "the shared setup also builds records this file does not use"
)]
mod synthetic_import;

use std::sync::Arc;

use claude_export::{archive, bytes, conversation, message, text};
use ratatoskr_claude_archive::blob_store::scratch::{remove, temp_root};
use ratatoskr_claude_archive::operation_cancel::{self, CancelOutcome, CancelRequest};
use ratatoskr_claude_archive::privacy_deletion::{
    PrivacyDeletionExecutor, PrivacyDeletionPlanner, RawExportDeletionPlanRequest,
    ResolvedDeletionBlob,
};
use ratatoskr_claude_archive::test_support::{TestDatabase, sha256_hex};
use ratatoskr_claude_archive::{BlobStore, InitialImportWorker, ParserRegistry, PlatformUsers};
use serde_json::json;
use synthetic_import::{account, limits, receive_for, worker, zip};
use uuid::Uuid;

struct Setup {
    db: TestDatabase,
    store: BlobStore,
    root: std::path::PathBuf,
    account: Uuid,
    user: Uuid,
    users: PlatformUsers,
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
        Self {
            db,
            store,
            root,
            account,
            user,
            users: PlatformUsers::new(&[(user, account)]),
        }
    }

    async fn receive(&self, archive: &[u8], operation: Uuid) {
        receive_for(&self.db, &self.store, self.account, archive, operation).await;
    }

    /// Receives `archive` for a new operation.
    async fn send(&self, archive: &[u8]) -> Uuid {
        let operation = Uuid::now_v7();
        self.receive(archive, operation).await;
        operation
    }

    /// Runs the import worker until it has nothing to do.
    async fn drain(&self) {
        Self::drain_with(&worker(&self.db, &self.store, self.users.clone())).await;
    }

    async fn drain_with(worker: &InitialImportWorker) {
        while worker.process_pending_once().await.expect("the pass runs") > 0 {}
    }

    /// Loses the stored bytes of `archive`, as a damaged disk does.
    fn lose(&self, archive: &[u8]) {
        let raw = self
            .store
            .locate(&sha256_hex(archive))
            .expect("the archive is stored");
        self.store.erase(&raw).expect("the bytes are erased");
    }

    /// An archive whose first import failed, because its bytes were lost.
    async fn failed(&self, archive: &[u8]) -> Uuid {
        let operation = self.send(archive).await;
        self.lose(archive);
        self.drain().await;
        assert_eq!(self.reports(operation).await, ["failed"]);
        operation
    }

    /// The states of the runs of `archive`, oldest first.
    async fn states(&self, archive: &[u8]) -> Vec<String> {
        sqlx::query_scalar(
            "select r.state from claude_archive.import_runs r
             join claude_archive.exports e on e.export_id = r.export_id
             where encode(e.archive_hash, 'hex') = $1 order by r.started_at, r.run_id",
        )
        .bind(sha256_hex(archive))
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

    async fn titles(&self) -> Vec<String> {
        sqlx::query_scalar(
            "select external_conversation_id from claude_archive.conversations
             order by external_conversation_id",
        )
        .fetch_all(self.db.database.pool())
        .await
        .expect("the conversations are readable")
    }

    async fn execute(&self, statement: &'static str) {
        sqlx::query(statement)
            .execute(self.db.database.pool())
            .await
            .expect("the statement runs");
    }

    async fn export_id(&self, archive: &[u8]) -> Uuid {
        sqlx::query_scalar(
            "select export_id from claude_archive.exports where encode(archive_hash, 'hex') = $1",
        )
        .bind(sha256_hex(archive))
        .fetch_one(self.db.database.pool())
        .await
        .expect("the export is recorded")
    }

    /// Plans the deletion of `archive` and answers the request.
    async fn plan_deletion(&self, archive: &[u8]) -> Uuid {
        let request = Uuid::now_v7();
        PrivacyDeletionPlanner::new(self.db.database.pool().clone())
            .plan_raw_export(&RawExportDeletionPlanRequest {
                tenant_ref: self.account.to_string(),
                account_id: self.account,
                request_id: request,
                request_key: format!("again-{request}"),
                correlation_id: format!("privacy-delete:{request}"),
                export_id: self.export_id(archive).await,
            })
            .await
            .expect("the deletion is planned");
        request
    }

    async fn delete(&self, request: Uuid) {
        let keys: Vec<String> = sqlx::query_scalar(
            "select distinct blob_ref from claude_archive.privacy_deletion_items
             where request_id = $1 and action = 'erase_blob' and blob_ref is not null",
        )
        .bind(request)
        .fetch_all(self.db.database.pool())
        .await
        .expect("the erase items are readable");
        let resolved: Vec<ResolvedDeletionBlob> = keys
            .into_iter()
            .map(|key| ResolvedDeletionBlob {
                reference: self
                    .store
                    .locate(key.trim_start_matches("sha256/"))
                    .expect("the blob is stored"),
                key,
            })
            .collect();
        PrivacyDeletionExecutor::new(self.db.database.pool().clone())
            .finalize_with_blob_store(request, &self.store, &resolved, None)
            .await
            .expect("the deletion completes");
    }

    async fn count(&self, query: &'static str) -> i64 {
        sqlx::query_scalar(query)
            .fetch_one(self.db.database.pool())
            .await
            .expect("the number is readable")
    }

    async fn finish(self) {
        remove(&self.root);
        self.db.cleanup().await.expect("cleanup succeeds");
    }
}

/// A provider export with one conversation for each id.
fn export(conversations: &[&str]) -> Vec<u8> {
    let chats: Vec<_> = conversations
        .iter()
        .map(|id| {
            conversation(
                id,
                &json!([message("m-1", None, "human", &json!([text("hi")]))]),
            )
        })
        .collect();
    archive(&[("conversations.json", &bytes(&json!(chats)))])
}

#[tokio::test]
async fn a_failed_archive_that_is_sent_again_is_imported() {
    let setup = Setup::new("again-failed").await;
    let archive = export(&["c-1"]);
    let first = setup.failed(&archive).await;
    let second = setup.send(&archive).await;
    setup.drain().await;
    // Platform delivers the second operation once more.
    setup.receive(&archive, second).await;
    setup.receive(&archive, first).await;
    setup.drain().await;
    let states = setup.states(&archive).await;
    let reports = (setup.reports(first).await, setup.reports(second).await);
    let titles = setup.titles().await;
    setup.finish().await;

    assert_eq!(states, ["failed", "completed"]);
    assert_eq!(reports.0, ["failed"], "the first result stands");
    assert_eq!(reports.1, ["succeeded"]);
    assert_eq!(titles, ["c-1"]);
}

#[tokio::test]
async fn an_operation_that_comes_twice_before_the_import_gets_one_run() {
    let setup = Setup::new("again-redelivered").await;
    let archive = export(&["c-1"]);
    setup.failed(&archive).await;
    let second = setup.send(&archive).await;
    setup.receive(&archive, second).await;
    setup.drain().await;
    let states = setup.states(&archive).await;
    let reports = setup.reports(second).await;
    setup.finish().await;

    assert_eq!(states, ["failed", "completed"]);
    assert_eq!(reports, ["succeeded"]);
}

#[tokio::test]
async fn a_quarantined_archive_that_is_sent_again_is_imported() {
    let setup = Setup::new("again-quarantined").await;
    let archive = export(&["c-1"]);
    setup.failed(&archive).await;
    // Nothing quarantines a whole archive yet, so the state is written here.
    setup
        .execute("update claude_archive.import_runs set state = 'quarantined'")
        .await;
    let second = setup.send(&archive).await;
    setup.drain().await;
    let states = setup.states(&archive).await;
    let reports = setup.reports(second).await;
    setup.finish().await;

    assert_eq!(states, ["quarantined", "completed"]);
    assert_eq!(reports, ["succeeded"]);
}

#[tokio::test]
async fn the_new_import_uses_the_parser_of_the_present_release() {
    let setup = Setup::new("again-parser").await;
    let archive = zip("again", json!([]), false);
    let first = setup.send(&archive).await;
    // A release without a parser for this schema.
    Setup::drain_with(&InitialImportWorker::new(
        setup.db.database.pool().clone(),
        setup.store.clone(),
        Arc::new(ParserRegistry::default()),
        limits(),
        setup.users.clone(),
    ))
    .await;
    let second = setup.send(&archive).await;
    setup.drain().await;
    let states = setup.states(&archive).await;
    let reports = (setup.reports(first).await, setup.reports(second).await);
    let parsed = setup
        .count("select count(*) from claude_archive.exports where parser_version is not null")
        .await;
    setup.finish().await;

    assert_eq!(states.first().map(String::as_str), Some("failed"));
    assert_eq!(states.len(), 2);
    assert_eq!(reports.0, ["failed"]);
    assert_ne!(reports.1, ["failed"]);
    assert_eq!(parsed, 1, "a reparse finds the parser of the new import");
}

#[tokio::test]
async fn two_operations_for_one_failed_archive_share_one_new_import() {
    let setup = Setup::new("again-two").await;
    let archive = export(&["c-1"]);
    setup.failed(&archive).await;
    let (second, third) = tokio::join!(setup.send(&archive), setup.send(&archive));
    let (one, two) = (
        worker(&setup.db, &setup.store, setup.users.clone()),
        worker(&setup.db, &setup.store, setup.users.clone()),
    );
    let (left, right) = tokio::join!(one.process_pending_once(), two.process_pending_once());
    left.expect("the first worker runs");
    right.expect("the second worker runs");
    setup.drain().await;
    let states = setup.states(&archive).await;
    let reports = (setup.reports(second).await, setup.reports(third).await);
    setup.finish().await;

    assert_eq!(states, ["failed", "completed"]);
    assert_eq!(reports.0, ["succeeded"]);
    assert_eq!(reports.1, ["succeeded"]);
}

#[tokio::test]
async fn an_operation_that_was_bound_late_joins_the_new_import() {
    let setup = Setup::new("again-late").await;
    let archive = export(&["c-1"]);
    setup.failed(&archive).await;
    setup.send(&archive).await;
    // The receipt read the failed run just before the new one was made.
    let late = setup.send(&archive).await;
    let importer = worker(&setup.db, &setup.store, setup.users.clone());
    importer
        .process_pending_once()
        .await
        .expect("the new run is made");
    sqlx::query(
        "update claude_archive.platform_operation_imports set import_run_id =
             (select run_id from claude_archive.import_runs where state = 'failed')
         where operation_id = $1",
    )
    .bind(late)
    .execute(setup.db.database.pool())
    .await
    .expect("the binding is moved");
    setup.drain().await;
    let states = setup.states(&archive).await;
    let reports = setup.reports(late).await;
    setup.finish().await;

    assert_eq!(states, ["failed", "completed"]);
    assert_eq!(reports, ["succeeded"]);
}

#[tokio::test]
async fn an_import_with_a_result_is_not_repeated() {
    let setup = Setup::new("again-result").await;
    let archive = export(&["c-1"]);
    setup.failed(&archive).await;
    setup.send(&archive).await;
    setup.drain().await;
    // A reparse leaves a completed run of its own.
    setup
        .execute(
            "insert into claude_archive.import_runs (run_id, export_id, state, finished_at)
             select gen_random_uuid(), export_id, 'completed', now() from claude_archive.exports",
        )
        .await;
    let third = setup.send(&archive).await;
    setup.drain().await;
    let states = setup.states(&archive).await;
    let reports = setup.reports(third).await;
    setup.finish().await;

    assert_eq!(states, ["failed", "completed", "completed"]);
    assert_eq!(reports, ["succeeded"]);
}

#[tokio::test]
async fn what_another_archive_stored_stays() {
    let setup = Setup::new("again-others").await;
    let archive = export(&["c-1", "c-2"]);
    let other = archive_with_a_gap();
    setup.failed(&archive).await;
    setup.send(&other).await;
    setup.drain().await;
    let before = setup.states(&other).await;
    setup.send(&archive).await;
    setup.drain().await;
    let after = setup.states(&other).await;
    let titles = setup.titles().await;
    let observed = setup
        .count(
            "select count(distinct export_id) from claude_archive.export_observations
             where subject_kind = 'conversation'",
        )
        .await;
    setup.finish().await;

    assert_eq!(before, ["partial"]);
    assert_eq!(after, before);
    assert_eq!(titles, ["c-1", "c-2", "c-3"]);
    assert_eq!(observed, 2);
}

/// An export of which one record cannot be read.
fn archive_with_a_gap() -> Vec<u8> {
    let chat = conversation(
        "c-3",
        &json!([message("m-1", None, "human", &json!([text("hi")]))]),
    );
    archive(&[("conversations.json", &bytes(&json!([chat, {"name": "x"}])))])
}

#[tokio::test]
async fn a_cancel_of_the_new_operation_is_obeyed_before_the_new_import_exists() {
    let setup = Setup::new("again-cancel").await;
    let archive = export(&["c-1"]);
    setup.failed(&archive).await;
    let second = setup.send(&archive).await;
    let mut tx = setup
        .db
        .database
        .pool()
        .begin()
        .await
        .expect("a transaction");
    let outcome = operation_cancel::record(
        &mut tx,
        &setup.users,
        &CancelRequest {
            operation_id: second,
            tenant_ref: format!("user:{}", setup.user),
        },
    )
    .await
    .expect("the cancel is recorded");
    tx.commit().await.expect("the cancel commits");
    setup.drain().await;
    let states = setup.states(&archive).await;
    let reports = setup.reports(second).await;
    setup.finish().await;

    assert_eq!(outcome, CancelOutcome::Cancelled);
    assert_eq!(states, ["failed"]);
    assert_eq!(reports, ["cancelled"]);
}

#[tokio::test]
async fn a_planned_deletion_of_the_archive_allows_no_new_import() {
    let setup = Setup::new("again-planned").await;
    let archive = export(&["c-1"]);
    setup.failed(&archive).await;
    setup.receive(&archive, Uuid::now_v7()).await;
    setup.lose(&archive);
    setup.drain().await;
    let request = setup.plan_deletion(&archive).await;
    let last = setup.send(&archive).await;
    setup.drain().await;
    let states = setup.states(&archive).await;
    let reports = setup.reports(last).await;
    setup.delete(request).await;
    let left = setup
        .count(
            "select (select count(*) from claude_archive.exports)
                  + (select count(*) from claude_archive.import_runs)
                  + (select count(*) from claude_archive.conversations)",
        )
        .await;
    setup.finish().await;

    assert_eq!(states, ["failed", "failed"]);
    assert_eq!(reports, ["failed"], "the operation still gets a result");
    assert_eq!(left, 0);
}

#[tokio::test]
async fn a_deletion_removes_both_imports() {
    let setup = Setup::new("again-deleted").await;
    let archive = export(&["c-1"]);
    setup.failed(&archive).await;
    setup.send(&archive).await;
    setup.drain().await;
    let states = setup.states(&archive).await;
    let request = setup.plan_deletion(&archive).await;
    setup.delete(request).await;
    let left = setup
        .count(
            "select (select count(*) from claude_archive.exports)
                  + (select count(*) from claude_archive.import_runs)
                  + (select count(*) from claude_archive.conversations)",
        )
        .await;
    setup.finish().await;

    assert_eq!(states, ["failed", "completed"]);
    assert_eq!(left, 0);
}
