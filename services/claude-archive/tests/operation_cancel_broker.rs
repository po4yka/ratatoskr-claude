//! Platform's cancel through a real broker under the deployed ACL: the consumer finds its durable,
//! ends the queued import and settles every delivery.

#![expect(
    clippy::expect_used,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

use std::time::Duration;

use async_nats::jetstream;
use ratatoskr_claude_archive::test_support::{Broker, TestDatabase};
use ratatoskr_claude_archive::{PlatformUsers, connect_event_bus};
use ratatoskr_claude_archive_service::operation_cancels::{
    CancelsSummary, DURABLE, consume_operation_cancels,
};
use uuid::Uuid;

fn command(operation: Uuid, user: Uuid) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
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
    .expect("the envelope serializes")
}

/// A received archive whose import has not started.
async fn queued_import(db: &TestDatabase, account: Uuid, operation: Uuid) {
    let (export, run) = (Uuid::now_v7(), Uuid::now_v7());
    sqlx::query(
        "with owner as (
             insert into claude_archive.accounts (account_id, external_account_id)
             values ($1, 'cancel')
         ), export as (
             insert into claude_archive.exports
                 (export_id, ai_archive_id, account_ref, acquisition, blob_ref, archive_hash,
                  byte_size, received_at)
             values ($2, $2, $1, 'consumer_export', 'sha256/' || repeat('0', 64),
                     decode(repeat('00', 32), 'hex'), 1, now())
         ), run as (
             insert into claude_archive.import_runs (run_id, export_id, state)
             values ($3, $2, 'received')
         )
         insert into claude_archive.platform_operation_imports
             (operation_id, export_id, import_run_id)
         values ($4, $2, $3)",
    )
    .bind(account)
    .bind(export)
    .bind(run)
    .bind(operation)
    .execute(db.database.pool())
    .await
    .expect("the queued import inserts");
}

#[tokio::test]
async fn a_cancel_from_the_commands_stream_ends_the_queued_import() {
    let broker = Broker::authorized().expect("a broker with only the Claude stanza starts");
    broker
        .provision_command_durable(DURABLE.name, DURABLE.filter_subject)
        .await
        .expect("the stream and the durable are provisioned as Edge does");
    let db = TestDatabase::create().await.expect("a disposable database");
    let (account, user, operation) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    queued_import(&db, account, operation).await;

    let client = connect_event_bus(&broker.url(), &broker.service_seed)
        .await
        .expect("the Claude identity connects");
    let consumer = DURABLE
        .attach(&jetstream::new(client))
        .await
        .expect("the durable is found under the deployed ACL");
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn({
        let pool = db.database.pool().clone();
        let users = PlatformUsers::new(&[(user, account)]);
        async move {
            consume_operation_cancels(&consumer, &pool, &users, async {
                let _ignored = stopped.await;
            })
            .await
        }
    });
    let platform = jetstream::new(broker.admin_client().await.expect("Platform connects"));
    for body in [
        b"{ not an envelope".to_vec(),
        command(Uuid::now_v7(), user),
        command(operation, user),
        command(operation, user),
    ] {
        platform
            .publish(DURABLE.filter_subject, body.into())
            .await
            .expect("Platform publishes")
            .await
            .expect("the broker acknowledges Platform");
    }
    let stream = platform
        .get_stream(DURABLE.stream)
        .await
        .expect("the stream exists");
    let mut settled = false;
    for _ in 0..100 {
        let info = stream
            .get_consumer::<jetstream::consumer::pull::Config>(DURABLE.name)
            .await
            .expect("the durable exists")
            .cached_info()
            .clone();
        settled = info.ack_floor.stream_sequence == 4;
        if settled {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(stop);
    let summary = task.await.expect("the task ends").expect("the loop stops");
    let state: String = sqlx::query_scalar("select state from claude_archive.import_runs")
        .fetch_one(db.database.pool())
        .await
        .expect("the run is readable");
    let reports: i64 = sqlx::query_scalar(
        "select count(*) from claude_archive.outbox_events
         where envelope #>> '{payload,status}' = 'cancelled'",
    )
    .fetch_one(db.database.pool())
    .await
    .expect("the reports are readable");
    db.cleanup().await.expect("cleanup succeeds");

    assert!(settled, "every delivery is settled");
    assert_eq!(state, "cancelled");
    assert_eq!(reports, 1, "the repeated command reports nothing again");
    assert_eq!(
        summary,
        CancelsSummary {
            cancelled: 1,
            recorded: 1,
            ignored: 1,
            terminated: 1,
            retried: 0,
        }
    );
}
