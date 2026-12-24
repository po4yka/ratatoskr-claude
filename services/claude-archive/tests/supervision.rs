//! What the running process does when one of its tasks cannot go on: it stays up, says so in
//! `/health/ready`, and is ready again when the cause is gone.

#![expect(
    clippy::expect_used,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use ratatoskr_claude_archive::blob_store::scratch;
use ratatoskr_claude_archive::test_support::{Broker, TestDatabase, database_url};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use uuid::Uuid;

const ACKS: &str = "ratatoskr_claude_deletion_acks";
const CANCELS: &str = "ratatoskr_claude_operation_cancels";
/// Longer than the longest restart delay of one task.
const PATIENCE: Duration = Duration::from_secs(45);

struct Service {
    process: Child,
    db: TestDatabase,
    broker: Broker,
    root: std::path::PathBuf,
    port: u16,
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a loopback port is free")
        .port()
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ended = self.process.kill();
        let _reaped = self.process.wait();
        scratch::remove(&self.root);
    }
}

impl Service {
    /// The real binary with an event bus. The caller provisions the durables.
    async fn start(label: &str) -> Self {
        let broker = Broker::authorized().expect("a broker with only the Claude stanza starts");
        broker
            .provision_streams(Duration::from_secs(1))
            .await
            .expect("the streams are provisioned");
        let db = TestDatabase::create().await.expect("a disposable database");
        let root = scratch::temp_root(label);
        let port = free_port();
        let process = Command::new(env!("CARGO_BIN_EXE_ratatoskr-claude-archive"))
            .env_clear()
            .env(
                "RATATOSKR__ADMIN__LISTEN_ADDRESS",
                format!("127.0.0.1:{port}"),
            )
            .env(
                "RATATOSKR__RECEIPT__LISTEN_ADDRESS",
                format!("127.0.0.1:{}", free_port()),
            )
            .env("RATATOSKR__STORAGE__BLOB_ROOT", &root)
            .env("RATATOSKR__STORAGE__DATABASE_URL", database_url(db.name()))
            .env(
                "RATATOSKR__RECEIPT__PLATFORM_ACCOUNTS",
                format!("{}={}", Uuid::now_v7(), Uuid::now_v7()),
            )
            .env("RATATOSKR__RECEIPT__EVENT_BUS_URL", broker.url())
            .env(
                "RATATOSKR__RECEIPT__EVENT_BUS_NKEY_SEED_PATH",
                &broker.service_seed,
            )
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("the service starts");
        Self {
            process,
            db,
            broker,
            root,
            port,
        }
    }

    async fn provision(&self, durable: &str) {
        let provisioned = if durable == ACKS {
            self.broker
                .provision_durable(
                    ACKS,
                    "evt.knowledge.deletion.acknowledged.v1",
                    Duration::from_secs(1),
                )
                .await
        } else {
            self.broker
                .provision_command_durable(CANCELS, "cmd.platform.operation.cancel_requested.v1")
                .await
        };
        provisioned.expect("the durable is provisioned as Edge does");
    }

    async fn delete(&self, stream: &str, durable: &str) {
        let admin = self
            .broker
            .admin_client()
            .await
            .expect("the setup user connects");
        async_nats::jetstream::new(admin)
            .get_stream(stream)
            .await
            .expect("the stream exists")
            .delete_consumer(durable)
            .await
            .expect("the durable is deleted");
    }

    /// The status and the body of a health route, or `None` while nothing listens.
    async fn health(&self, path: &str) -> Option<(u16, String)> {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", self.port))
            .await
            .ok()?;
        let request =
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.ok()?;
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.ok()?;
        let status = answer.split_whitespace().nth(1)?.parse().ok()?;
        Some((status, answer))
    }

    /// Waits until readiness answers `status` and its body contains `text`.
    async fn wait(&self, status: StatusCode, text: &str) -> bool {
        let start = Instant::now();
        while start.elapsed() < PATIENCE {
            if let Some((answered, body)) = self.health("/health/ready").await
                && answered == status.as_u16()
                && body.contains(text)
            {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        false
    }

    fn ended(&mut self) -> Option<ExitStatus> {
        self.process.try_wait().expect("the process is readable")
    }

    /// Stops the process as systemd does and returns its exit code.
    async fn stop(&mut self) -> Option<i32> {
        let sent = Command::new("kill")
            .args(["-TERM", &self.process.id().to_string()])
            .status()
            .expect("the signal is sent");
        assert!(sent.success());
        for _ in 0..200 {
            if let Some(status) = self.ended() {
                return status.code();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        None
    }
}

#[tokio::test]
async fn a_lost_durable_withdraws_readiness_until_edge_provisions_it_again() {
    let mut service = Service::start("supervision-durable").await;
    let waiting = service.wait(StatusCode::SERVICE_UNAVAILABLE, ACKS).await;
    service.provision(ACKS).await;
    service.provision(CANCELS).await;
    let started = service.wait(StatusCode::OK, CANCELS).await;
    service.delete("ratatoskr_commands", CANCELS).await;
    let withdrawn = service.wait(StatusCode::SERVICE_UNAVAILABLE, CANCELS).await;
    let ended = service.ended();
    service.provision(CANCELS).await;
    let recovered = service.wait(StatusCode::OK, CANCELS).await;
    let exit = service.stop().await;

    assert!(waiting, "not ready while Edge has not provisioned anything");
    assert!(started, "ready with both durables");
    assert!(withdrawn, "not ready without the durable: {ended:?}");
    assert_eq!(ended, None, "the process goes on");
    assert!(recovered, "ready again without a restart of the process");
    assert_eq!(exit, Some(0));
}

#[tokio::test]
async fn an_event_that_can_never_be_published_withdraws_readiness_and_ends_nothing() {
    let mut service = Service::start("supervision-event").await;
    service.provision(ACKS).await;
    service.provision(CANCELS).await;
    let started = service.wait(StatusCode::OK, "outbox").await;
    let event = Uuid::now_v7();
    sqlx::query(
        "insert into claude_archive.outbox_events
             (event_id, event_type, tenant_ref, aggregate_type, aggregate_id, envelope,
              payload_digest, correlation_id, occurred_at)
         values ($1, 'ai_archive.archive.imported.v1', $2, 'archive', 'ai_archive:x', '{}',
                 decode(repeat('00', 32), 'hex'), 'operation:x', now())",
    )
    .bind(event)
    .bind(format!("user:{}", Uuid::now_v7()))
    .execute(service.db.database.pool())
    .await
    .expect("the broken event inserts");
    let withdrawn = service
        .wait(StatusCode::SERVICE_UNAVAILABLE, "outbox")
        .await;
    let live = service.health("/health/live").await;
    let ended = service.ended();
    sqlx::query("delete from claude_archive.outbox_events where event_id = $1")
        .bind(event)
        .execute(service.db.database.pool())
        .await
        .expect("the broken event is removed");
    let recovered = service.wait(StatusCode::OK, "outbox").await;
    let exit = service.stop().await;

    assert!(started);
    assert!(
        withdrawn,
        "not ready while an event cannot go out: {ended:?}"
    );
    assert_eq!(live.map(|(status, _)| status), Some(200));
    assert!(recovered, "ready again when the event is gone");
    assert_eq!(exit, Some(0));
}
