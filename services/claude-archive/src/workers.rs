//! The supervised tasks of the process: the probes of the database and of the blob store, the
//! import worker, the sweep of the blob store, the relay of the outbox and the two consumers.
//!
//! `ratatoskr-service-runtime` restarts a task that stops and withdraws readiness meanwhile. The
//! relay is the one of this service, because an erasure needs the stream sequence of every
//! published copy of a fact and waits for the relay (ADR-0012 of `ratatoskr-contracts`).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use ratatoskr_claude_archive::blob_store::BlobStore;
use ratatoskr_claude_archive::blob_sweep::{BlobSweeper, SweepAges};
use ratatoskr_claude_archive::{
    Database, InitialImportWorker, OutboxPublisher, PlatformUsers, connect_event_bus,
};
use ratatoskr_service_runtime::{
    Attempt, DrainError, Inbox, InboxProcessor, Readiness, SchemaName, SchemaNameError, Supervisor,
    connect_when_up,
};
use secrecy::{ExposeSecret as _, SecretString};
use sqlx::PgPool;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::deletion_acks::{self, AckHandler};
use crate::operation_cancels::{self, CancelHandler};

/// The acknowledgement wait that Edge provisions for every durable of this service.
pub(crate) const ACK_WAIT: Duration = Duration::from_secs(30);
/// How often the database and the blob store are probed: seldom enough to be no load, often enough
/// that readiness is at most one scrape late.
const PROBE_INTERVAL: Duration = Duration::from_secs(5);
/// The pause between two passes of the relay.
const RELAY_INTERVAL: Duration = Duration::from_secs(2);
/// The pause between two looks for a received archive.
const IMPORT_INTERVAL: Duration = Duration::from_millis(250);

/// The pause between two passes over the blob store.
const SWEEP_INTERVAL: Duration = Duration::from_hours(24);
/// From which age a blob without a row is erased. The month gives the operator time to see in the
/// log that a restored database does not know the archives after the backup. It has one day more,
/// because a pass looks at no file of the last day.
const SWEEP_AGES: SweepAges = SweepAges {
    raw_archive: Duration::from_hours(31 * 24),
    other: Duration::from_hours(24),
};

/// The event bus of the service and the relay that publishes to it.
#[derive(Debug, Clone)]
pub struct EventBus {
    /// The endpoint, which can hold credentials.
    pub endpoint: SecretString,
    /// The nkey seed of the service identity.
    pub nkey_seed_path: PathBuf,
    /// The relay of the outbox.
    pub relay: OutboxPublisher,
    /// The owners of the archive accounts.
    pub users: PlatformUsers,
}

/// What the tasks work with.
#[derive(Debug)]
pub struct Workers {
    /// The database of the service.
    pub database: Database,
    /// The blob store of the service.
    pub blob_store: BlobStore,
    /// The import worker.
    pub importer: InitialImportWorker,
    /// The event bus, when one is configured.
    pub event_bus: Option<EventBus>,
    /// Where every task reports.
    pub readiness: Readiness,
    /// How long the tasks may take to finish after the shutdown.
    pub drain_limit: Duration,
}

impl Workers {
    /// Runs the tasks until `shutdown` is cancelled and each of them finished its unit of work.
    ///
    /// # Errors
    ///
    /// [`DrainError`] when a task did not finish within the limit and was aborted.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), DrainError> {
        let mut tasks = Supervisor::new(self.readiness.clone(), shutdown.clone());
        spawn_sweep(
            &mut tasks,
            BlobSweeper::new(self.database.pool().clone(), self.blob_store.clone()),
        );
        spawn_probes(&mut tasks, self.database.clone(), self.blob_store);
        spawn_importer(&mut tasks, self.importer);
        if let Some(bus) = self.event_bus {
            let connection = self.readiness.component("bus");
            spawn_relay(&mut tasks, bus.clone());
            let connect = || async {
                connect_event_bus(bus.endpoint.expose_secret(), &bus.nkey_seed_path)
                    .await
                    // The cause can name the endpoint, so only the class is logged.
                    .map_err(|error| error.to_string())
            };
            if let Some(client) = connect_when_up(&connection, &shutdown, connect).await {
                let pool = self.database.pool();
                match (
                    processor(pool, deletion_acks::DURABLE, AckHandler),
                    processor(
                        pool,
                        operation_cancels::DURABLE,
                        CancelHandler { users: bus.users },
                    ),
                ) {
                    (Ok(acks), Ok(cancels)) => {
                        tasks.spawn_consumer(client.clone(), deletion_acks::consumer(), acks);
                        tasks.spawn_consumer(client, operation_cancels::consumer(), cancels);
                    }
                    (Err(error), _) | (_, Err(error)) => {
                        connection.down("invalid_schema_name");
                        tracing::error!(%error, "the consumers cannot start");
                    }
                }
            }
        }
        shutdown.cancelled().await;
        tasks.drain(self.drain_limit).await
    }
}

/// Applies each message of `durable` once, through the inbox of the service.
///
/// # Errors
///
/// [`SchemaNameError`] when the name of the schema is refused, which a test rules out.
pub fn processor<H>(
    pool: &PgPool,
    durable: &str,
    handler: H,
) -> Result<InboxProcessor<H>, SchemaNameError>
where
    H: ratatoskr_service_runtime::Handler,
{
    let inbox = Inbox::new(SchemaName::parse("claude_archive")?);
    Ok(InboxProcessor::new(pool.clone(), inbox, durable, handler))
}

fn spawn_probes(tasks: &mut Supervisor, database: Database, blob_store: BlobStore) {
    tasks.spawn("database", move |attempt| {
        let database = database.clone();
        async move {
            let mut rounds = Rounds::new(PROBE_INTERVAL, &attempt);
            while rounds.next().await {
                if database.ping().await.is_ok() {
                    attempt.component.ready();
                } else {
                    attempt.component.down("unreachable");
                }
            }
            Ok(())
        }
    });
    tasks.spawn("blob_store", move |attempt| {
        let blob_store = blob_store.clone();
        async move {
            let mut rounds = Rounds::new(PROBE_INTERVAL, &attempt);
            while rounds.next().await {
                let blob_store = blob_store.clone();
                // The probe writes a file, so it runs beside the async workers.
                if tokio::task::spawn_blocking(move || blob_store.writable_probe()).await? {
                    attempt.component.ready();
                } else {
                    attempt.component.down("not_writable");
                }
            }
            Ok(())
        }
    });
}

/// Erases the blobs that no row names, at the start and then once a day.
///
/// A failed pass does not change readiness: the archive works, and the next pass looks again.
fn spawn_sweep(tasks: &mut Supervisor, sweeper: BlobSweeper) {
    tasks.spawn("blob_sweep", move |attempt| {
        let sweeper = sweeper.clone();
        async move {
            attempt.component.ready();
            let mut rounds = Rounds::new(SWEEP_INTERVAL, &attempt);
            while rounds.next().await {
                // A batch is one transaction, so a shutdown can drop the pass at any point.
                let pass = sweeper.sweep(SWEEP_AGES);
                if let Some(Err(error)) = attempt.shutdown.run_until_cancelled(pass).await {
                    tracing::warn!(%error, "blob sweep deferred");
                }
            }
            Ok(())
        }
    });
}

fn spawn_importer(tasks: &mut Supervisor, importer: InitialImportWorker) {
    let importer = Arc::new(importer);
    tasks.spawn("initial_import_worker", move |attempt| {
        let importer = Arc::clone(&importer);
        async move {
            let mut rounds = Rounds::new(IMPORT_INTERVAL, &attempt);
            while rounds.next().await {
                // An import can take many minutes. It is one transaction, so a shutdown drops it
                // and the next start runs it again.
                let pass = importer.process_pending_once();
                match attempt.shutdown.run_until_cancelled(pass).await {
                    Some(Ok(_)) => attempt.component.ready(),
                    Some(Err(_)) => {
                        attempt.component.down("import_failed");
                        tracing::warn!("initial archive import pass deferred");
                    }
                    None => {}
                }
            }
            Ok(())
        }
    });
}

/// Publishes a bounded batch of events on each interval.
///
/// A failed pass leaves the rows pending, and the next one offers them again with the same message
/// identity. A row that can never go out ends the attempt, so readiness stays withdrawn until
/// somebody repairs it.
fn spawn_relay(tasks: &mut Supervisor, bus: EventBus) {
    let bus = Arc::new(bus);
    tasks.spawn("outbox", move |attempt| {
        let bus = Arc::clone(&bus);
        async move {
            let mut rounds = Rounds::new(RELAY_INTERVAL, &attempt);
            while rounds.next().await {
                // The backlog gauges read the table and not the broker, so they move while
                // Knowledge or the broker is away. They never decide readiness.
                if bus.relay.record_backlog().await.is_err() {
                    tracing::warn!("the tombstone backlog could not be read");
                }
                let endpoint = bus.endpoint.expose_secret();
                let pass = bus
                    .relay
                    .publish_pending_once(endpoint, &bus.nkey_seed_path);
                match pass.await {
                    Ok(_) if bus.relay.is_healthy() => attempt.component.ready(),
                    Ok(_) => attempt.component.down("publish_failed"),
                    Err(error) if error.is_fatal() => {
                        return Err("the outbox holds an event that can never be published".into());
                    }
                    Err(_) => {
                        attempt.component.down("publish_failed");
                        tracing::warn!("archive event publication deferred");
                    }
                }
            }
            Ok(())
        }
    });
}

/// The passes of one task: the first at once, then one on each interval until the shutdown.
struct Rounds<'a> {
    ticker: tokio::time::Interval,
    shutdown: &'a CancellationToken,
}

impl<'a> Rounds<'a> {
    fn new(interval: Duration, attempt: &'a Attempt) -> Self {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        Self {
            ticker,
            shutdown: &attempt.shutdown,
        }
    }

    /// Waits for the next pass. Returns `false` at the shutdown.
    async fn next(&mut self) -> bool {
        let tick = self.ticker.tick();
        self.shutdown.run_until_cancelled(tick).await.is_some()
    }
}
