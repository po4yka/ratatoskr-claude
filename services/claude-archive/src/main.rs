#![forbid(unsafe_code)]
#![deny(missing_docs)]

//! Ratatoskr Claude Archive service process.
//!
//! Sequence, in this order and no other: load configuration, install
//! telemetry, refuse to start without a database, connect, apply the schema,
//! prepare the blob store, bind the operator and receipt listeners, mark readiness — then
//! serve until SIGTERM or SIGINT and drain within the configured bound.
//!
//! Exit codes: `0` clean run; `1` runtime startup failure; `78`
//! (`EX_CONFIG`) configuration unreadable or invalid.

use std::future::IntoFuture as _;
use std::io::Write as _;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use ratatoskr_claude_archive::OutboxPublisher;
use ratatoskr_claude_archive::blob_store::BlobStore;
use ratatoskr_claude_archive::telemetry::SERVICE_NAME;
use ratatoskr_claude_archive::{
    Config, Database, InitialImportWorker, ParserRegistry, PlatformUsers,
};
use ratatoskr_claude_archive_service::lifecycle_commands::{
    LifecycleCommandResult, ParserMigrateExecution, PortableExportExecution,
    PrivacyDeleteExecuteExecution, PrivacyDeletePlanExecution, ReparseExecution,
    run_parser_migrate_command, run_portable_export_command, run_privacy_delete_execute_command,
    run_privacy_delete_plan_command, run_reparse_command,
};
use ratatoskr_claude_archive_service::operator_commands::OperatorContext;
use ratatoskr_claude_archive_service::workers::{EventBus, Workers};
use ratatoskr_claude_archive_service::{PlatformReceiptState, RuntimeState};
use secrecy::ExposeSecret as _;
use tokio_util::sync::CancellationToken;

fn main() -> ExitCode {
    if std::env::args().nth(1).as_deref() == Some("check-config") {
        return check_config();
    }
    let arguments = std::env::args_os().skip(1).collect::<Vec<_>>();
    if arguments
        .first()
        .and_then(|value| value.to_str())
        .is_some_and(|command| {
            matches!(
                command,
                "portable-export"
                    | "privacy-delete"
                    | "reparse"
                    | "parser-migrate"
                    | "fixture-admit"
            )
        })
    {
        return operator_command(arguments);
    }
    match tokio_main() {
        Ok(()) => ExitCode::SUCCESS,
        Err(exit) => exit,
    }
}

fn operator_command(arguments: Vec<std::ffi::OsString>) -> ExitCode {
    if arguments.first().and_then(|value| value.to_str()) == Some("fixture-admit") {
        return fixture_admit(&arguments);
    }
    let Ok(runtime) = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    else {
        return ExitCode::FAILURE;
    };
    let first = arguments.first().and_then(|value| value.to_str());
    let second = arguments.get(1).and_then(|value| value.to_str());
    let result =
        match (first, second) {
            (Some("portable-export"), _) => run_portable_export_command(arguments, |command| {
                match runtime.block_on(OperatorContext::open()) {
                    Ok(context) => runtime.block_on(context.portable_export(command)),
                    Err(error_code) => PortableExportExecution::Failed { error_code },
                }
            }),
            (Some("privacy-delete"), Some("plan")) => {
                run_privacy_delete_plan_command(arguments, |command| {
                    match runtime.block_on(OperatorContext::open()) {
                        Ok(context) => runtime.block_on(context.privacy_plan(command)),
                        Err(error_code) => PrivacyDeletePlanExecution::Failed { error_code },
                    }
                })
            }
            (Some("privacy-delete"), Some("execute")) => {
                run_privacy_delete_execute_command(arguments, |command| {
                    match runtime.block_on(OperatorContext::open()) {
                        Ok(context) => runtime.block_on(context.privacy_execute(command)),
                        Err(error_code) => PrivacyDeleteExecuteExecution::Failed { error_code },
                    }
                })
            }
            (Some("reparse"), _) => run_reparse_command(arguments, |command| {
                match runtime.block_on(OperatorContext::open()) {
                    Ok(context) => runtime.block_on(context.reparse(command)),
                    Err(error_code) => ReparseExecution::Failed { error_code },
                }
            }),
            (Some("parser-migrate"), _) => run_parser_migrate_command(arguments, |command| {
                match runtime.block_on(OperatorContext::open()) {
                    Ok(context) => runtime.block_on(context.parser_migrate(command)),
                    Err(error_code) => ParserMigrateExecution::Failed { error_code },
                }
            }),
            _ => LifecycleCommandResult {
                exit_code: 2,
                stdout: Vec::new(),
                stderr: b"invalid lifecycle command\n".to_vec(),
            },
        };
    runtime.shutdown_timeout(Duration::from_secs(1));
    emit_command_result(&result)
}

fn fixture_admit(arguments: &[std::ffi::OsString]) -> ExitCode {
    let candidate = match arguments {
        [command, flag, path]
            if command.to_str() == Some("fixture-admit")
                && flag.to_str() == Some("--candidate") =>
        {
            std::path::Path::new(path)
        }
        _ => {
            eprintln!("usage: fixture-admit --candidate PATH");
            return ExitCode::from(2);
        }
    };
    let Ok(report) =
        ratatoskr_claude_archive::fixture_admission::FixtureAdmission::inspect(candidate)
    else {
        let _ = std::io::stdout().write_all(
            b"{\"case_id\":null,\"findings\":[\"candidate_unreadable\"],\"status\":\"rejected\"}\n",
        );
        return ExitCode::FAILURE;
    };
    let admitted = report.status
        == ratatoskr_claude_archive::fixture_admission::FixtureAdmissionStatus::Admitted;
    match serde_json::to_string(&report) {
        Ok(json) => {
            let _ = std::io::stdout().write_all(json.as_bytes());
            let _ = std::io::stdout().write_all(b"\n");
        }
        Err(_) => return ExitCode::FAILURE,
    }
    if admitted {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn emit_command_result(result: &LifecycleCommandResult) -> ExitCode {
    let _ = std::io::stdout().write_all(&result.stdout);
    let _ = std::io::stderr().write_all(&result.stderr);
    ExitCode::from(result.exit_code)
}

/// `<binary> check-config`: load and validate without binding anything.
///
/// Both outputs go to stderr: no subscriber exists yet, and a stray line on
/// stdout could be mistaken for a log record. The effective configuration is
/// safe to render because every secret member is redacted by type.
fn check_config() -> ExitCode {
    match Config::load() {
        Ok(config) => {
            eprintln!("{SERVICE_NAME}: configuration is valid.\n{config:#?}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{SERVICE_NAME}: {error}");
            ExitCode::from(78)
        }
    }
}

#[tokio::main]
async fn tokio_main() -> Result<(), ExitCode> {
    let config = match Config::load() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("{SERVICE_NAME}: {error}");
            return Err(ExitCode::from(78));
        }
    };

    let guard = match ratatoskr_claude_archive::init_telemetry(&config.telemetry) {
        Ok(guard) => guard,
        Err(error) => {
            eprintln!("{SERVICE_NAME}: refusing to start; telemetry failed: {error}");
            return Err(ExitCode::FAILURE);
        }
    };
    tracing::info!(
        service_name = SERVICE_NAME,
        version = ratatoskr_claude_archive::telemetry::VERSION,
        git_sha = ratatoskr_claude_archive::telemetry::GIT_SHA,
        config = ?config,
        "startup"
    );

    // Refusing to start without a database is deliberate: every capability
    // this binary will ever offer reads the archive database, and a process
    // that started anyway would report itself ready and fail everything. The
    // same holds for the blob root: raw-first archiving has nowhere to land
    // without it.
    let Some(database_url) = config.storage.database_url.as_ref() else {
        eprintln!("{SERVICE_NAME}: refusing to start without RATATOSKR__STORAGE__DATABASE_URL");
        return Err(ExitCode::FAILURE);
    };
    let Some(blob_root) = config.storage.blob_root.as_ref() else {
        eprintln!("{SERVICE_NAME}: refusing to start without RATATOSKR__STORAGE__BLOB_ROOT");
        return Err(ExitCode::FAILURE);
    };

    let database = Database::connect(
        database_url.expose_secret(),
        config.limits.database_connections,
        Duration::from_millis(config.limits.database_acquire_timeout_ms),
    )
    .await
    .map_err(|error| {
        tracing::error!(%error, "the database could not be reached");
        ExitCode::FAILURE
    })?;
    database.apply_schema().await.map_err(|error| {
        tracing::error!(%error, "the schema could not be applied");
        ExitCode::FAILURE
    })?;

    let blob_store = BlobStore::open(blob_root).map_err(|error| {
        tracing::error!(
            %error,
            root = %blob_root.display(),
            "the blob store root could not be prepared"
        );
        ExitCode::FAILURE
    })?;

    let runtime = Arc::new(RuntimeState::new());
    let listeners = Listeners::bind(&config).await?;

    let drain_limit = Duration::from_millis(config.limits.shutdown_timeout_ms);
    let shutdown = CancellationToken::new();
    let workers = workers(&config, &database, &blob_store, &runtime, drain_limit)?;
    let tasks = tokio::spawn(workers.run(shutdown.clone()));
    runtime.mark_startup_complete();
    tracing::info!("startup complete");

    let metrics_handle = guard.metrics_handle();
    let served = serve_listeners(
        listeners,
        runtime,
        PlatformReceiptState::new(
            database.clone(),
            blob_store,
            &config.receipt.platform_accounts,
            config.limits.max_archive_bytes,
            config.receipt.max_event_bytes,
        ),
        move || metrics_handle.render(),
        drain_limit,
    )
    .await;
    // The listeners stopped first, so no request waits for a task that ends here.
    shutdown.cancel();
    let drained = match tasks.await {
        Ok(drained) => drained.map_err(|error| error.to_string()),
        Err(_) => Err("the supervisor of the tasks stopped".to_owned()),
    };
    database.close().await;

    match served.and(drained) {
        Ok(()) => {
            guard.shutdown();
            Ok(())
        }
        Err(error) => {
            tracing::error!(%error, "the process did not stop cleanly");
            Err(ExitCode::FAILURE)
        }
    }
}

/// The tasks that run beside the listeners.
fn workers(
    config: &Config,
    database: &Database,
    blob_store: &BlobStore,
    runtime: &RuntimeState,
    drain_limit: Duration,
) -> Result<Workers, ExitCode> {
    let registry = ParserRegistry::runtime().map_err(|error| {
        tracing::error!(%error, "the runtime parser registry was invalid");
        ExitCode::FAILURE
    })?;
    let users = PlatformUsers::new(&config.receipt.platform_accounts);
    let importer = InitialImportWorker::new(
        database.pool().clone(),
        blob_store.clone(),
        Arc::new(registry),
        config.limits.clone(),
        users.clone(),
    )
    .with_max_event_bytes(config.receipt.max_event_bytes);
    let event_bus = config
        .receipt
        .event_bus_url
        .clone()
        .zip(config.receipt.event_bus_nkey_seed_path.clone())
        .map(|(endpoint, nkey_seed_path)| EventBus {
            endpoint,
            nkey_seed_path,
            relay: OutboxPublisher::new(database.pool().clone()).with_tombstone_resend(
                Duration::from_secs(config.tombstone.resend_after_seconds),
                Duration::from_secs(config.tombstone.resend_cap_seconds),
            ),
            users,
        });
    Ok(Workers {
        database: database.clone(),
        blob_store: blob_store.clone(),
        importer,
        event_bus,
        readiness: runtime.tasks(),
        drain_limit,
    })
}

/// The two loopback sockets of the process: the operator plane and the Platform receipt, which
/// are distinct allocations (XR-021 CONTRACTS.md S05) and never serve each other's routes.
struct Listeners {
    operator: tokio::net::TcpListener,
    receipt: tokio::net::TcpListener,
}

impl Listeners {
    /// Binds both sockets before readiness can flip, so a taken port fails startup.
    async fn bind(config: &Config) -> Result<Self, ExitCode> {
        let operator = bind_listener("operator", config.admin.listen_address).await?;
        let receipt = bind_listener("receipt", config.receipt.listen_address).await?;
        tracing::info!(
            admin = %config.admin.listen_address,
            receipt = %config.receipt.listen_address,
            "listeners bound"
        );
        Ok(Self { operator, receipt })
    }
}

async fn bind_listener(
    role: &'static str,
    address: std::net::SocketAddr,
) -> Result<tokio::net::TcpListener, ExitCode> {
    tokio::net::TcpListener::bind(address)
        .await
        .map_err(|error| {
            tracing::error!(bind = %address, role, %error, "a listener could not bind");
            ExitCode::FAILURE
        })
}

/// Serves both listeners until a stop signal, and then until the requests in flight ended.
async fn serve_listeners(
    listeners: Listeners,
    runtime: Arc<RuntimeState>,
    receipt: PlatformReceiptState,
    render_metrics: impl Fn() -> String + Send + Sync + 'static,
    shutdown_timeout: Duration,
) -> Result<(), String> {
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let drained = |mut signal: tokio::sync::watch::Receiver<bool>| async move {
        let _ignored = signal.wait_for(|stop| *stop).await;
    };
    let operator = axum::serve(
        listeners.operator,
        ratatoskr_claude_archive_service::admin_router(runtime.clone(), render_metrics),
    )
    .with_graceful_shutdown(drained(shutdown_rx.clone()))
    .into_future();
    let receipt = axum::serve(
        listeners.receipt,
        // A route of this listener answers only callers on this host, so it needs the peer.
        ratatoskr_claude_archive_service::receipt_router(receipt)
            .into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(drained(shutdown_rx))
    .into_future();
    let server = async { tokio::try_join!(operator, receipt).map(|((), ())| ()) };
    tokio::pin!(server);
    tokio::select! {
        result = &mut server => result.map_err(|error| error.to_string()),
        result = shutdown_signal() => {
            result.map_err(|error| error.to_string())?;
            // Readiness fails immediately; both listeners stay open through the drain window so
            // in-flight requests finish.
            runtime.begin_draining();
            let _ignored = shutdown_tx.send(true);
            if tokio::time::timeout(shutdown_timeout, &mut server).await.is_err() {
                return Err("the listeners did not stop within the shutdown bound".to_owned());
            }
            Ok(())
        }
    }
}

#[cfg(unix)]
async fn shutdown_signal() -> std::io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = terminate.recv() => Ok(()),
        result = tokio::signal::ctrl_c() => result,
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() -> std::io::Result<()> {
    tokio::signal::ctrl_c().await
}
