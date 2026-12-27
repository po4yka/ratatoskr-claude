#![forbid(unsafe_code)]
#![deny(missing_docs)]

//! Process boundary for the Ratatoskr Claude Archive service: the runtime
//! lifecycle facts readiness is computed from, the loopback operator router
//! serving liveness, readiness, metrics, and version, and the separate
//! loopback router serving the private Platform archive receipt.
//!
//! Every admin response carries `Cache-Control: no-store`: a cached "ready"
//! is a routing decision made from stale data.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::Json;
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use http_body_util::BodyExt as _;
use ratatoskr_ai_archive_contracts::platform_receipt::{
    ARCHIVE_MEDIA_TYPE, CAPABILITIES_PATH, HEADER_ARCHIVE_BYTE_SIZE, HEADER_ARCHIVE_SHA256,
    HEADER_CORRELATION_ID, HEADER_DEVICE_ID, HEADER_OPERATION_ID, HEADER_USER_ID, RECEIPT_PATH,
    receipt_capability_document,
};
use ratatoskr_claude_archive::{
    ArchiveIdentity, BlobStore, Database, MediaType, PlatformOperation, StoreError, TenantScope,
};

use crate::fault::{Kind, reject};
use ratatoskr_service_runtime::ComponentState;
use serde::Serialize;
use tokio::io::AsyncWriteExt as _;
use tokio_util::io::SyncIoBridge;
use uuid::Uuid;

pub mod deletion_acks;
mod fault;
pub mod lifecycle_commands;
pub mod operation_cancels;
pub mod operator_commands;
mod read_api;
mod restatements;
pub mod workers;

/// The deployable role this process serves, one of one.
pub const ROLE: &str = "archive";

/// The facts that readiness is computed from: the startup, the drain and every task of the process.
#[derive(Debug, Default)]
pub struct RuntimeState {
    startup_complete: AtomicBool,
    draining: AtomicBool,
    tasks: ratatoskr_service_runtime::Readiness,
}

impl RuntimeState {
    /// A process that has bound nothing yet: readiness fails, liveness does not.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Where the tasks of the process report. A probe of readiness only reads this: it must never
    /// open a connection, or a saturated pool would make the health check the thing that finishes
    /// it off.
    #[must_use]
    pub fn tasks(&self) -> ratatoskr_service_runtime::Readiness {
        self.tasks.clone()
    }

    /// Configuration validated, telemetry installed, every configured
    /// listener bound. Set exactly once.
    pub fn mark_startup_complete(&self) {
        self.startup_complete.store(true, Ordering::Release);
    }

    /// A shutdown signal arrived. Readiness fails immediately; the listener
    /// stays open through the drain window.
    pub fn begin_draining(&self) {
        self.draining.store(true, Ordering::Release);
    }

    /// Whether new work may be routed to this process.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.startup_complete.load(Ordering::Acquire)
            && !self.draining.load(Ordering::Acquire)
            && self.tasks.is_ready()
    }

    /// The readiness checks, sorted by name so two consecutive bodies are
    /// byte-identical and `diff` stays usable at 03:00.
    #[must_use]
    pub fn checks(&self) -> Vec<Check> {
        let draining = self.draining.load(Ordering::Acquire);
        let started = self.startup_complete.load(Ordering::Acquire);
        let mut checks = vec![
            check("drain", draining.then_some("shutdown_requested")),
            check("startup", (!started).then_some("startup_incomplete")),
        ];
        checks.extend(self.tasks.components().into_iter().map(|(name, state)| {
            check(
                name,
                match state {
                    ComponentState::Ready => None,
                    ComponentState::Down(reason) => Some(reason),
                    _ => Some("unknown"),
                },
            )
        }));
        checks.sort_unstable_by(|left, right| left.name.cmp(&right.name));
        checks
    }
}

/// A check that fails for `reason`, or passes without one.
fn check(name: impl Into<String>, reason: Option<&'static str>) -> Check {
    Check {
        name: name.into(),
        state: if reason.is_none() {
            CheckState::Pass
        } else {
            CheckState::Fail
        },
        reason,
    }
}

/// One readiness check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Check {
    /// `startup`, `drain` or the name of a task.
    pub name: String,
    /// Whether the subject passes.
    pub state: CheckState,
    /// Why it does not, when it does not: a fixed class, NEVER the text of an error. A driver
    /// message can carry a host, a port and sometimes a password.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<&'static str>,
}

/// Whether one check passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckState {
    /// The subject is healthy.
    Pass,
    /// The subject is not healthy.
    Fail,
}

/// The Prometheus text exposition format the `metrics` crate renders.
const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4";
/// The HTTP stream cannot outrun the archive reader by more than this bound.
const RECEIPT_PIPE_BYTES: usize = 64 * 1024;

/// Verified local dependencies of the routes on the receipt listener.
#[derive(Debug, Clone)]
pub struct PlatformReceiptState {
    database: Database,
    blob_store: BlobStore,
    platform_accounts: HashMap<Uuid, Uuid>,
    max_archive_bytes: u64,
    max_event_bytes: usize,
}

impl PlatformReceiptState {
    /// Creates the state used by a loopback Platform receipt listener. `max_event_bytes` is the
    /// limit of the importer, so a source goes out again only where an import would announce it.
    #[must_use]
    pub fn new(
        database: Database,
        blob_store: BlobStore,
        platform_accounts: &[(Uuid, Uuid)],
        max_archive_bytes: u64,
        max_event_bytes: usize,
    ) -> Self {
        Self {
            database,
            blob_store,
            platform_accounts: platform_accounts.iter().copied().collect(),
            max_archive_bytes,
            max_event_bytes,
        }
    }
}

struct AdminState {
    runtime: Arc<RuntimeState>,
    render_metrics: Box<dyn Fn() -> String + Send + Sync>,
}

/// Builds the loopback operator router.
pub fn admin_router(
    state: Arc<RuntimeState>,
    render_metrics: impl Fn() -> String + Send + Sync + 'static,
) -> Router {
    let state = Arc::new(AdminState {
        runtime: state,
        render_metrics: Box::new(render_metrics),
    });
    Router::new()
        .route("/health/live", get(live))
        .route("/health/ready", get(ready))
        .route("/metrics", get(metrics))
        .route("/version", get(version))
        .with_state(state)
        .layer(middleware::from_fn(no_store))
}

/// Builds the private Platform receipt router, served on the receipt listener only, with the read
/// routes that Edge calls for a user and the internal route that Knowledge calls.
///
/// The receipt route and the capability probe share one sub-router, so the capability is
/// advertised exactly while the receipt works, and the operator plane is never reachable on this
/// port (XR-021 CONTRACTS.md S05). Both routes answer every refusal, including a wrong method, as
/// a JSON `ErrorEnvelope` through their own method fallbacks.
pub fn receipt_router(receipt: PlatformReceiptState) -> Router {
    Router::new()
        .route(
            RECEIPT_PATH,
            post(platform_receipt).fallback(method_not_allowed),
        )
        .route(
            CAPABILITIES_PATH,
            get(receipt_capabilities).fallback(method_not_allowed),
        )
        .merge(read_api::router())
        .merge(restatements::router())
        .with_state(Arc::new(receipt))
        .layer(middleware::from_fn(no_store))
}

/// The unauthenticated capability document of the receipt listener.
async fn receipt_capabilities() -> Json<serde_json::Value> {
    Json(receipt_capability_document("claude"))
}

async fn method_not_allowed() -> Response {
    reject(Kind::MethodNotAllowed, None)
}

/// *This process's async runtime is scheduling tasks and the server answers.*
///
/// It consults nothing external, ever, and it answers 200 from bind until
/// exit INCLUDING throughout drain. Wiring liveness to a dependency converts
/// one database blip into a restart loop.
async fn live() -> Json<Liveness> {
    Json(Liveness {
        state: "live",
        role: ROLE,
    })
}

/// *Route new work to me.*
async fn ready(State(state): State<Arc<AdminState>>) -> Response {
    let ready = state.runtime.is_ready();
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(Readiness {
            state: if ready { "ready" } else { "not_ready" },
            role: ROLE,
            checks: state.runtime.checks(),
        }),
    )
        .into_response()
}

/// Prometheus pull. One route calling the renderer closure: no second HTTP
/// server and no push gateway.
async fn metrics(State(state): State<Arc<AdminState>>) -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)],
        (state.render_metrics)(),
    )
}

/// The build identity, kept on the operator plane so a build fingerprint is
/// never public.
async fn version() -> Json<Version> {
    Json(Version {
        service: ratatoskr_claude_archive::telemetry::SERVICE_NAME,
        role: ROLE,
        version: ratatoskr_claude_archive::telemetry::VERSION,
        git_sha: ratatoskr_claude_archive::telemetry::GIT_SHA,
        rust_version: ratatoskr_claude_archive::telemetry::RUST_VERSION,
    })
}

/// Receives a Platform-forwarded archive through the bounded streaming bridge.
async fn platform_receipt(
    State(state): State<Arc<PlatformReceiptState>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    match receive(&state, &headers, body).await {
        Ok(()) => StatusCode::ACCEPTED.into_response(),
        Err(kind) => reject(
            kind,
            headers
                .get(HEADER_OPERATION_ID)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<Uuid>().ok()),
        ),
    }
}

async fn receive(
    state: &PlatformReceiptState,
    headers: &HeaderMap,
    mut body: Body,
) -> Result<(), Kind> {
    if headers.contains_key(header::AUTHORIZATION) {
        return Err(Kind::Unauthenticated);
    }
    let (account, identity, operation) = platform_claims(state, headers)?;
    if headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        != Some(ARCHIVE_MEDIA_TYPE)
    {
        return Err(Kind::Invalid);
    }

    // The configured mapping is this path's authentication: the archive account row is created
    // by the receipt transaction on first use (XR-021 CONTRACTS.md R3-04 rule 1), so no row has to
    // exist before the stream is read.
    let scope = TenantScope::Account(account);
    let media_type = MediaType::parse(ARCHIVE_MEDIA_TYPE).map_err(|_| Kind::Internal)?;
    let (reader, mut writer) = tokio::io::duplex(RECEIPT_PIPE_BYTES);
    let blob_store = state.blob_store.clone();
    let maximum = state.max_archive_bytes;
    let receiver = tokio::task::spawn_blocking(move || {
        blob_store.store_stream_with_identity(
            media_type,
            SyncIoBridge::new(reader),
            maximum,
            &identity.sha256,
            identity.byte_size,
        )
    });

    while let Some(frame) = body.frame().await {
        let Ok(frame) = frame else {
            receiver.abort();
            return Err(Kind::Invalid);
        };
        if let Ok(bytes) = frame.into_data()
            && writer.write_all(&bytes).await.is_err()
        {
            // The receiver stopped reading because it refused the stream; its result says why.
            break;
        }
    }
    // A failed shutdown means the same thing: the receiver's own result is the truth.
    let _ignored = writer.shutdown().await;
    drop(writer);
    match receiver.await {
        Ok(Ok(blob_ref)) => ratatoskr_claude_archive::receipt::record_verified_platform_archive(
            &state.database,
            &state.blob_store,
            scope,
            blob_ref,
            operation,
        )
        .await
        .map(|_| ())
        .map_err(|_| Kind::Internal),
        Ok(Err(StoreError::LimitExceeded { .. })) => Err(Kind::TooLarge),
        Ok(Err(StoreError::DeclaredIdentityMismatch)) => Err(Kind::Invalid),
        Ok(Err(_)) | Err(_) => Err(Kind::Internal),
    }
}

/// The mapped archive account, the declared archive identity and the operation of one receipt.
///
/// The user can send the archive through an export agent or in a browser session of the web client.
/// Only the agent has a device, so that claim can be absent. It never decides who owns the archive.
///
/// A malformed claim, or another one that is missing, is `Unauthenticated`; a well-formed claim set for a Platform user
/// that is not in the configured mapping is `AccountUnmapped`, which is the user's to fix and never
/// a failure of the session or device.
fn platform_claims(
    state: &PlatformReceiptState,
    headers: &HeaderMap,
) -> Result<(Uuid, ArchiveIdentity, PlatformOperation), Kind> {
    let header = |name: &'static str| headers.get(name)?.to_str().ok();
    let well_formed = || {
        let user_id = header(HEADER_USER_ID)?.parse::<Uuid>().ok()?;
        let device_is_valid = headers.get_all(HEADER_DEVICE_ID).iter().all(|value| {
            value
                .to_str()
                .is_ok_and(|device| device.parse::<Uuid>().is_ok())
        });
        let correlation = header(HEADER_CORRELATION_ID)?;
        let operation_id = header(HEADER_OPERATION_ID)?.parse::<Uuid>().ok()?;
        let sha256 = header(HEADER_ARCHIVE_SHA256)?;
        let byte_size = header(HEADER_ARCHIVE_BYTE_SIZE)?.parse::<u64>().ok()?;
        let valid = device_is_valid
            && !correlation.is_empty()
            && correlation.len() <= 200
            && byte_size != 0
            && sha256.len() == 64
            && sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
        valid.then(|| {
            (
                user_id,
                ArchiveIdentity {
                    sha256: sha256.to_owned(),
                    byte_size,
                },
                PlatformOperation { operation_id },
            )
        })
    };
    let (user_id, identity, operation) = well_formed().ok_or(Kind::Unauthenticated)?;
    let account = *state
        .platform_accounts
        .get(&user_id)
        .ok_or(Kind::AccountUnmapped)?;
    Ok((account, identity, operation))
}

/// `Cache-Control: no-store` on every admin response, including bare 404s.
async fn no_store(request: axum::extract::Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// `GET /health/live`.
#[derive(Serialize)]
struct Liveness {
    /// Always `live`. The property is `state`, not `status`.
    state: &'static str,
    /// The deployable role.
    role: &'static str,
}

/// `GET /health/ready`.
#[derive(Serialize)]
struct Readiness {
    /// `ready` | `not_ready`.
    state: &'static str,
    /// The deployable role.
    role: &'static str,
    /// Name-sorted, never a map, so two consecutive bodies are identical.
    checks: Vec<Check>,
}

/// `GET /version`.
#[allow(
    clippy::struct_field_names,
    reason = "the member names are the operator-facing JSON shape, not a naming choice"
)]
#[derive(Serialize)]
struct Version {
    /// The one wire identity of this bounded context.
    service: &'static str,
    /// The deployable role.
    role: &'static str,
    /// The crate version.
    version: &'static str,
    /// The build's git commit, or `unknown` outside a container build.
    git_sha: &'static str,
    /// The declared toolchain.
    rust_version: &'static str,
}
