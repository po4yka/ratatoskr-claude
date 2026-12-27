//! `POST /internal/library/restatements`: states one conversation or project to Knowledge again,
//! after its user brought the deleted item back to the library.
//!
//! The caller is Edge, on the same host, after it told Knowledge that the item returns. Knowledge
//! only consumes the fact. Edge proxies only the `/v1/` prefixes, so no user
//! reaches the route, and the body names the user. A peer that is not loopback, and a request whose
//! peer is not known, get the answer of an unknown route, so a listener that is bound wider by
//! mistake does not disclose it.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::rejection::JsonRejection;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse as _, Response};
use axum::routing::post;
use axum::{Json, Router};
use ratatoskr_claude_archive::{Restatement, SourceFamily};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::PlatformReceiptState;
use crate::read_api::Refusal;

const ROUTE: &str = "/internal/library/restatements";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RestatementRequest {
    owner: Uuid,
    family: SourceFamily,
    source_id: Uuid,
}

#[derive(Serialize)]
struct RestatementAnswer {
    state: &'static str,
}

/// Builds the route for callers on this host.
pub(crate) fn router() -> Router<Arc<PlatformReceiptState>> {
    Router::new().route(
        ROUTE,
        post(restate)
            .fallback(method_not_allowed)
            .layer(middleware::from_fn(loopback_only)),
    )
}

/// Answers any peer but a loopback one as an unknown route does: `404` with an empty body.
async fn loopback_only(request: Request, next: Next) -> Response {
    let loopback = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .is_some_and(|ConnectInfo(peer)| peer.ip().to_canonical().is_loopback());
    if loopback {
        next.run(request).await
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

async fn method_not_allowed() -> Response {
    let mut response = Refusal::MethodNotAllowed.into_response();
    response
        .headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static("POST"));
    response
}

async fn restate(
    State(state): State<Arc<PlatformReceiptState>>,
    payload: Result<Json<RestatementRequest>, JsonRejection>,
) -> Result<Json<RestatementAnswer>, Refusal> {
    let Json(request) = payload.map_err(|_| Refusal::InvalidRestatement)?;
    // A user without a mapping owns nothing here, as in the read routes.
    let account = state
        .platform_accounts
        .get(&request.owner)
        .copied()
        .ok_or(Refusal::NoSource)?;
    let restatement = state
        .database
        .restate_source(
            (request.owner, account),
            (request.family, request.source_id),
            state.max_event_bytes,
        )
        .await
        .map_err(|error| {
            // The display text of this error is a fixed sentence without content.
            tracing::error!(class = "restatement", %error, "a source could not be stated again");
            Refusal::Unavailable
        })?;
    let state = match restatement {
        Restatement::Stated => "stated",
        Restatement::Unavailable => "unavailable",
        Restatement::NotFound => return Err(Refusal::NoSource),
    };
    Ok(Json(RestatementAnswer { state }))
}
