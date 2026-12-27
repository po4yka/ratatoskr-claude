//! The read routes below `/v1/claude`, which Edge proxies unchanged.
//!
//! Edge authenticates the user and names them in `x-ratatoskr-user-id`. The listener is loopback
//! only, so the header is trusted. Every answer is `no-store`, and every refusal is a contract
//! error envelope, because Edge replaces any other error with its own.

use std::sync::Arc;

use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::{Json, Router};
use ratatoskr_ai_archive_contracts::platform_receipt::HEADER_USER_ID;
use ratatoskr_claude_archive::library::{
    Artifact, ArtifactVersion, Conversation, ConversationDetail, Import, Key, Library,
    LibraryError, Message, Page, Part, Project, TextFormat, TextPage,
};
use ratatoskr_error_contracts::{ErrorCode, ErrorEnvelope};
use ratatoskr_identifiers::SafeMessage;
use serde::Serialize;
use uuid::Uuid;

use crate::PlatformReceiptState;

/// The prefix that Edge routes to this listener.
const PREFIX: &str = "/v1/claude";
const DEFAULT_LIMIT: u8 = 25;
const MAX_LIMIT: u8 = 100;

type Shared = State<Arc<PlatformReceiptState>>;
type Parameters = Result<Query<Vec<(String, String)>>, QueryRejection>;
type Ids<T> = Result<Path<T>, PathRejection>;
type Answer<T> = Result<Json<T>, Refusal>;

/// What a cursor belongs to, so that one listing or text refuses the cursor of another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cursor {
    Conversations = 1,
    Messages,
    PartText,
    Projects,
    Instructions,
    Artifacts,
    Versions,
    VersionText,
    Imports,
}

/// Builds the read routes with their own fallbacks, so nothing else answers below the prefix.
pub(crate) fn router() -> Router<Arc<PlatformReceiptState>> {
    let routes = Router::new()
        .route("/conversations", get(conversations))
        .route("/conversations/{source_id}", get(conversation))
        .route("/conversations/{source_id}/messages", get(messages))
        .route(
            "/conversations/{source_id}/messages/{message_id}/parts/{index}",
            get(part),
        )
        .route("/projects", get(projects))
        .route("/projects/{source_id}", get(project))
        .route("/artifacts", get(artifacts))
        .route("/artifacts/{artifact_id}", get(artifact))
        .route("/artifacts/{artifact_id}/versions", get(versions))
        .route(
            "/artifacts/{artifact_id}/versions/{version_id}",
            get(version),
        )
        .route("/imports", get(imports))
        .route("/imports/{import_id}", get(import))
        .fallback(async || Refusal::NoRoute)
        .method_not_allowed_fallback(async || Refusal::MethodNotAllowed);
    // A nested router does not match its own prefix with a trailing slash.
    Router::new()
        .nest(PREFIX, routes)
        .route(&format!("{PREFIX}/"), any(async || Refusal::NoRoute))
}

#[derive(Serialize)]
struct List<T> {
    items: Vec<T>,
    next_cursor: Option<String>,
}

fn list<T>(page: Page<T>, kind: Cursor) -> Json<List<T>> {
    Json(List {
        next_cursor: page.next.map(|key| encode(kind, key)),
        items: page.items,
    })
}

/// A document that holds a long text or a page of it.
#[derive(Serialize)]
struct WithText<T> {
    #[serde(flatten)]
    document: T,
    text: Option<String>,
    next_cursor: Option<String>,
}

fn with_text<T>(document: T, page: Option<TextPage>, kind: Cursor) -> WithText<T> {
    let (text, next) = page.map_or((None, None), |page| (Some(page.text), page.next));
    WithText {
        document,
        text,
        next_cursor: next.map(|key| encode(kind, key)),
    }
}

#[derive(Serialize)]
struct PartHead {
    index: i32,
    kind: String,
    name: Option<String>,
    format: TextFormat,
}

#[derive(Serialize)]
struct MessageBody {
    #[serde(flatten)]
    message: Message,
    parts: Vec<WithText<PartHead>>,
}

#[derive(Serialize)]
struct ProjectBody {
    #[serde(flatten)]
    project: Project,
    conversation_count: i64,
    document_count: i64,
    instructions: Option<String>,
    next_cursor: Option<String>,
}

fn part_body(part: Part) -> WithText<PartHead> {
    let head = PartHead {
        index: part.index,
        kind: part.kind,
        name: part.name,
        format: part.format,
    };
    with_text(head, Some(part.content), Cursor::PartText)
}

/// The archive of the caller. A user without an account has an empty one.
fn library(state: &PlatformReceiptState, caller: Uuid) -> Library<'_> {
    let account = state
        .platform_accounts
        .get(&caller)
        .copied()
        .unwrap_or_default();
    Library::new(state.database.pool(), &state.blob_store, account)
}

async fn conversations(
    State(state): Shared,
    headers: HeaderMap,
    parameters: Parameters,
) -> Answer<List<Conversation>> {
    let caller = caller(&headers)?;
    let request = page_request(parameters, Cursor::Conversations, Some("project_id"))?;
    let library = library(&state, caller);
    if let Some(project) = request.filter
        && library.project(project, None).await?.is_none()
    {
        return Err(Refusal::NoProject);
    }
    let page = library
        .conversations(request.filter, request.after, request.limit)
        .await?;
    Ok(list(page, Cursor::Conversations))
}

async fn conversation(
    State(state): Shared,
    headers: HeaderMap,
    id: Ids<Uuid>,
    parameters: Parameters,
) -> Answer<ConversationDetail> {
    let caller = caller(&headers)?;
    let source_id = path(id)?;
    no_parameters(parameters)?;
    let found = library(&state, caller).conversation(source_id).await?;
    found.map(Json).ok_or(Refusal::NoConversation)
}

async fn messages(
    State(state): Shared,
    headers: HeaderMap,
    id: Ids<Uuid>,
    parameters: Parameters,
) -> Answer<List<MessageBody>> {
    let caller = caller(&headers)?;
    let source_id = path(id)?;
    let request = page_request(parameters, Cursor::Messages, None)?;
    let page = library(&state, caller)
        .messages(source_id, request.after, request.limit)
        .await?
        .ok_or(Refusal::NoConversation)?;
    let items = page
        .items
        .into_iter()
        .map(|mut message| MessageBody {
            parts: std::mem::take(&mut message.parts)
                .into_iter()
                .map(part_body)
                .collect(),
            message,
        })
        .collect();
    let page = Page {
        items,
        next: page.next,
    };
    Ok(list(page, Cursor::Messages))
}

async fn part(
    State(state): Shared,
    headers: HeaderMap,
    ids: Ids<(Uuid, Uuid, i32)>,
    parameters: Parameters,
) -> Answer<WithText<PartHead>> {
    let caller = caller(&headers)?;
    let (source_id, message_id, index) = path(ids)?;
    let after = text_request(parameters, Cursor::PartText)?;
    let found = library(&state, caller)
        .part(source_id, message_id, index, after)
        .await?;
    found.map(part_body).map(Json).ok_or(Refusal::NoPart)
}

async fn projects(
    State(state): Shared,
    headers: HeaderMap,
    parameters: Parameters,
) -> Answer<List<Project>> {
    let caller = caller(&headers)?;
    let request = page_request(parameters, Cursor::Projects, None)?;
    let page = library(&state, caller)
        .projects(request.after, request.limit)
        .await?;
    Ok(list(page, Cursor::Projects))
}

async fn project(
    State(state): Shared,
    headers: HeaderMap,
    id: Ids<Uuid>,
    parameters: Parameters,
) -> Answer<ProjectBody> {
    let caller = caller(&headers)?;
    let source_id = path(id)?;
    let after = text_request(parameters, Cursor::Instructions)?;
    let found = library(&state, caller)
        .project(source_id, after)
        .await?
        .ok_or(Refusal::NoProject)?;
    let (instructions, next) = found
        .instructions
        .map_or((None, None), |page| (Some(page.text), page.next));
    Ok(Json(ProjectBody {
        project: found.project,
        conversation_count: found.conversation_count,
        document_count: found.document_count,
        instructions,
        next_cursor: next.map(|key| encode(Cursor::Instructions, key)),
    }))
}

async fn artifacts(
    State(state): Shared,
    headers: HeaderMap,
    parameters: Parameters,
) -> Answer<List<Artifact>> {
    let caller = caller(&headers)?;
    let request = page_request(parameters, Cursor::Artifacts, Some("conversation_id"))?;
    let library = library(&state, caller);
    if let Some(conversation) = request.filter
        && library.conversation(conversation).await?.is_none()
    {
        return Err(Refusal::NoConversation);
    }
    let page = library
        .artifacts(request.filter, request.after, request.limit)
        .await?;
    Ok(list(page, Cursor::Artifacts))
}

async fn artifact(
    State(state): Shared,
    headers: HeaderMap,
    id: Ids<Uuid>,
    parameters: Parameters,
) -> Answer<Artifact> {
    let caller = caller(&headers)?;
    let artifact_id = path(id)?;
    no_parameters(parameters)?;
    let found = library(&state, caller).artifact(artifact_id).await?;
    found.map(Json).ok_or(Refusal::NoArtifact)
}

async fn versions(
    State(state): Shared,
    headers: HeaderMap,
    id: Ids<Uuid>,
    parameters: Parameters,
) -> Answer<List<ArtifactVersion>> {
    let caller = caller(&headers)?;
    let artifact_id = path(id)?;
    let request = page_request(parameters, Cursor::Versions, None)?;
    let page = library(&state, caller)
        .artifact_versions(artifact_id, request.after, request.limit)
        .await?
        .ok_or(Refusal::NoArtifact)?;
    Ok(list(page, Cursor::Versions))
}

async fn version(
    State(state): Shared,
    headers: HeaderMap,
    ids: Ids<(Uuid, Uuid)>,
    parameters: Parameters,
) -> Answer<WithText<ArtifactVersion>> {
    let caller = caller(&headers)?;
    let (artifact_id, version_id) = path(ids)?;
    let after = text_request(parameters, Cursor::VersionText)?;
    let found = library(&state, caller)
        .artifact_version(artifact_id, version_id, after)
        .await?
        .ok_or(Refusal::NoVersion)?;
    Ok(Json(with_text(
        found.version,
        found.content,
        Cursor::VersionText,
    )))
}

async fn imports(
    State(state): Shared,
    headers: HeaderMap,
    parameters: Parameters,
) -> Answer<List<Import>> {
    let caller = caller(&headers)?;
    let request = page_request(parameters, Cursor::Imports, None)?;
    let page = library(&state, caller)
        .imports(request.after, request.limit)
        .await?;
    Ok(list(page, Cursor::Imports))
}

async fn import(
    State(state): Shared,
    headers: HeaderMap,
    id: Ids<Uuid>,
    parameters: Parameters,
) -> Answer<Import> {
    let caller = caller(&headers)?;
    let import_id = path(id)?;
    no_parameters(parameters)?;
    let found = library(&state, caller).import(import_id).await?;
    found.map(Json).ok_or(Refusal::NoImport)
}

/// The user that Edge names, exactly once.
fn caller(headers: &HeaderMap) -> Result<Uuid, Refusal> {
    let mut values = headers.get_all(HEADER_USER_ID).iter();
    let value = values.next().ok_or(Refusal::Unauthenticated)?;
    if values.next().is_some() || headers.contains_key(header::AUTHORIZATION) {
        return Err(Refusal::Unauthenticated);
    }
    value
        .to_str()
        .ok()
        .and_then(|value| Uuid::parse_str(value).ok())
        .ok_or(Refusal::Unauthenticated)
}

fn path<T>(ids: Ids<T>) -> Result<T, Refusal> {
    ids.map(|Path(ids)| ids).map_err(|_| Refusal::Invalid)
}

fn query(parameters: Parameters) -> Result<Vec<(String, String)>, Refusal> {
    parameters
        .map(|Query(parameters)| parameters)
        .map_err(|_| Refusal::Invalid)
}

fn no_parameters(parameters: Parameters) -> Result<(), Refusal> {
    if query(parameters)?.is_empty() {
        Ok(())
    } else {
        Err(Refusal::Invalid)
    }
}

/// The place in a text, the only parameter of a document that holds one.
fn text_request(parameters: Parameters, kind: Cursor) -> Result<Option<Key>, Refusal> {
    match query(parameters)?.as_slice() {
        [] => Ok(None),
        [(name, value)] if name == "cursor" => decode(kind, value).and_then(|key| {
            if key.position >= 0 {
                Ok(Some(key))
            } else {
                Err(Refusal::Invalid)
            }
        }),
        _ => Err(Refusal::Invalid),
    }
}

struct PageRequest {
    filter: Option<Uuid>,
    after: Option<Key>,
    limit: u8,
}

fn page_request(
    parameters: Parameters,
    kind: Cursor,
    filter: Option<&str>,
) -> Result<PageRequest, Refusal> {
    let mut chosen = None;
    let mut limit = None;
    let mut after = None;
    for (name, value) in query(parameters)? {
        match name.as_str() {
            "limit" if limit.is_none() => limit = Some(parse_limit(&value)?),
            "cursor" if after.is_none() => after = Some(decode(kind, &value)?),
            name if Some(name) == filter && chosen.is_none() => {
                chosen = Some(Uuid::parse_str(&value).map_err(|_| Refusal::Invalid)?);
            }
            _ => return Err(Refusal::Invalid),
        }
    }
    Ok(PageRequest {
        filter: chosen,
        after,
        limit: limit.unwrap_or(DEFAULT_LIMIT),
    })
}

fn parse_limit(value: &str) -> Result<u8, Refusal> {
    if !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Refusal::Invalid);
    }
    value
        .parse()
        .ok()
        .filter(|limit| (1..=MAX_LIMIT).contains(limit))
        .ok_or(Refusal::Invalid)
}

/// The kind, the position and the identity of the last row or of the text.
fn encode(kind: Cursor, key: Key) -> String {
    format!("{}.{}.{}", kind as u8, key.position, key.id.simple())
}

fn decode(kind: Cursor, value: &str) -> Result<Key, Refusal> {
    let key = value
        .strip_prefix(&format!("{}.", kind as u8))
        .and_then(|rest| rest.split_once('.'))
        .and_then(|(position, id)| {
            Some(Key {
                position: position.parse().ok()?,
                id: Uuid::try_parse(id).ok()?,
            })
        })
        .ok_or(Refusal::Invalid)?;
    // One spelling for each key, so a changed cursor never decodes. A number that is no time of the
    // years 1 to 9999 would make the database fail instead.
    if encode(kind, key) == value && MIN_POSITION <= key.position && key.position <= MAX_POSITION {
        Ok(key)
    } else {
        Err(Refusal::Invalid)
    }
}

/// The first instant of the year 1 and the last of the year 9999, in microseconds.
const MIN_POSITION: i64 = -62_135_596_800_000_000;
const MAX_POSITION: i64 = 253_402_300_799_999_999;

/// Why a request got no document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    Unauthenticated,
    Invalid,
    NoConversation,
    NoPart,
    NoProject,
    NoArtifact,
    NoVersion,
    NoImport,
    NoSource,
    InvalidRestatement,
    NoRoute,
    MethodNotAllowed,
    Unavailable,
}

impl From<LibraryError> for Refusal {
    fn from(error: LibraryError) -> Self {
        if matches!(error, LibraryError::StaleCursor) {
            return Self::Invalid;
        }
        // The display text of this error is a fixed sentence. The driver text can name a value,
        // so it reaches neither the log nor the answer.
        tracing::error!(class = "read_route", %error, "a read route failed");
        Self::Unavailable
    }
}

impl Refusal {
    const fn parts(self) -> (StatusCode, &'static str, &'static str) {
        match self {
            Self::Unauthenticated => (
                StatusCode::UNAUTHORIZED,
                "claude.auth.unauthenticated",
                "The request is not authenticated.",
            ),
            Self::Invalid => (
                StatusCode::BAD_REQUEST,
                "claude.request.invalid",
                "The request is invalid.",
            ),
            Self::NoConversation => (
                StatusCode::NOT_FOUND,
                "claude.conversation.not_found",
                "The conversation does not exist.",
            ),
            Self::NoPart => (
                StatusCode::NOT_FOUND,
                "claude.message_part.not_found",
                "The part of the message does not exist.",
            ),
            Self::NoProject => (
                StatusCode::NOT_FOUND,
                "claude.project.not_found",
                "The project does not exist.",
            ),
            Self::NoArtifact => (
                StatusCode::NOT_FOUND,
                "claude.artifact.not_found",
                "The Artifact does not exist.",
            ),
            Self::NoVersion => (
                StatusCode::NOT_FOUND,
                "claude.artifact_version.not_found",
                "The version of the Artifact does not exist.",
            ),
            Self::NoSource => (
                StatusCode::NOT_FOUND,
                "claude.library.source_not_found",
                "The source does not exist.",
            ),
            Self::InvalidRestatement => (
                StatusCode::BAD_REQUEST,
                "claude.library.invalid_request",
                "The request to state a source again is not valid.",
            ),
            Self::NoImport => (
                StatusCode::NOT_FOUND,
                "claude.import.not_found",
                "The import does not exist.",
            ),
            Self::NoRoute => (
                StatusCode::NOT_FOUND,
                "claude.route.not_found",
                "The route does not exist.",
            ),
            Self::MethodNotAllowed => (
                StatusCode::METHOD_NOT_ALLOWED,
                "claude.request.method_not_allowed",
                "The method is not allowed for this route.",
            ),
            Self::Unavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "claude.archive.unavailable",
                "The archive cannot answer now.",
            ),
        }
    }
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let (status, code, message) = self.parts();
        let retryable = self == Self::Unavailable;
        let (Ok(code), Ok(message)) = (ErrorCode::parse(code), SafeMessage::parse(message)) else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        let mut response =
            (status, Json(ErrorEnvelope::new(code, message, retryable))).into_response();
        if self == Self::MethodNotAllowed {
            response
                .headers_mut()
                .insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
        }
        response
    }
}
