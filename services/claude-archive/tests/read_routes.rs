//! The read routes, asked over the real router about archives that the real importer stored.
//!
//! `UPDATE_EXAMPLES=1` writes the answers in `docs/examples/read-routes` again.
#![expect(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::needless_pass_by_value,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

#[allow(
    dead_code,
    reason = "the shared setup also builds the synthetic export, which this file does not use"
)]
#[path = "../../../crates/claude-archive/tests/synthetic_import/mod.rs"]
mod synthetic_import;

use std::collections::{BTreeSet, HashMap};
use std::io::Write as _;

use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode};
use ratatoskr_claude_archive::blob_store::scratch::{remove, temp_root};
use ratatoskr_claude_archive::library::MAX_ANSWER_BYTES;
use ratatoskr_claude_archive::test_support::TestDatabase;
use ratatoskr_claude_archive::{BlobStore, InitialImportWorker, PlatformUsers};
use ratatoskr_claude_archive_service::{PlatformReceiptState, receipt_router};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use uuid::Uuid;

struct Setup {
    db: TestDatabase,
    store: BlobStore,
    root: std::path::PathBuf,
    router: axum::Router,
    worker: InitialImportWorker,
    owner: Uuid,
    stranger: Uuid,
    account: Uuid,
}

impl Setup {
    async fn new(label: &str) -> Self {
        let db = TestDatabase::create()
            .await
            .expect("a disposable database applies the definition");
        let root = temp_root(label);
        let store = BlobStore::open(&root).expect("the store opens");
        let account = synthetic_import::account(&db).await;
        let other = synthetic_import::account(&db).await;
        let (owner, stranger) = (Uuid::now_v7(), Uuid::now_v7());
        let router = receipt_router(PlatformReceiptState::new(
            db.database.clone(),
            store.clone(),
            &[(owner, account), (stranger, other)],
            1024,
            8_000_000,
        ));
        let worker = synthetic_import::worker(&db, &store, PlatformUsers::new(&[(owner, account)]));
        Self {
            db,
            store,
            root,
            router,
            worker,
            owner,
            stranger,
            account,
        }
    }

    async fn import(&self, files: &[(&str, Value)]) {
        synthetic_import::receive(&self.db, &self.store, self.account, &archive(files)).await;
        let done = self.worker.process_pending_once().await;
        assert!(matches!(done, Ok(1)), "{done:?}");
        let failed: i64 = sqlx::query_scalar(
            "select count(*) from claude_archive.import_runs where state = 'failed'",
        )
        .fetch_one(self.db.database.pool())
        .await
        .expect("the runs are readable");
        assert_eq!(failed, 0, "the archive imports");
    }

    async fn ask(&self, user: Option<Uuid>, method: Method, path: &str) -> (StatusCode, Value) {
        let mut request = Request::builder()
            .method(method)
            .uri(format!("/v1/claude{path}"));
        if let Some(user) = user {
            request = request.header("x-ratatoskr-user-id", user.to_string());
        }
        let response = self
            .router
            .clone()
            .oneshot(request.body(Body::empty()).expect("the request builds"))
            .await
            .expect("the router answers");
        let status = response.status();
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .map(axum::http::HeaderValue::as_bytes),
            Some(b"no-store".as_slice()),
            "{path}"
        );
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("the body reads");
        assert!(
            body.len() <= MAX_ANSWER_BYTES,
            "{path} has {} bytes",
            body.len()
        );
        let body = serde_json::from_slice(&body)
            .unwrap_or_else(|error| panic!("{path} is no JSON: {error}"));
        (status, body)
    }

    async fn get(&self, path: &str) -> Value {
        let (status, body) = self.ask(Some(self.owner), Method::GET, path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        body
    }

    /// Every item of a listing, read with pages of `limit`.
    async fn walk(&self, path: &str, limit: u8) -> Vec<Value> {
        let sign = if path.contains('?') { '&' } else { '?' };
        let mut items = Vec::new();
        let mut cursor = String::new();
        loop {
            let page = self
                .get(&format!("{path}{sign}limit={limit}{cursor}"))
                .await;
            items.extend(page["items"].as_array().expect("a listing").clone());
            match page["next_cursor"].as_str() {
                Some(next) => cursor = format!("&cursor={next}"),
                None => return items,
            }
        }
    }

    /// The whole text of a document that holds it in pages under `field`.
    async fn text(&self, path: &str, field: &str) -> (String, usize) {
        let (mut text, mut pages, mut cursor) = (String::new(), 0, String::new());
        loop {
            let page = self.get(&format!("{path}{cursor}")).await;
            text.push_str(page[field].as_str().expect("the document has a text"));
            pages += 1;
            match page["next_cursor"].as_str() {
                Some(next) => cursor = format!("?cursor={next}"),
                None => return (text, pages),
            }
        }
    }

    async fn close(self) {
        remove(&self.root);
        self.db.cleanup().await.expect("cleanup succeeds");
    }
}

fn archive(files: &[(&str, Value)]) -> Vec<u8> {
    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (name, content) in files {
        writer
            // The importer refuses an entry that shrinks too much.
            .start_file(
                *name,
                zip::write::SimpleFileOptions::default()
                    .compression_method(zip::CompressionMethod::Stored),
            )
            .expect("the entry starts");
        writer
            .write_all(content.to_string().as_bytes())
            .expect("the entry writes");
    }
    writer.finish().expect("the archive closes").into_inner()
}

fn chat(id: &str, day: u32, messages: Value) -> Value {
    json!({
        "uuid": id, "name": format!("Conversation {id}"),
        "created_at": format!("2026-10-{day:02}T08:00:00.120Z"),
        "updated_at": format!("2026-10-{day:02}T09:00:00Z"),
        "chat_messages": messages
    })
}

fn said(id: &str, parent: Option<&str>, sender: &str, content: Value) -> Value {
    json!({
        "uuid": id, "sender": sender, "created_at": "2026-10-01T08:00:00Z",
        "parent_message_uuid": parent, "content": content
    })
}

fn garden() -> Vec<(&'static str, Value)> {
    let mut soil = chat(
        "c-soil",
        2,
        json!([
            said(
                "m-1",
                None,
                "human",
                json!([{"type": "text", "text": "Which soil suits <roses>?"}])
            ),
            said(
                "m-2",
                Some("m-1"),
                "assistant",
                json!([
                    {"type": "thinking", "thinking": "Roses like loam."},
                    {"type": "text", "text": "Loam. Here is a plan."},
                    {"type": "tool_use", "name": "artifacts", "input": {
                        "command": "create", "id": "plan", "title": "Bed plan",
                        "type": "text/markdown", "content": "# Bed\n"}}
                ])
            ),
            said(
                "m-3",
                Some("m-1"),
                "assistant",
                json!([
                    {"type": "text", "text": "Clay works too."},
                    {"type": "tool_use", "name": "artifacts", "input": {
                        "command": "rewrite", "id": "plan", "title": "Bed plan",
                        "type": "text/markdown", "content": "# Bed with clay\n"}}
                ])
            )
        ]),
    );
    soil["project_uuid"] = json!("p-garden");
    soil["chat_messages"][0]["attachments"] =
        json!([{"file_name": "soil.txt", "file_size": 4, "extracted_content": "Clay"}]);
    vec![
        (
            "projects.json",
            json!([{
                "uuid": "p-garden", "name": "Garden", "description": "Everything that grows",
                "prompt_template": "Answer like a gardener.",
                "docs": [{"uuid": "d-1", "filename": "bed.txt", "content": "North side"}]
            }]),
        ),
        (
            "conversations.json",
            json!([
                chat(
                    "c-old",
                    1,
                    json!([said(
                        "m-0",
                        None,
                        "human",
                        json!([{"type": "text", "text": "Hello"}])
                    )])
                ),
                soil
            ]),
        ),
        ("manifest.json", json!({"files": [{"name": "part-2.zip"}]})),
    ]
}

/// Gives every identity and every time of the import the same spelling in each run.
struct Steady(HashMap<String, String>);

impl Steady {
    fn value(&mut self, value: &mut Value) {
        match value {
            Value::Array(items) => items.iter_mut().for_each(|item| self.value(item)),
            Value::Object(fields) => {
                for (name, field) in fields {
                    match (name.as_str(), &field) {
                        ("first_seen_at" | "received_at" | "finished_at", Value::String(_)) => {
                            *field = json!("2026-12-24T12:00:00Z");
                        }
                        ("next_cursor", Value::String(_)) => *field = json!("opaque"),
                        _ => self.value(field),
                    }
                }
            }
            Value::String(text) if Uuid::try_parse(text).is_ok() => {
                let next = self.0.len() + 1;
                let steady = self
                    .0
                    .entry(text.clone())
                    .or_insert_with(|| format!("01991000-0000-7000-8000-{next:012}"));
                text.clone_from(steady);
            }
            _ => {}
        }
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "a switch of this test is no configuration of the service"
)]
fn writes_examples() -> bool {
    std::env::var_os("UPDATE_EXAMPLES").is_some()
}

#[tokio::test]
async fn every_route_answers_as_its_example() {
    let setup = Setup::new("read-examples").await;
    setup.import(&garden()).await;
    let id = |value: &Value, field: &str| -> String {
        value["items"][0][field]
            .as_str()
            .expect("the first item has an identity")
            .to_owned()
    };
    let conversations = setup.get("/conversations?limit=1").await;
    let conversation = format!("/conversations/{}", id(&conversations, "source_id"));
    let messages = setup.get(&format!("{conversation}/messages")).await;
    let message = id(&messages, "message_id");
    let projects = setup.get("/projects").await;
    let artifacts = setup.get("/artifacts").await;
    let artifact = format!("/artifacts/{}", id(&artifacts, "artifact_id"));
    let versions = setup.get(&format!("{artifact}/versions")).await;
    let imports = setup.get("/imports").await;
    let part = setup
        .get(&format!("{conversation}/messages/{message}/parts/0"))
        .await;
    let project = setup
        .get(&format!("/projects/{}", id(&projects, "source_id")))
        .await;
    let version = setup
        .get(&format!(
            "{artifact}/versions/{}",
            id(&versions, "version_id")
        ))
        .await;
    let import = setup
        .get(&format!("/imports/{}", id(&imports, "import_id")))
        .await;
    let one_conversation = setup.get(&conversation).await;
    let one_artifact = setup.get(&artifact).await;
    let in_conversation = setup
        .get(&format!(
            "/artifacts?conversation_id={}",
            id(&conversations, "source_id")
        ))
        .await;
    let in_project = setup
        .walk(
            &format!("/conversations?project_id={}", id(&projects, "source_id")),
            25,
        )
        .await;
    setup.close().await;

    assert_eq!(in_conversation, artifacts, "the filter finds the Artifact");
    assert_eq!(in_project.len(), 1, "one conversation is in the project");

    let folder =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/examples/read-routes");
    let mut steady = Steady(HashMap::new());
    let mut stale = Vec::new();
    for (name, mut answer) in [
        ("conversations", conversations),
        ("conversation", one_conversation),
        ("messages", messages),
        ("message-part", part),
        ("projects", projects),
        ("project", project),
        ("artifacts", artifacts),
        ("artifact", one_artifact),
        ("artifact-versions", versions),
        ("artifact-version", version),
        ("imports", imports),
        ("import", import),
    ] {
        steady.value(&mut answer);
        let written = format!(
            "{}\n",
            serde_json::to_string_pretty(&answer).expect("an answer serializes")
        );
        let file = folder.join(format!("{name}.json"));
        if writes_examples() {
            std::fs::write(&file, &written).expect("the example writes");
        } else if std::fs::read_to_string(&file).ok().as_deref() != Some(written.as_str()) {
            stale.push(name);
        }
    }
    assert!(stale.is_empty(), "these examples differ: {stale:?}");
}

#[tokio::test]
async fn a_walk_visits_each_row_once_while_an_import_writes() {
    let setup = Setup::new("read-walk").await;
    let hello = |id: &str| {
        json!([said(
            &format!("{id}-m"),
            None,
            "human",
            json!([{"type": "text", "text": "Hello"}])
        )])
    };
    // Two far times differ by one microsecond, two share an instant, one is missing and one is older
    // than the epoch.
    let mut chats: Vec<Value> = ["a", "b", "c", "d", "e", "f"]
        .into_iter()
        .zip([3, 3, 3, 9, 1, 1])
        .map(|(id, day)| chat(id, day, hello(id)))
        .collect();
    chats[0]["created_at"] = json!("9998-12-31T23:59:59.123457Z");
    chats[1]["created_at"] = json!("9998-12-31T23:59:59.123456Z");
    chats[3]["created_at"] = chats[2]["created_at"].clone();
    chats[4]["created_at"] = Value::Null;
    chats[5]["created_at"] = json!("1961-04-12T06:07:00.000001Z");
    setup
        .import(&[("conversations.json", Value::Array(chats.clone()))])
        .await;
    let all = setup.get("/conversations?limit=100").await;
    let mut seen: Vec<Value> = Vec::new();
    let mut cursor = String::new();
    let mut step = 0;
    loop {
        let page = setup.get(&format!("/conversations?limit=1{cursor}")).await;
        seen.extend(page["items"].as_array().expect("a listing").clone());
        step += 1;
        if step == 2 {
            // A later export changes the title and the times of every conversation.
            for (index, chat) in chats.iter_mut().enumerate() {
                chat["name"] = json!("Renamed");
                chat["created_at"] = json!(format!("2026-11-0{}T08:00:00Z", index + 1));
            }
            setup
                .import(&[("conversations.json", Value::Array(chats.clone()))])
                .await;
        }
        match page["next_cursor"].as_str() {
            Some(next) => cursor = format!("&cursor={next}"),
            None => break,
        }
    }
    let imports = setup.walk("/imports", 1).await;
    setup.close().await;

    let ids = |items: &[Value]| -> Vec<String> {
        items
            .iter()
            .map(|item| item["source_id"].as_str().expect("an identity").to_owned())
            .collect()
    };
    let all = all["items"].as_array().expect("a listing").clone();
    assert_eq!(ids(&seen), ids(&all), "each row once, in the same order");
    assert_eq!(seen.len(), 6);
    assert_eq!(all[5]["created_at"], "1961-04-12T06:07:00.000001Z");
    assert_eq!(imports.len(), 2);
}

/// A text that takes more than one page. Quotes and controls grow in JSON, and the other characters
/// take one to four bytes.
fn awkward() -> String {
    "\"ж\u{1}🗝\\ a".chars().cycle().take(120_000).collect()
}

#[tokio::test]
async fn long_messages_are_read_in_pages_and_nothing_is_lost() {
    let setup = Setup::new("read-messages").await;
    let long = awkward();
    let many: Vec<Value> = (0..300)
        .map(|index| json!({"type": "text", "text": format!("{index} {}", "x".repeat(900))}))
        .collect();
    let mut texts: Vec<Value> = (0..30)
        .map(|index| {
            said(
                &format!("t-{index}"),
                None,
                "human",
                json!([{"type": "text", "text": "y".repeat(9_000)}]),
            )
        })
        .collect();
    texts.push(said(
        "m-long",
        None,
        "human",
        json!([{"type": "text", "text": long}]),
    ));
    texts.push(said("m-many", None, "human", json!(many)));
    texts.push(said(
        "m-last",
        None,
        "human",
        json!([{"type": "text", "text": "end"}]),
    ));
    setup
        .import(&[("conversations.json", json!([chat("c", 1, json!(texts))]))])
        .await;
    let conversations = setup.get("/conversations").await;
    let path = format!(
        "/conversations/{}/messages",
        conversations["items"][0]["source_id"]
            .as_str()
            .expect("the conversation")
    );
    let messages = setup.walk(&path, 100).await;
    let identity = |message: &Value| message["message_id"].as_str().expect("an id").to_owned();
    let (large, crowded) = (&messages[30], &messages[31]);
    let (read, pages) = setup
        .text(&format!("{path}/{}/parts/0", identity(large)), "text")
        .await;
    let mut rest = Vec::new();
    for index in 0..300 {
        let part = format!("{path}/{}/parts/{index}", identity(crowded));
        rest.push(setup.text(&part, "text").await.0);
    }
    setup.close().await;

    let distinct: BTreeSet<String> = messages.iter().map(identity).collect();
    assert_eq!((messages.len(), distinct.len()), (33, 33), "each once");
    assert!(large["parts"][0]["next_cursor"].is_string());
    assert_eq!(read, long);
    assert!(pages > 1);
    let shown = crowded["parts"].as_array().expect("parts").len();
    assert!((1..300).contains(&shown), "{shown}");
    assert_eq!(crowded["part_count"], 300);
    for (index, text) in rest.iter().enumerate() {
        assert!(text.starts_with(&format!("{index} x")), "part {index}");
    }
    assert_eq!(messages[32]["parts"][0]["text"], "end");
}

#[tokio::test]
async fn long_instructions_and_versions_are_read_in_pages() {
    let setup = Setup::new("read-documents").await;
    let long = awkward();
    let artifact: String = "жизнь\n".chars().cycle().take(150_000).collect();
    setup
        .import(&[(
            "projects.json",
            json!([{"uuid": "p", "name": "P", "prompt_template": long}]),
        )])
        .await;
    let create = json!([{"type": "tool_use", "name": "artifacts", "input": {
        "command": "create", "id": "a", "title": "A", "type": "text/plain", "content": artifact}}]);
    setup
        .import(&[(
            "conversations.json",
            json!([chat("c", 2, json!([said("m", None, "assistant", create)]))]),
        )])
        .await;
    let projects = setup.get("/projects").await;
    let project = projects["items"][0]["source_id"]
        .as_str()
        .expect("the project");
    let (instructions, _) = setup
        .text(&format!("/projects/{project}"), "instructions")
        .await;
    let listed = setup.get("/artifacts").await;
    let field = |name: &str| listed["items"][0][name].as_str().expect("an identity");
    let version = format!(
        "/artifacts/{}/versions/{}",
        field("artifact_id"),
        field("latest_version_id")
    );
    let (made, pages) = setup.text(&version, "text").await;
    setup.close().await;

    assert_eq!(instructions, long);
    assert_eq!(made, artifact);
    assert!(pages > 1);
}

#[tokio::test]
async fn the_largest_titles_stay_inside_an_answer() {
    let setup = Setup::new("read-titles").await;
    let title = "🗝\u{1}".repeat(400);
    let chats: Vec<Value> = (0..100)
        .map(|index| {
            let mut chat = chat(&format!("c-{index}"), 1, json!([]));
            chat["name"] = json!(title);
            chat
        })
        .collect();
    let projects: Vec<Value> = (0..60)
        .map(|index| {
            json!({"uuid": format!("p-{index}"), "name": title, "description": title,
                   "prompt_template": ""})
        })
        .collect();
    setup
        .import(&[("conversations.json", Value::Array(chats))])
        .await;
    setup
        .import(&[("projects.json", Value::Array(projects))])
        .await;
    // `get` refuses an answer above the limit.
    let conversations = setup.get("/conversations?limit=100").await;
    let projects = setup.get("/projects?limit=100").await;
    setup.close().await;

    assert_eq!(conversations["items"].as_array().map(Vec::len), Some(100));
    assert_eq!(projects["items"].as_array().map(Vec::len), Some(60));
    let shown = conversations["items"][0]["title"]
        .as_str()
        .expect("a title");
    assert!(shown.ends_with('…') && title.starts_with(shown.trim_end_matches('…')));
}

#[tokio::test]
async fn another_user_and_a_missing_object_get_the_same_404() {
    let setup = Setup::new("read-foreign").await;
    setup.import(&garden()).await;
    let first = |listing: Value, field: &str| -> String {
        listing["items"][0][field]
            .as_str()
            .expect("an identity")
            .to_owned()
    };
    let conversation = first(setup.get("/conversations").await, "source_id");
    let message = first(
        setup
            .get(&format!("/conversations/{conversation}/messages"))
            .await,
        "message_id",
    );
    let project = first(setup.get("/projects").await, "source_id");
    let artifact = first(setup.get("/artifacts").await, "artifact_id");
    let version = first(
        setup.get(&format!("/artifacts/{artifact}/versions")).await,
        "version_id",
    );
    let import = first(setup.get("/imports").await, "import_id");
    let none = Uuid::now_v7();
    let mut answers = Vec::new();
    for (own, missing) in [
        (
            format!("/conversations/{conversation}"),
            format!("/conversations/{none}"),
        ),
        (
            format!("/conversations/{conversation}/messages"),
            format!("/conversations/{none}/messages"),
        ),
        (
            format!("/conversations/{conversation}/messages/{message}/parts/0"),
            format!("/conversations/{conversation}/messages/{message}/parts/99"),
        ),
        (
            format!("/conversations?project_id={project}"),
            format!("/conversations?project_id={none}"),
        ),
        (format!("/projects/{project}"), format!("/projects/{none}")),
        (
            format!("/artifacts?conversation_id={conversation}"),
            format!("/artifacts?conversation_id={none}"),
        ),
        (
            format!("/artifacts/{artifact}"),
            format!("/artifacts/{none}"),
        ),
        (
            format!("/artifacts/{artifact}/versions"),
            format!("/artifacts/{none}/versions"),
        ),
        (
            format!("/artifacts/{artifact}/versions/{version}"),
            format!("/artifacts/{artifact}/versions/{none}"),
        ),
        (format!("/imports/{import}"), format!("/imports/{none}")),
    ] {
        setup.get(&own).await;
        let foreign = setup.ask(Some(setup.stranger), Method::GET, &own).await;
        let absent = setup.ask(Some(setup.owner), Method::GET, &missing).await;
        answers.push((own, foreign, absent));
    }
    let mut listings = Vec::new();
    for user in [setup.stranger, Uuid::now_v7()] {
        for path in ["/conversations", "/projects", "/artifacts", "/imports"] {
            listings.push(setup.ask(Some(user), Method::GET, path).await);
        }
    }
    setup.close().await;

    for (path, foreign, absent) in answers {
        assert_eq!(foreign.0, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(foreign, absent, "{path}");
    }
    for (status, body) in listings {
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({"items": [], "next_cursor": null}));
    }
}

#[tokio::test]
async fn a_request_outside_the_rules_is_refused() {
    let setup = Setup::new("read-refusals").await;
    setup.import(&garden()).await;
    let page = setup.get("/conversations?limit=1").await;
    let cursor = page["next_cursor"].as_str().expect("a second page");
    let id = page["items"][0]["source_id"].as_str().expect("an identity");
    let project = setup.get("/projects").await["items"][0]["source_id"]
        .as_str()
        .expect("the project")
        .to_owned();
    let owner = Some(setup.owner);
    let mut refused = Vec::new();
    for path in [
        "/conversations?limit=0".to_owned(),
        "/conversations?limit=101".to_owned(),
        "/conversations?limit=%2B5".to_owned(),
        "/conversations?limit=".to_owned(),
        "/conversations?limit=1&limit=1".to_owned(),
        "/conversations?order=title".to_owned(),
        "/conversations?project_id=garden".to_owned(),
        "/conversations?cursor=".to_owned(),
        "/conversations?cursor=nonsense".to_owned(),
        format!("/conversations?cursor={cursor}0"),
        format!("/conversations?cursor=1.99999999999999999.{project}"),
        format!("/projects?cursor={cursor}"),
        format!("/projects?project_id={project}"),
        format!("/conversations/{id}?limit=1"),
        "/conversations/garden".to_owned(),
        format!("/projects/{project}?cursor=5.-1.{}", Uuid::nil().simple()),
        // The instructions were read from another version of the project.
        format!("/projects/{project}?cursor=5.3.{}", Uuid::nil().simple()),
    ] {
        refused.push((
            path.clone(),
            setup.ask(owner, Method::GET, &path).await,
            StatusCode::BAD_REQUEST,
            "claude.request.invalid",
        ));
    }
    refused.push((
        "no user".to_owned(),
        setup.ask(None, Method::GET, "/conversations").await,
        StatusCode::UNAUTHORIZED,
        "claude.auth.unauthenticated",
    ));
    for path in ["", "/", "/unknown"] {
        refused.push((
            path.to_owned(),
            setup.ask(owner, Method::GET, path).await,
            StatusCode::NOT_FOUND,
            "claude.route.not_found",
        ));
    }
    refused.push((
        "POST".to_owned(),
        setup.ask(owner, Method::POST, "/conversations").await,
        StatusCode::METHOD_NOT_ALLOWED,
        "claude.request.method_not_allowed",
    ));
    setup.db.database.close().await;
    refused.push((
        "no database".to_owned(),
        setup.ask(owner, Method::GET, "/conversations").await,
        StatusCode::SERVICE_UNAVAILABLE,
        "claude.archive.unavailable",
    ));
    setup.close().await;

    for (path, (status, body), expected, code) in refused {
        assert_eq!(status, expected, "{path}: {body}");
        assert_eq!(body["code"], code, "{path}");
    }
}
