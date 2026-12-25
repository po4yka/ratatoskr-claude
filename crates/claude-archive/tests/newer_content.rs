//! The content that the provider changed last is the current content, in whatever order the
//! archives arrive (`docs/specs/import-state.md`).

#![expect(
    clippy::expect_used,
    clippy::indexing_slicing,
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

use claude_export::{archive, artifact, bytes, conversation, message, text};
use ratatoskr_claude_archive::blob_store::scratch::{remove, temp_root};
use ratatoskr_claude_archive::privacy_deletion::{
    PrivacyDeletionExecutor, PrivacyDeletionPlanner, RawExportDeletionPlanRequest,
    ResolvedDeletionBlob,
};
use ratatoskr_claude_archive::reparse::ReparseEngine;
use ratatoskr_claude_archive::test_support::{TestDatabase, sha256_hex};
use ratatoskr_claude_archive::{
    AcquisitionMode, BlobStore, Conversation, ParsedExport, ParserCapability, ParserDescriptor,
    ParserExecutionError, ParserExecutionInput, ParserExecutor, ParserIdentity, ParserRegistry,
    ParserStamp, PlatformUsers,
};
use serde_json::{Value, json};
use synthetic_import::{account, limits, receive_for, worker};
use uuid::Uuid;

const OLD: &str = "2026-11-02T08:00:00Z";
const MIDDLE: &str = "2026-11-03T08:00:00Z";
const NEW: &str = "2026-11-04T08:00:00Z";

struct Setup {
    db: TestDatabase,
    store: BlobStore,
    root: std::path::PathBuf,
    account: Uuid,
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
        Self {
            db,
            store,
            root,
            account,
            users: PlatformUsers::new(&[(Uuid::now_v7(), account)]),
        }
    }

    /// Imports `archive` and returns what Platform was told last about its operation.
    async fn import(&self, archive: &[u8]) -> String {
        let operation = Uuid::now_v7();
        receive_for(&self.db, &self.store, self.account, archive, operation).await;
        let worker = worker(&self.db, &self.store, self.users.clone());
        while worker.process_pending_once().await.expect("the pass runs") > 0 {}
        sqlx::query_scalar(
            "select envelope #>> '{payload,status}' from claude_archive.outbox_events
             where aggregate_type = 'operation' and aggregate_id = $1
             order by occurred_at desc limit 1",
        )
        .bind(operation.to_string())
        .fetch_one(self.db.database.pool())
        .await
        .expect("the operation has a result")
    }

    async fn texts(&self, query: &'static str) -> Vec<String> {
        sqlx::query_scalar(query)
            .fetch_all(self.db.database.pool())
            .await
            .expect("the rows are readable")
    }

    /// The titles of the conversations, in the order of their provider ids.
    async fn titles(&self) -> Vec<String> {
        self.texts(
            "select title from claude_archive.conversations order by external_conversation_id",
        )
        .await
    }

    /// Each message as `id<parent: text`.
    async fn messages(&self) -> Vec<String> {
        self.texts(
            "select m.external_message_id || '<' || coalesce(p.external_message_id, '') || ': '
                    || coalesce((select string_agg(c.body, ' ' order by c.part_index)
                                 from claude_archive.content_parts c
                                 where c.message_id = m.message_id), '')
             from claude_archive.messages m
             left join claude_archive.messages p on p.message_id = m.parent_message_id
             order by m.external_message_id",
        )
        .await
    }

    /// The source facts, in the order in which they are published.
    async fn facts(&self) -> Vec<String> {
        self.texts(
            "select event_type || ' ' || coalesce(envelope #>> '{payload,conversation,title}',
                    envelope #>> '{payload,project,title}', '')
             from claude_archive.outbox_events
             where aggregate_type in ('conversation', 'project', 'artifact')
             order by occurred_at, event_id",
        )
        .await
    }

    async fn export_of(&self, archive: &[u8]) -> (Uuid, Uuid) {
        sqlx::query_as(
            "select export_id, ai_archive_id from claude_archive.exports
             where encode(archive_hash, 'hex') = $1",
        )
        .bind(sha256_hex(archive))
        .fetch_one(self.db.database.pool())
        .await
        .expect("the export is recorded")
    }

    async fn delete(&self, archive: &[u8]) {
        let request = Uuid::now_v7();
        PrivacyDeletionPlanner::new(self.db.database.pool().clone())
            .plan_raw_export(&RawExportDeletionPlanRequest {
                tenant_ref: self.account.to_string(),
                account_id: self.account,
                request_id: request,
                request_key: format!("newer-{request}"),
                correlation_id: format!("privacy-delete:{request}"),
                export_id: self.export_of(archive).await.0,
            })
            .await
            .expect("the deletion is planned");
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

    /// Reads the conversations of `archive` again with a newer parser, which marks each title.
    async fn reparse(&self, archive: &[u8], clock: Option<&'static str>) {
        const VERSION: &str = "9999-01-01";
        let (parser, version, schema): (String, String, String) = sqlx::query_as(
            "select c.parser_name, e.parser_version, e.detected_schema
             from claude_archive.conversations c, claude_archive.exports e limit 1",
        )
        .fetch_one(self.db.database.pool())
        .await
        .expect("a conversation is stored");
        let mut registry = ParserRegistry::default();
        for version in [version.as_str(), VERSION] {
            registry
                .register_compiled(
                    ParserDescriptor::new(
                        &parser,
                        version,
                        vec![AcquisitionMode::ConsumerExport],
                        vec![schema.clone()],
                        vec![ParserCapability::Conversations],
                    ),
                    Arc::new(Marking {
                        clock,
                        stamp: ParserStamp {
                            schema_identifier: schema.clone(),
                            parser_identifier: parser.clone(),
                            parser_version: version.to_owned(),
                        },
                    }),
                )
                .expect("the parser registers");
        }
        let engine = ReparseEngine::new(
            self.db.database.pool().clone(),
            self.store.clone(),
            Arc::new(registry),
            limits(),
            self.users.clone(),
        );
        let archive_id = self.export_of(archive).await.1;
        let plan = engine
            .plan(
                self.account,
                archive_id,
                ParserIdentity::new(&parser, VERSION),
            )
            .await
            .expect("the archive can be read again");
        engine.apply(&plan).await.expect("the reparse is applied");
    }

    async fn finish(self) {
        remove(&self.root);
        self.db.cleanup().await.expect("cleanup succeeds");
    }
}

/// A newer parser that reads another title, and `clock` when it is set.
#[derive(Debug)]
struct Marking {
    clock: Option<&'static str>,
    stamp: ParserStamp,
}

impl ParserExecutor for Marking {
    fn execute(
        &self,
        input: ParserExecutionInput<'_>,
    ) -> Result<ParsedExport, ParserExecutionError> {
        let records: Vec<Value> =
            serde_json::from_slice(input.evidence).map_err(|_| ParserExecutionError::Failed)?;
        let field = |record: &Value, name: &str| record[name].as_str().map(str::to_owned);
        Ok(ParsedExport {
            parser: self.stamp.clone(),
            conversations: records
                .iter()
                .map(|record| Conversation {
                    external_id: field(record, "uuid").unwrap_or_default(),
                    project_external_id: None,
                    title: format!("{} again", field(record, "name").unwrap_or_default()),
                    created_at: field(record, "created_at"),
                    updated_at: self
                        .clock
                        .map(str::to_owned)
                        .or_else(|| field(record, "updated_at")),
                    messages: Vec::new(),
                    parser: self.stamp.clone(),
                    unknown_fields: Vec::new(),
                })
                .collect(),
            ..ParsedExport::default()
        })
    }
}

/// The conversation `id` as it was at `clock`, with the title `title` and one line of messages.
fn talk(id: &str, title: &str, clock: &str, lines: &[(&str, &str)]) -> Value {
    let mut previous = None;
    let mut messages = Vec::new();
    for (name, line) in lines {
        messages.push(message(name, previous, "human", &json!([text(line)])));
        previous = Some(*name);
    }
    let mut talk = conversation(id, &json!(messages));
    talk["name"] = json!(title);
    talk["updated_at"] = json!(clock);
    talk
}

fn chats(records: &[Value]) -> Vec<u8> {
    archive(&[("conversations.json", &bytes(&json!(records)))])
}

fn project(title: &str, clock: &str, docs: &[(&str, &str)]) -> Value {
    let docs: Vec<_> = docs
        .iter()
        .map(|(id, name)| {
            json!({"uuid": id, "filename": name, "content": format!("text of {id}"),
                   "created_at": OLD})
        })
        .collect();
    json!({
        "uuid": "p-1", "name": title, "description": format!("{title} description"),
        "prompt_template": format!("{title} instructions"), "is_private": true,
        "is_starter_project": false, "created_at": OLD, "updated_at": clock,
        "creator": {"uuid": "account-1"}, "docs": docs,
    })
}

fn projects(record: &Value) -> Vec<u8> {
    archive(&[("projects.json", &bytes(&json!([record])))])
}

#[tokio::test]
async fn an_older_archive_after_a_newer_one_changes_nothing_that_is_current() {
    let setup = Setup::new("newer-first").await;
    let mut older = talk(
        "c-1",
        "Before",
        OLD,
        &[("m-1", "hi, changed"), ("m-2", "one")],
    );
    older["project_uuid"] = json!("p-9");
    older["chat_messages"][0]["content"] = json!([text("hi, changed"), text("and more")]);
    // The parent of the second message was another one.
    older["chat_messages"][1]["parent_message_uuid"] = json!("m-0");
    let newer = talk(
        "c-1",
        "After",
        NEW,
        &[("m-1", "hi"), ("m-2", "one"), ("m-3", "two")],
    );
    setup.import(&chats(&[newer])).await;
    let facts = setup.facts().await;
    let result = setup.import(&chats(&[older])).await;
    let titles = setup.titles().await;
    let messages = setup.messages().await;
    let after = setup.facts().await;
    let versions = setup
        .texts("select snapshot ->> 'title' from claude_archive.entity_versions order by 1")
        .await;
    let project = setup
        .texts("select coalesce(external_project_id, 'none') from claude_archive.conversations")
        .await;
    setup.finish().await;

    assert_eq!(titles, ["After"]);
    assert_eq!(messages, ["m-1<: hi", "m-2<m-1: one", "m-3<m-2: two"]);
    assert_eq!(project, ["none"]);
    assert_eq!(after, facts, "Knowledge hears nothing about the older text");
    assert_eq!(versions, ["After", "Before"], "the older one is history");
    assert_ne!(result, "failed");
}

#[tokio::test]
async fn a_newer_archive_after_an_older_one_becomes_current() {
    let setup = Setup::new("newer-last").await;
    setup
        .import(&chats(&[talk("c-1", "Before", OLD, &[("m-1", "hi")])]))
        .await;
    setup
        .import(&chats(&[talk("c-1", "After", NEW, &[("m-1", "hi")])]))
        .await;
    let titles = setup.titles().await;
    let facts = setup.facts().await;
    setup.finish().await;

    assert_eq!(titles, ["After"]);
    assert_eq!(
        facts,
        [
            "ai_archive.conversation.added.v1 Before",
            "ai_archive.conversation.updated.v1 After"
        ]
    );
}

#[tokio::test]
async fn what_only_the_older_archive_has_still_arrives() {
    let setup = Setup::new("newer-only-old").await;
    setup
        .import(&chats(&[talk(
            "c-1",
            "After",
            NEW,
            &[("m-1", "hi"), ("m-3", "new")],
        )]))
        .await;
    let older = talk("c-1", "Before", OLD, &[("m-1", "hi"), ("m-2", "branch")]);
    setup
        .import(&chats(&[
            older,
            talk("c-2", "Other", OLD, &[("n-1", "yes")]),
        ]))
        .await;
    let titles = setup.titles().await;
    let messages = setup.messages().await;
    let facts = setup.facts().await;
    setup.finish().await;

    assert_eq!(titles, ["After", "Other"]);
    assert_eq!(
        messages,
        ["m-1<: hi", "m-2<m-1: branch", "m-3<m-1: new", "n-1<: yes"]
    );
    // The branch is text that Knowledge never had, under the current title.
    assert_eq!(
        facts,
        [
            "ai_archive.conversation.added.v1 After",
            "ai_archive.conversation.updated.v1 After",
            "ai_archive.conversation.added.v1 Other"
        ]
    );
}

#[tokio::test]
async fn an_older_project_changes_neither_its_text_nor_its_documents() {
    let setup = Setup::new("newer-project").await;
    setup
        .import(&projects(&project("After", NEW, &[("d-1", "after.txt")])))
        .await;
    let facts = setup.facts().await;
    setup
        .import(&projects(&project(
            "Before",
            OLD,
            &[("d-1", "before.txt"), ("d-2", "only-before.txt")],
        )))
        .await;
    let project = setup
        .texts(
            "select concat_ws('|', title, description, instructions) from claude_archive.projects",
        )
        .await;
    let documents = setup
        .texts("select title from claude_archive.project_sources order by external_source_id")
        .await;
    let after = setup.facts().await;
    setup.finish().await;

    assert_eq!(project, ["After|After description|After instructions"]);
    assert_eq!(documents, ["after.txt", "only-before.txt"]);
    assert_eq!(after, facts);
}

#[tokio::test]
async fn without_two_different_clocks_the_last_import_wins() {
    for (label, first, second) in [
        ("equal", json!(NEW), json!(NEW)),
        (
            "equal-spelling",
            json!(NEW),
            json!("2026-11-04T10:00:00+02:00"),
        ),
        ("none-before", Value::Null, json!(OLD)),
        ("none-after", json!(NEW), Value::Null),
        ("unreadable", json!(NEW), json!("yesterday")),
    ] {
        let setup = Setup::new("newer-equal").await;
        for (title, clock) in [("First", &first), ("Second", &second)] {
            let mut talk = talk("c-1", title, NEW, &[("m-1", "hi")]);
            talk["updated_at"] = clock.clone();
            let mut project = project(title, NEW, &[]);
            project["updated_at"] = clock.clone();
            setup
                .import(&archive(&[
                    ("conversations.json", &bytes(&json!([talk]))),
                    ("projects.json", &bytes(&json!([project]))),
                ]))
                .await;
        }
        let titles = setup.titles().await;
        let projects = setup
            .texts("select title from claude_archive.projects")
            .await;
        setup.finish().await;
        assert_eq!(titles, ["Second"], "{label}");
        assert_eq!(projects, ["Second"], "{label}");
    }
}

#[tokio::test]
async fn an_older_record_later_in_one_archive_does_not_win() {
    let setup = Setup::new("newer-twice").await;
    setup
        .import(&chats(&[
            talk("c-1", "After", NEW, &[("m-1", "hi")]),
            talk("c-1", "Before", OLD, &[("m-1", "hi"), ("m-2", "branch")]),
        ]))
        .await;
    let titles = setup.titles().await;
    let messages = setup.messages().await;
    let versions = setup
        .texts("select snapshot ->> 'title' from claude_archive.entity_versions")
        .await;
    setup.finish().await;

    assert_eq!(titles, ["After"]);
    assert_eq!(messages, ["m-1<: hi", "m-2<m-1: branch"]);
    assert_eq!(versions, ["After"], "the archive presented the newer one");
}

#[tokio::test]
async fn a_version_that_only_the_older_archive_has_is_not_the_latest_one() {
    let setup = Setup::new("newer-artifact").await;
    let with = |clock: &str, versions: &[(&str, &str)]| {
        let mut talk = talk("c-1", "Plan", clock, &[]);
        talk["chat_messages"] = json!(
            versions
                .iter()
                .map(|(id, content)| message(
                    id,
                    None,
                    "assistant",
                    &json!([artifact(&json!({
                        "id": "a-1", "command": "create", "type": "text/markdown",
                        "title": "Plan", "content": content,
                    }))]),
                ))
                .collect::<Vec<_>>()
        );
        chats(&[talk])
    };
    setup
        .import(&with(NEW, &[("m-1", "one"), ("m-4", "four")]))
        .await;
    let latest = "select external_version_id from claude_archive.artifact_versions
                  order by version_index desc limit 1";
    let before = setup.texts(latest).await;
    let count = |facts: Vec<String>| {
        facts
            .iter()
            .filter(|fact| fact.contains("artifact"))
            .count()
    };
    let facts = count(setup.facts().await);
    setup
        .import(&with(
            OLD,
            &[("m-1", "one"), ("m-2", "two"), ("m-3", "three")],
        ))
        .await;
    let after = setup.texts(latest).await;
    let indexes: Vec<i64> = sqlx::query_scalar(
        "select version_index from claude_archive.artifact_versions order by version_index",
    )
    .fetch_all(setup.db.database.pool())
    .await
    .expect("the versions are readable");
    let facts_after = count(setup.facts().await);
    setup.finish().await;

    assert_eq!(after, before);
    assert_eq!(indexes, [0, 1, 2, 3]);
    assert_eq!((facts, facts_after), (1, 1));
}

#[tokio::test]
async fn a_reparse_of_an_older_archive_does_not_turn_the_order_around() {
    let setup = Setup::new("newer-reparse").await;
    let older = chats(&[talk("c-1", "Before", OLD, &[("m-1", "hi")])]);
    let newer = chats(&[talk("c-1", "After", NEW, &[("m-1", "hi")])]);
    setup.import(&older).await;
    setup.import(&newer).await;
    let facts = setup.facts().await;
    setup.reparse(&older, None).await;
    let first = (setup.titles().await, setup.facts().await);
    setup.reparse(&newer, None).await;
    let second = setup.titles().await;
    setup.finish().await;

    assert_eq!(first.0, ["After"]);
    assert_eq!(first.1, facts);
    assert_eq!(second, ["After again"]);
}

#[tokio::test]
async fn a_newer_parser_may_read_an_earlier_time_in_the_current_archive() {
    let setup = Setup::new("newer-corrected").await;
    let only = chats(&[talk("c-1", "After", NEW, &[("m-1", "hi")])]);
    setup.import(&only).await;
    setup.reparse(&only, Some(OLD)).await;
    let titles = setup.titles().await;
    setup.finish().await;

    assert_eq!(
        titles,
        ["After again"],
        "one archive is not older than itself"
    );
}

#[tokio::test]
async fn a_deletion_leaves_the_newest_retained_content_current() {
    let setup = Setup::new("newer-deletion").await;
    let state = |title: &str, clock: &str, last: (&str, &str)| {
        archive(&[
            (
                "conversations.json",
                &bytes(&json!([talk("c-1", title, clock, &[("m-1", title), last])])),
            ),
            (
                "projects.json",
                &bytes(&json!([project(title, clock, &[])])),
            ),
        ])
    };
    let newest = state("Newest", NEW, ("m-4", "newest"));
    setup
        .import(&state("Middle", MIDDLE, ("m-3", "middle")))
        .await;
    setup.import(&state("Oldest", OLD, ("m-2", "oldest"))).await;
    setup.import(&newest).await;
    let before = setup.titles().await;
    setup.delete(&newest).await;
    let titles = setup.titles().await;
    let projects = setup
        .texts("select title from claude_archive.projects")
        .await;
    let messages = setup.messages().await;
    setup.finish().await;

    assert_eq!(before, ["Newest"]);
    assert_eq!(titles, ["Middle"]);
    assert_eq!(projects, ["Middle"]);
    assert_eq!(
        messages,
        ["m-1<: Middle", "m-2<m-1: oldest", "m-3<m-1: middle"]
    );
}

#[tokio::test]
async fn a_deleted_conversation_comes_back_only_with_an_archive_that_is_sent_later() {
    let setup = Setup::new("newer-deleted").await;
    let newer = chats(&[talk("c-1", "After", NEW, &[("m-1", "hi")])]);
    setup.import(&newer).await;
    setup.delete(&newer).await;
    let deleted = setup.titles().await;
    setup
        .import(&chats(&[talk("c-1", "Before", OLD, &[("m-1", "hi")])]))
        .await;
    let titles = setup.titles().await;
    setup.finish().await;

    assert_eq!(deleted, [""; 0]);
    assert_eq!(titles, ["Before"]);
}
