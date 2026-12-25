//! The import of the publicly described Claude consumer export, through the real receipt and worker.
#![expect(
    clippy::expect_used,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

mod claude_export;
#[allow(
    dead_code,
    reason = "the shared setup also builds the synthetic export, which this file does not use"
)]
mod synthetic_import;

use claude_export::{archive, artifact, bytes, conversation, conversations, message, text};
use ratatoskr_claude_archive::blob_store::scratch::{remove, temp_root};
use ratatoskr_claude_archive::test_support::TestDatabase;
use ratatoskr_claude_archive::{BlobStore, InitialImportWorker, PlatformUsers};
use serde_json::{Value, json};
use synthetic_import::{account, receive, worker};
use uuid::Uuid;

const ROOT_PARENT: &str = "00000000-0000-4000-8000-000000000000";

struct Setup {
    db: TestDatabase,
    store: BlobStore,
    root: std::path::PathBuf,
    account: Uuid,
    worker: InitialImportWorker,
}

impl Setup {
    async fn new(label: &str) -> Self {
        let db = TestDatabase::create()
            .await
            .expect("a disposable database applies the definition");
        let root = temp_root(label);
        let store = BlobStore::open(&root).expect("the store opens");
        let account = account(&db).await;
        let users = PlatformUsers::new(&[(Uuid::now_v7(), account)]);
        let worker = worker(&db, &store, users);
        Self {
            db,
            store,
            root,
            account,
            worker,
        }
    }

    async fn import(&self, archive: &[u8]) {
        receive(&self.db, &self.store, self.account, archive).await;
        self.worker
            .process_pending_once()
            .await
            .expect("the import runs");
    }

    /// The state of the newest run, its completeness status and its counts.
    async fn outcome(&self) -> (String, String, Value) {
        sqlx::query_as(
            "select i.state, coalesce(r.status, 'none'), coalesce(r.discovered_counts, '{}'::jsonb)
             from claude_archive.import_runs i
             left join claude_archive.completeness_reports r on r.run_id = i.run_id
             order by i.started_at desc limit 1",
        )
        .fetch_one(self.db.database.pool())
        .await
        .expect("the run is readable")
    }

    async fn texts(&self, query: &'static str) -> Vec<Option<String>> {
        sqlx::query_scalar(query)
            .fetch_all(self.db.database.pool())
            .await
            .expect("the rows are readable")
    }

    async fn number(&self, query: &'static str) -> i64 {
        sqlx::query_scalar(query)
            .fetch_one(self.db.database.pool())
            .await
            .expect("the number is readable")
    }

    /// The stored text of every version of one Artifact, oldest first; `None` without bytes.
    async fn versions(&self, artifact: &str) -> Vec<Option<String>> {
        let keys: Vec<Option<String>> = sqlx::query_scalar(
            "select v.blob_ref from claude_archive.artifact_versions v
             join claude_archive.artifacts a on a.artifact_id = v.artifact_id
             where a.external_artifact_id = $1 order by a.artifact_id, v.version_index",
        )
        .bind(artifact)
        .fetch_all(self.db.database.pool())
        .await
        .expect("the versions are readable");
        keys.into_iter()
            .map(|key| {
                let digest = key?.strip_prefix("sha256/")?.to_owned();
                let blob = self.store.locate(&digest).expect("the blob is stored");
                String::from_utf8(self.store.read(&blob).expect("the blob reads")).ok()
            })
            .collect()
    }

    async fn finish(self) {
        remove(&self.root);
        self.db.cleanup().await.expect("cleanup succeeds");
    }
}

fn some(values: &[&str]) -> Vec<Option<String>> {
    values
        .iter()
        .map(|value| Some((*value).to_owned()))
        .collect()
}

fn count(counts: &Value, name: &str) -> u64 {
    counts.get(name).and_then(Value::as_u64).unwrap_or_default()
}

fn project(uuid: &str) -> Value {
    json!({
        "uuid": uuid, "name": "Garden plan", "description": "Beds and paths",
        "prompt_template": "Answer as a gardener.", "is_private": true,
        "is_starter_project": false, "created_at": "2026-10-01T08:00:00Z",
        "updated_at": "2026-10-01T08:00:00Z", "creator": {"uuid": "account-1", "full_name": "x"},
        "docs": [{"uuid": "doc-1", "filename": "soil.txt", "content": "Clay",
                  "created_at": "2026-10-01T08:00:00Z"}]
    })
}

#[tokio::test]
async fn an_older_export_with_three_files_is_imported_whole() {
    let setup = Setup::new("claude-export-older").await;
    let mut talk = conversation(
        "c-1",
        &json!([
            message(
                "m-1",
                Some(ROOT_PARENT),
                "human",
                &json!([text("Which rose?")])
            ),
            message(
                "m-2",
                Some("m-1"),
                "assistant",
                &json!([text("A *climbing* rose.")])
            ),
            message(
                "m-3",
                Some("m-1"),
                "assistant",
                &json!([text("A bush rose.")])
            ),
        ]),
    );
    talk["project_uuid"] = json!("p-1");
    talk["chat_messages"][1]["text"] =
        json!("This block is not supported on your current device yet.");
    setup
        .import(&archive(&[
            (
                "users.json",
                &bytes(&json!([{"uuid": "account-1", "full_name": "x"}])),
            ),
            ("conversations.json", &bytes(&json!([talk]))),
            ("projects.json", &bytes(&json!([project("p-1")]))),
        ]))
        .await;
    let (state, status, counts) = setup.outcome().await;
    let graph = setup
        .texts(
            "select concat_ws(':', m.external_message_id, p.external_message_id, m.role,
                              c.part_kind, c.body)
             from claude_archive.messages m
             left join claude_archive.messages p on p.message_id = m.parent_message_id
             join claude_archive.content_parts c on c.message_id = m.message_id
             order by m.source_ordinal, c.part_index",
        )
        .await;
    let projects = setup
        .texts(
            "select concat_ws(':', p.title, p.instructions, s.title, s.locally_backed_up,
                              c.external_conversation_id)
             from claude_archive.projects p
             join claude_archive.project_sources s on s.project_id = p.project_id
             join claude_archive.conversations c on c.project_id = p.project_id",
        )
        .await;
    setup.finish().await;

    assert_eq!((state.as_str(), status.as_str()), ("completed", "complete"));
    assert_eq!(count(&counts, "messages"), 3);
    assert_eq!(
        graph,
        some(&[
            "m-1:user:text:Which rose?",
            "m-2:m-1:assistant:markdown:A *climbing* rose.",
            "m-3:m-1:assistant:markdown:A bush rose.",
        ]),
        "`content` is read before `text` and both branches stay"
    );
    assert_eq!(
        projects,
        some(&["Garden plan:Answer as a gardener.:soil.txt:t:c-1"])
    );
}

#[tokio::test]
async fn parts_of_one_export_are_imported_apart_and_merged_by_uuid() {
    let setup = Setup::new("claude-export-parts").await;
    let mut first = conversation(
        "c-1",
        &json!([message("m-1", None, "human", &json!([text("First part")]))]),
    );
    first["project_uuid"] = json!("p-1");
    let second = conversation(
        "c-2",
        &json!([message("m-1", None, "human", &json!([text("Second part")]))]),
    );
    setup.import(&conversations(&json!([first]))).await;
    let first_outcome = setup.outcome().await;
    setup
        .import(&archive(&[
            ("conversations.json", &bytes(&json!([second]))),
            ("projects/p-1.json", &bytes(&project("p-1"))),
        ]))
        .await;
    let titles = setup
        .texts(
            "select concat_ws(':', c.external_conversation_id, p.external_project_id)
             from claude_archive.conversations c
             left join claude_archive.projects p on p.project_id = c.project_id order by 1",
        )
        .await;
    let runs = setup
        .number("select count(*) from claude_archive.import_runs where state = 'completed'")
        .await;
    setup.finish().await;

    assert_eq!(
        first_outcome.0, "completed",
        "the first part waits for nothing"
    );
    assert_eq!(runs, 2);
    assert_eq!(
        titles,
        some(&["c-1:p-1", "c-2"]),
        "a project of a later part is linked to the conversation of an earlier one"
    );
}

#[tokio::test]
async fn a_manifest_names_the_parts_that_are_not_confirmed() {
    let setup = Setup::new("claude-export-manifest").await;
    let manifest = json!({"files": [
        {"url": "https://example.com/x/data-batch-0000.zip?signature=secret-token"},
        {"url": "https://example.com/x/data-batch-0001.zip?signature=secret-token"},
    ]});
    setup
        .import(&archive(&[
            ("conversations.json", b"[]"),
            ("manifest.json", &bytes(&manifest)),
        ]))
        .await;
    let (state, status, counts) = setup.outcome().await;
    setup.finish().await;

    assert_eq!(
        (state.as_str(), status.as_str()),
        ("partial", "structurally_partial")
    );
    assert_eq!(
        counts["unconfirmed_part_names"],
        json!(["data-batch-0000.zip", "data-batch-0001.zip"]),
        "the receipt has no file name, so a part without a digest cannot be confirmed"
    );
    assert!(!counts.to_string().contains("secret-token"));
}

#[tokio::test]
async fn an_artifact_keeps_every_version_along_its_branch() {
    let setup = Setup::new("claude-export-artifacts").await;
    let create = artifact(&json!({"command": "create", "id": "plan", "title": "Plan",
        "type": "text/markdown", "content": "# Beds\nrose\n"}));
    let left = artifact(&json!({"command": "update", "id": "plan",
        "old_str": "rose", "new_str": "tulip"}));
    let right = artifact(&json!({"command": "update", "id": "plan",
        "old_str": "rose", "new_str": "lily"}));
    let ambiguous = artifact(&json!({"command": "update", "id": "plan",
        "old_str": "l", "new_str": "x"}));
    let rewrite = artifact(&json!({"command": "rewrite", "id": "plan", "content": "# New\n"}));
    let talk = |uuid: &str| {
        conversation(
            uuid,
            &json!([
                message("z", Some(ROOT_PARENT), "human", &json!([text("Plan it")])),
                message("y", Some("z"), "assistant", &json!([create])),
                message("x", Some("y"), "assistant", &json!([left])),
                message("w", Some("y"), "assistant", &json!([right])),
                message("v", Some("w"), "assistant", &json!([ambiguous])),
                message("u", Some("v"), "assistant", &json!([rewrite])),
            ]),
        )
    };
    setup.import(&conversations(&json!([talk("c-1")]))).await;
    let versions = setup.versions("plan").await;
    let (_, status, counts) = setup.outcome().await;
    setup
        .import(&conversations(&json!([talk("c-1"), talk("c-2")])))
        .await;
    let after = setup
        .number("select count(*) from claude_archive.artifact_versions")
        .await;
    let artifacts = setup
        .number("select count(*) from claude_archive.artifacts")
        .await;
    setup.finish().await;

    let mut expected = some(&["# Beds\nrose\n", "# Beds\ntulip\n", "# Beds\nlily\n"]);
    expected.push(None);
    expected.extend(some(&["# New\n"]));
    assert_eq!(
        versions, expected,
        "an update applies to the version its own branch holds"
    );
    assert_eq!(count(&counts, "unresolved_artifact_versions"), 1);
    assert_eq!(status, "structurally_partial");
    assert_eq!(
        (artifacts, after),
        (2, 10),
        "the same id in another conversation is another Artifact, and a repeat adds nothing"
    );
}

#[tokio::test]
async fn an_inline_artifact_of_an_older_chat_is_read_from_the_text() {
    let setup = Setup::new("claude-export-ant-artifact").await;
    let inline = "Here:\n<antArtifact identifier=\"page\" type=\"text/html\" title=\"A &amp; B\">\
                  <p>hi</p></antArtifact>\nDone";
    let mut old = message("m-1", None, "assistant", &json!([]));
    old["text"] = json!(inline);
    setup
        .import(&conversations(&json!([conversation("c-1", &json!([old]))])))
        .await;
    let versions = setup.versions("page").await;
    let rows = setup
        .texts("select concat_ws(':', title, artifact_type) from claude_archive.artifacts")
        .await;
    let body = setup
        .texts("select body from claude_archive.content_parts")
        .await;
    setup.finish().await;

    assert_eq!(versions, some(&["<p>hi</p>"]));
    assert_eq!(rows, some(&["A & B:text/html"]));
    assert_eq!(body, some(&[inline]), "the message text stays as it was");
}

#[tokio::test]
async fn attachments_keep_their_text_and_uploads_are_named_as_missing() {
    let setup = Setup::new("claude-export-attachments").await;
    let mut asked = message("m-1", None, "human", &json!([text("Read this")]));
    asked["attachments"] = json!([{"id": "a-1", "file_name": "soil.txt", "file_size": 4,
        "file_type": "text/plain", "extracted_content": "Clay"}]);
    asked["files"] = json!([{"file_uuid": "f-1", "file_kind": "image", "file_name": "bed.png"}]);
    setup
        .import(&conversations(&json!([conversation(
            "c-1",
            &json!([asked])
        )])))
        .await;
    let (state, status, counts) = setup.outcome().await;
    let parts = setup
        .texts(
            "select concat_ws(':', part_kind, payload ->> 'file_name', payload ->> 'extracted_content')
             from claude_archive.content_parts order by part_index",
        )
        .await;
    setup.finish().await;

    assert_eq!(
        parts,
        some(&["text", "attachment:soil.txt:Clay", "file:bed.png"])
    );
    assert_eq!(
        (state.as_str(), status.as_str()),
        ("partial", "assets_partial")
    );
    assert_eq!(count(&counts, "missing_uploads"), 1);
}

#[tokio::test]
async fn every_rfc_3339_time_is_read_and_an_unreadable_one_is_reported() {
    let setup = Setup::new("claude-export-times").await;
    let mut first = message("m-1", None, "human", &json!([text("one")]));
    first["created_at"] = json!("2026-11-01T10:00:00.500+02:00");
    let mut second = message("m-2", Some("m-1"), "assistant", &json!([text("two")]));
    second["created_at"] = json!("yesterday");
    setup
        .import(&conversations(&json!([conversation(
            "c-1",
            &json!([first, second])
        )])))
        .await;
    let (_, status, counts) = setup.outcome().await;
    let times = setup
        .texts(
            "select to_char(provider_created_at at time zone 'UTC', 'HH24:MI:SS.MS')
             from claude_archive.messages order by source_ordinal",
        )
        .await;
    let created = setup
        .texts(
            "select to_char(provider_created_at at time zone 'UTC', 'HH24:MI:SS.MS')
             from claude_archive.conversations",
        )
        .await;
    setup.finish().await;

    assert_eq!(times, vec![Some("08:00:00.500".to_owned()), None]);
    assert_eq!(created, some(&["08:00:00.120"]));
    assert_eq!(count(&counts, "unreadable_times"), 1);
    assert_eq!(status, "structurally_partial");
}

#[tokio::test]
async fn an_unknown_field_block_or_file_is_kept_and_counted() {
    let setup = Setup::new("claude-export-unknown").await;
    let mut talk = conversation(
        "c-1",
        &json!([message(
            "m-1",
            None,
            "human",
            &json!([text("hi"), {"type": "hologram", "beam": 1}])
        )]),
    );
    talk["mood"] = json!("sunny");
    setup
        .import(&archive(&[
            ("conversations.json", &bytes(&json!([talk]))),
            ("recordings/one.bin", b"\x00\x01"),
            ("design_chats.json", b"[{\"a\":1}]"),
        ]))
        .await;
    let (state, status, counts) = setup.outcome().await;
    let kept = setup
        .texts("select payload ->> 'beam' from claude_archive.content_parts where part_kind = 'unknown'")
        .await;
    let field = setup
        .texts("select snapshot #>> '{unknown_fields,0,value}' from claude_archive.entity_versions")
        .await;
    setup.finish().await;

    assert_eq!(
        (state.as_str(), status.as_str()),
        ("partial", "structurally_partial")
    );
    assert_eq!(count(&counts, "unknown_variants"), 3, "{counts}");
    assert_eq!(count(&counts, "unknown_files"), 1, "{counts}");
    assert_eq!(kept, some(&["1"]));
    assert_eq!(field, some(&["sunny"]));
}

#[tokio::test]
async fn one_bad_conversation_does_not_stop_the_others() {
    let setup = Setup::new("claude-export-bad-record").await;
    let good = |uuid: &str| {
        conversation(
            uuid,
            &json!([message(
                "m-1",
                None,
                "human",
                &json!([text("nul \u{0} here")])
            )]),
        )
        .to_string()
    };
    let document = format!(
        "[{},{{\"name\":\"no id\",\"chat_messages\":[]}},{{\"uuid\":\"c-x\",\"chat_messages\":[tru]}},{}]",
        good("c-1"),
        good("c-2")
    );
    setup
        .import(&archive(&[("conversations.json", document.as_bytes())]))
        .await;
    let (state, _, counts) = setup.outcome().await;
    let ids = setup
        .texts("select external_conversation_id from claude_archive.conversations order by 1")
        .await;
    let body = setup
        .texts("select distinct body from claude_archive.content_parts")
        .await;
    setup.finish().await;

    assert_eq!(state, "partial");
    assert_eq!(ids, some(&["c-1", "c-2"]));
    assert_eq!(count(&counts, "unreadable_records"), 2);
    assert_eq!(body, some(&["nul \u{fffd} here"]));
    assert_eq!(count(&counts, "replaced_characters"), 2);
}

#[tokio::test]
async fn an_archive_without_a_known_record_fails_and_claims_nothing() {
    let setup = Setup::new("claude-export-foreign").await;
    setup
        .import(&archive(&[("other.json", b"{\"hello\":1}")]))
        .await;
    let (state, status, _) = setup.outcome().await;
    setup.finish().await;
    assert_eq!((state.as_str(), status.as_str()), ("failed", "none"));
}

#[tokio::test]
async fn a_run_that_cannot_finish_yet_does_not_block_the_next_one() {
    let setup = Setup::new("claude-export-queue").await;
    for statement in [
        "create function claude_archive.refuse_one() returns trigger language plpgsql as $$
         begin
           if new.external_conversation_id = 'c-stuck' then
             raise exception 'not now' using errcode = '53100';
           end if;
           return new;
         end $$",
        "create trigger refuse_one before insert on claude_archive.conversations
         for each row execute function claude_archive.refuse_one()",
    ] {
        sqlx::query(statement)
            .execute(setup.db.database.pool())
            .await
            .expect("the fault is installed");
    }
    let one = |uuid: &str| {
        conversations(&json!([conversation(
            uuid,
            &json!([message("m-1", None, "human", &json!([text("hi")]))])
        )]))
    };
    receive(&setup.db, &setup.store, setup.account, &one("c-stuck")).await;
    receive(&setup.db, &setup.store, setup.account, &one("c-free")).await;
    let first = setup.worker.process_pending_once().await;
    let second = setup.worker.process_pending_once().await;
    let ids = setup
        .texts("select external_conversation_id from claude_archive.conversations")
        .await;
    let waiting = setup
        .number("select count(*) from claude_archive.import_runs where state = 'received'")
        .await;
    setup.finish().await;

    assert!(first.is_err(), "the fault is visible: {first:?}");
    assert!(matches!(second, Ok(1)), "{second:?}");
    assert_eq!(ids, some(&["c-free"]));
    assert_eq!(waiting, 1, "the stuck run is retried later, not failed");
}

#[tokio::test]
async fn facts_carry_the_prose_and_the_attachments_and_only_name_other_blocks() {
    let setup = Setup::new("claude-export-facts").await;
    let mut asked = message("m-1", None, "human", &json!([text("Read this")]));
    asked["attachments"] = json!([{"file_name": "soil.txt", "extracted_content": "Clay-body"}]);
    let answer = message(
        "m-2",
        Some("m-1"),
        "assistant",
        &json!([
            {"type": "thinking", "thinking": "hidden-thought"},
            {"type": "tool_use", "name": "web_search", "input": {"query": "private-query"}},
            {"type": "tool_result", "name": "web_search", "is_error": false,
             "content": [{"type": "text", "text": "long-output"}]},
            text("Clay is heavy.")
        ]),
    );
    setup
        .import(&conversations(&json!([conversation(
            "c-1",
            &json!([asked, answer])
        )])))
        .await;
    let envelopes: Vec<(String, Value)> = sqlx::query_as(
        "select event_type, envelope from claude_archive.outbox_events
         where event_type like 'ai_archive.%' order by occurred_at, event_id",
    )
    .fetch_all(setup.db.database.pool())
    .await
    .expect("the facts are readable");
    setup.finish().await;

    let types: Vec<&str> = envelopes.iter().map(|(kind, _)| kind.as_str()).collect();
    assert_eq!(
        types,
        [
            "ai_archive.archive.imported.v1",
            "ai_archive.conversation.added.v1"
        ]
    );
    let fact = envelopes
        .last()
        .map(|(_, envelope)| envelope.to_string())
        .expect("the conversation fact exists");
    assert!(fact.contains("Clay is heavy.") && fact.contains("web_search"));
    assert!(fact.contains("Clay-body"), "{fact}");
    for private in ["hidden-thought", "private-query", "long-output"] {
        assert!(!fact.contains(private), "{private} stays in the archive");
    }
}
