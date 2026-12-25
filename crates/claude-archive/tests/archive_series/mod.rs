//! Archives of one account that are imported, read again and deleted in any order, for the tests of
//! which content is current. Every id, name and text is invented.

#![expect(
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

use std::sync::Arc;

use crate::claude_export::{archive, bytes, conversation, message, text};
use crate::synthetic_import::{account, limits, receive_for, worker};
use ratatoskr_claude_archive::blob_store::scratch::{remove, temp_root};
use ratatoskr_claude_archive::privacy_deletion::{
    PrivacyDeletionExecutor, PrivacyDeletionPlanner, RawExportDeletionPlanRequest,
    ResolvedDeletionBlob,
};
use ratatoskr_claude_archive::reparse::ReparseEngine;
use ratatoskr_claude_archive::test_support::{TestDatabase, sha256_hex};
use ratatoskr_claude_archive::{
    AcquisitionMode, BlobStore, ContentPart, Conversation, Message, ParsedExport, ParserCapability,
    ParserDescriptor, ParserExecutionError, ParserExecutionInput, ParserExecutor, ParserIdentity,
    ParserRegistry, ParserStamp, PlatformUsers,
};
use serde_json::{Value, json};
use uuid::Uuid;

pub(crate) const OLD: &str = "2026-11-02T08:00:00Z";
pub(crate) const MIDDLE: &str = "2026-11-03T08:00:00Z";
pub(crate) const NEW: &str = "2026-11-04T08:00:00Z";

pub(crate) struct Setup {
    pub(crate) db: TestDatabase,
    pub(crate) store: BlobStore,
    pub(crate) root: std::path::PathBuf,
    pub(crate) account: Uuid,
    pub(crate) users: PlatformUsers,
}

impl Setup {
    pub(crate) async fn new(label: &str) -> Self {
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
    pub(crate) async fn import(&self, archive: &[u8]) -> String {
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

    pub(crate) async fn texts(&self, query: &'static str) -> Vec<String> {
        sqlx::query_scalar(query)
            .fetch_all(self.db.database.pool())
            .await
            .expect("the rows are readable")
    }

    /// The titles of the conversations, in the order of their provider ids.
    pub(crate) async fn titles(&self) -> Vec<String> {
        self.texts(
            "select title from claude_archive.conversations order by external_conversation_id",
        )
        .await
    }

    /// Each message as `id<parent: text`.
    pub(crate) async fn messages(&self) -> Vec<String> {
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
    pub(crate) async fn facts(&self) -> Vec<String> {
        self.texts(
            "select event_type || ' ' || coalesce(envelope #>> '{payload,conversation,title}',
                    envelope #>> '{payload,project,title}', '')
             from claude_archive.outbox_events
             where aggregate_type in ('conversation', 'project', 'artifact')
             order by occurred_at, event_id",
        )
        .await
    }

    pub(crate) async fn export_of(&self, archive: &[u8]) -> (Uuid, Uuid) {
        sqlx::query_as(
            "select export_id, ai_archive_id from claude_archive.exports
             where encode(archive_hash, 'hex') = $1",
        )
        .bind(sha256_hex(archive))
        .fetch_one(self.db.database.pool())
        .await
        .expect("the export is recorded")
    }

    pub(crate) async fn delete(&self, archive: &[u8]) {
        let request = self.plan(archive).await;
        self.execute(request).await;
    }

    pub(crate) async fn plan(&self, archive: &[u8]) -> Uuid {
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
        request
    }

    pub(crate) async fn execute(&self, request: Uuid) {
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
    pub(crate) async fn reparse(&self, archive: &[u8], clock: Option<&'static str>) {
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

    pub(crate) async fn finish(self) {
        remove(&self.root);
        self.db.cleanup().await.expect("cleanup succeeds");
    }
}

/// A newer parser that reads another title and other texts, and `clock` when it is set.
#[derive(Debug)]
struct Marking {
    clock: Option<&'static str>,
    stamp: ParserStamp,
}

impl Marking {
    fn messages(&self, record: &Value) -> Vec<Message> {
        let texts = |message: &Value| -> Vec<ContentPart> {
            message["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|part| part["text"].as_str())
                .map(|text| ContentPart::Text {
                    text: format!("{text} again"),
                    parser: self.stamp.clone(),
                    unknown_fields: Vec::new(),
                })
                .collect()
        };
        record["chat_messages"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|message| Message {
                external_id: message["uuid"].as_str().unwrap_or_default().to_owned(),
                parent_external_id: message["parent_message_uuid"].as_str().map(str::to_owned),
                role: "user".to_owned(),
                model: None,
                created_at: message["created_at"].as_str().map(str::to_owned),
                content: texts(message),
                parser: self.stamp.clone(),
                unknown_fields: Vec::new(),
            })
            .collect()
    }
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
                    messages: self.messages(record),
                    parser: self.stamp.clone(),
                    unknown_fields: Vec::new(),
                })
                .collect(),
            ..ParsedExport::default()
        })
    }
}

/// The conversation `id` as it was at `clock`, with the title `title` and one line of messages.
pub(crate) fn talk(id: &str, title: &str, clock: &str, lines: &[(&str, &str)]) -> Value {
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

pub(crate) fn chats(records: &[Value]) -> Vec<u8> {
    archive(&[("conversations.json", &bytes(&json!(records)))])
}

pub(crate) fn project(title: &str, clock: &str, docs: &[(&str, &str)]) -> Value {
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

pub(crate) fn projects(record: &Value) -> Vec<u8> {
    archive(&[("projects.json", &bytes(&json!([record])))])
}
