//! `POST /internal/library/restatements`: a source whose content did not change goes to Knowledge
//! again, and the rules that keep a source away from it still hold.
#![expect(
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]

#[allow(dead_code, reason = "this file uses a part of the shared setup")]
#[path = "../../../crates/claude-archive/tests/archive_series/mod.rs"]
mod archive_series;
#[allow(dead_code, reason = "this file uses a part of the shared setup")]
#[path = "../../../crates/claude-archive/tests/claude_export/mod.rs"]
mod claude_export;
#[allow(dead_code, reason = "this file uses a part of the shared setup")]
#[path = "../../../crates/claude-archive/tests/synthetic_import/mod.rs"]
mod synthetic_import;

use std::net::SocketAddr;

use archive_series::{MIDDLE, NEW, OLD, Setup, chats, talk};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::ConnectInfo;
use axum::http::{Method, Request};
use claude_export::{archive, bytes};
use ratatoskr_ai_archive_contracts::{
    AiConversationAdded, AiConversationUpdated, AiProjectAdded, AiProjectUpdated,
};
use ratatoskr_claude_archive::PlatformUsers;
use ratatoskr_claude_archive_service::{PlatformReceiptState, receipt_router};
use ratatoskr_event_envelope::EventEnvelope;
use serde_json::{Value, json};
use tower::ServiceExt as _;
use uuid::Uuid;

const ROUTE: &str = "/internal/library/restatements";
const LOOPBACK: &str = "127.0.0.1:40000";
const USER: Uuid = Uuid::from_u128(0x018f_1a2b_3c4d_7e6f_8a9b_0c1d_2e3f_4a5b);
const CONVERSATION: &str = "ai_archive_conversation";
const PROJECT: &str = "ai_archive_project";

/// The status, and the body or null when it is not JSON.
type Answer = (u16, Value);

/// An archive whose account belongs to [`USER`].
async fn setup(label: &str) -> Setup {
    let mut setup = Setup::new(label).await;
    setup.users = PlatformUsers::new(&[(USER, setup.account)]);
    setup
}

fn route(setup: &Setup, accounts: &[(Uuid, Uuid)], max_event_bytes: usize) -> Router {
    receipt_router(PlatformReceiptState::new(
        setup.db.database.clone(),
        setup.store.clone(),
        accounts,
        1024,
        max_event_bytes,
    ))
}

fn owned(setup: &Setup) -> Router {
    route(setup, &[(USER, setup.account)], setup.max_event_bytes)
}

async fn send(
    router: &Router,
    method: Method,
    uri: &str,
    peer: Option<&str>,
    body: &str,
) -> Answer {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_owned()))
        .expect("the request builds");
    if let Some(peer) = peer {
        let peer: SocketAddr = peer.parse().expect("a literal address");
        request.extensions_mut().insert(ConnectInfo(peer));
    }
    let response = router.clone().oneshot(request).await.expect("an answer");
    let status = response.status().as_u16();
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("the body reads");
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

fn body(owner: Uuid, family: &str, source_id: Uuid) -> String {
    json!({"owner": owner, "family": family, "source_id": source_id}).to_string()
}

async fn restate(router: &Router, owner: Uuid, family: &str, source_id: Uuid) -> Answer {
    let body = body(owner, family, source_id);
    send(router, Method::POST, ROUTE, Some(LOOPBACK), &body).await
}

fn state(name: &str) -> Answer {
    (200, json!({"state": name}))
}

fn assert_refused((status, body): &Answer, expected: u16, code: &str) {
    assert_eq!(*status, expected, "{body}");
    assert_eq!(body["code"], code, "{body}");
}

/// Every queued fact about `source_id`, the tombstones left out, oldest first.
async fn facts(setup: &Setup, source_id: Uuid) -> Vec<EventEnvelope> {
    let rows: Vec<Value> = sqlx::query_scalar(
        "select envelope from claude_archive.outbox_events
         where aggregate_id like '%:' || $1 and aggregate_type in ('conversation', 'project')
         order by occurred_at, event_id",
    )
    .bind(source_id.to_string())
    .fetch_all(setup.db.database.pool())
    .await
    .expect("the outbox is readable");
    rows.iter()
        .map(|row| EventEnvelope::from_json(row.to_string().as_bytes()).expect("an envelope"))
        .collect()
}

async fn queued(setup: &Setup) -> i64 {
    sqlx::query_scalar("select count(*) from claude_archive.outbox_events")
        .fetch_one(setup.db.database.pool())
        .await
        .expect("the outbox is readable")
}

async fn conversation(setup: &Setup) -> Uuid {
    sqlx::query_scalar("select conversation_id from claude_archive.conversations")
        .fetch_one(setup.db.database.pool())
        .await
        .expect("one conversation is stored")
}

/// The rows that hold content, which a restatement leaves as they are.
async fn stored(setup: &Setup) -> Vec<String> {
    setup
        .texts(
            "select to_jsonb(c)::text from claude_archive.conversations c
             union all select to_jsonb(p)::text from claude_archive.projects p
             union all select to_jsonb(m)::text from claude_archive.messages m
             union all select to_jsonb(o)::text from claude_archive.export_observations o
             union all select to_jsonb(s)::text from claude_archive.announced_subjects s
             order by 1",
        )
        .await
}

fn assert_new_events(facts: &[EventEnvelope]) {
    for pair in facts.windows(2) {
        assert!(pair[0].event_id < pair[1].event_id, "each event id is new");
        assert!(pair[0].occurred_at < pair[1].occurred_at);
        assert_eq!(pair[0].aggregate_id, pair[1].aggregate_id);
        assert_eq!(pair[0].tenant_id, pair[1].tenant_id);
    }
}

fn one_talk(title: &str, clock: &str, line: &str) -> Vec<u8> {
    chats(&[talk("c-1", title, clock, &[("m-1", line)])])
}

#[tokio::test]
async fn an_unchanged_project_and_an_unchanged_conversation_are_stated_again_each_time() {
    let setup = setup("restated-each-time").await;
    let project = archive_series::project("Garden", OLD, &[]);
    let talk = talk("c-1", "Soil", OLD, &[("m-1", "An invented line")]);
    let both = archive(&[
        ("projects.json", &bytes(&json!([project]))),
        ("conversations.json", &bytes(&json!([talk]))),
    ]);
    setup.import(&both).await;
    let router = owned(&setup);
    let before = stored(&setup).await;
    let rows = queued(&setup).await;

    let source = conversation(&setup).await;
    for _ in 0..2 {
        let answer = restate(&router, USER, CONVERSATION, source).await;
        assert_eq!(answer, state("stated"));
    }
    let stated = facts(&setup, source).await;
    assert_eq!(stated.len(), 3);
    assert_new_events(&stated);
    let ordinary: AiConversationAdded = stated[0].payload_as().expect("the ordinary fact");
    for fact in &stated[1..] {
        let again: AiConversationUpdated = fact.payload_as().expect("the restated fact");
        assert_eq!(again.conversation, ordinary.conversation);
        assert_eq!(again.import_provenance, ordinary.import_provenance);
    }

    let source: Uuid = sqlx::query_scalar("select project_id from claude_archive.projects")
        .fetch_one(setup.db.database.pool())
        .await
        .expect("one project is stored");
    for _ in 0..2 {
        let answer = restate(&router, USER, PROJECT, source).await;
        assert_eq!(answer, state("stated"));
    }
    let stated = facts(&setup, source).await;
    assert_eq!(stated.len(), 3);
    assert_new_events(&stated);
    let ordinary: AiProjectAdded = stated[0].payload_as().expect("the ordinary fact");
    for fact in &stated[1..] {
        let again: AiProjectUpdated = fact.payload_as().expect("the restated fact");
        assert_eq!(again.project, ordinary.project);
        assert_eq!(again.content_digest, ordinary.content_digest);
        assert_eq!(again.import_provenance, ordinary.import_provenance);
    }

    // Only the named source goes out, and nothing else changes.
    assert_eq!(queued(&setup).await, rows + 4);
    assert_eq!(stored(&setup).await, before);
    setup.finish().await;
}

#[tokio::test]
async fn the_present_content_is_stated_and_a_later_import_still_sees_what_is_news() {
    let setup = setup("restated-present").await;
    setup.import(&one_talk("Soil", OLD, "A line")).await;
    setup
        .import(&one_talk("Soil", MIDDLE, "A newer line"))
        .await;
    let source = conversation(&setup).await;
    let answer = restate(&owned(&setup), USER, CONVERSATION, source).await;
    assert_eq!(answer, state("stated"));
    let stated = facts(&setup, source).await;
    assert_eq!(stated.len(), 3);
    // The payload is that of the ordinary update, which stays beside it.
    let newer: AiConversationUpdated = stated[1].payload_as().expect("the ordinary fact");
    let again: AiConversationUpdated = stated[2].payload_as().expect("the restated fact");
    assert_eq!(again, newer);

    // The same content in another archive is no news, and other content is.
    let same = talk("c-1", "Soil", MIDDLE, &[("m-1", "A newer line")]);
    let beside = talk("c-2", "Seeds", MIDDLE, &[("m-2", "Beside it")]);
    setup.import(&chats(&[same, beside])).await;
    assert_eq!(facts(&setup, source).await.len(), 3);
    setup
        .import(&one_talk("Soil", NEW, "The newest line"))
        .await;
    assert_eq!(facts(&setup, source).await.len(), 4);
    setup.finish().await;
}

#[tokio::test]
async fn unknown_foreign_and_deleted_sources_look_the_same() {
    let setup = setup("restated-not-found").await;
    let export = one_talk("Soil", OLD, "An invented line");
    setup.import(&export).await;
    let source = conversation(&setup).await;
    let stranger = Uuid::now_v7();
    let other = synthetic_import::account(&setup.db).await;
    let accounts = [(USER, setup.account), (stranger, other)];
    let router = route(&setup, &accounts, setup.max_event_bytes);

    let unknown = restate(&router, USER, CONVERSATION, Uuid::now_v7()).await;
    assert_refused(&unknown, 404, "claude.library.source_not_found");
    // Of another user, of a user without a mapping, and of the other family.
    for (owner, family) in [
        (stranger, CONVERSATION),
        (Uuid::now_v7(), CONVERSATION),
        (USER, PROJECT),
    ] {
        assert_eq!(restate(&router, owner, family, source).await, unknown);
    }
    assert_eq!(facts(&setup, source).await.len(), 1);

    let answer = restate(&router, USER, CONVERSATION, source).await;
    assert_eq!(answer, state("stated"));
    setup.delete(&export).await;
    let deleted = restate(&router, USER, CONVERSATION, source).await;
    assert_eq!(deleted, unknown);
    // The deletion took the restated fact with the ordinary one.
    let left = setup
        .texts(
            "select event_type from claude_archive.outbox_events
             where envelope::text like '%An invented line%'",
        )
        .await;
    assert_eq!(left, [] as [String; 0]);
    setup.finish().await;
}

#[tokio::test]
async fn a_deletion_asks_edge_to_erase_every_copy_of_a_restated_source() {
    let setup = setup("restated-erased").await;
    let export = one_talk("Soil", OLD, "An invented line");
    setup.import(&export).await;
    let source = conversation(&setup).await;
    for _ in 0..2 {
        let answer = restate(&owned(&setup), USER, CONVERSATION, source).await;
        assert_eq!(answer, state("stated"));
    }
    sqlx::query(
        "update claude_archive.outbox_events row
         set published_at = now(), published_stream_seqs = array[place.number]
         from (select event_id, 100 + row_number() over (order by occurred_at, event_id) as number
               from claude_archive.outbox_events where aggregate_type = 'conversation') place
         where place.event_id = row.event_id",
    )
    .execute(setup.db.database.pool())
    .await
    .expect("the facts are published");
    setup.delete(&export).await;
    let erased = setup
        .texts(
            "select sequence from claude_archive.outbox_events,
                 jsonb_array_elements_text(envelope #> '{payload,stream_sequences}') sequence
             where event_type = 'platform.stream_erasure.requested.v1' order by sequence",
        )
        .await;
    assert_eq!(erased, ["101", "102", "103"]);
    setup.finish().await;
}

#[tokio::test]
async fn a_source_whose_first_archive_was_deleted_names_the_one_that_still_has_it() {
    let setup = setup("restated-retained").await;
    let first = one_talk("Soil", OLD, "An invented line");
    let same = talk("c-1", "Soil", OLD, &[("m-1", "An invented line")]);
    let beside = talk("c-2", "Seeds", OLD, &[("m-2", "Beside it")]);
    let later = chats(&[same, beside]);
    setup.import(&first).await;
    let source = conversation(&setup).await;
    setup.import(&later).await;
    let (_, kept) = setup.export_of(&later).await;
    setup.delete(&first).await;

    let answer = restate(&owned(&setup), USER, CONVERSATION, source).await;
    assert_eq!(answer, state("stated"));

    let stated = facts(&setup, source).await.pop().expect("a fact");
    let again: AiConversationUpdated = stated.payload_as().expect("the restated fact");
    assert_eq!(again.import_provenance.ai_archive_id.0, kept);
    let imported_at = setup
        .texts(
            "select envelope #>> '{payload,imported_at}' from claude_archive.outbox_events
             where event_type = 'ai_archive.archive.imported.v1'",
        )
        .await;
    let named = serde_json::to_value(again.import_provenance.imported_at).expect("an instant");
    assert_eq!(json!(imported_at), json!([named]));
    setup.finish().await;
}

#[tokio::test]
async fn a_source_that_was_not_announced_to_this_user_is_unavailable() {
    // The account had no mapping when the archive arrived, so nothing of it was announced.
    let mut unmapped = setup("restated-unmapped").await;
    unmapped.users = PlatformUsers::new(&[]);
    unmapped.import(&one_talk("Soil", OLD, "A line")).await;
    let source = conversation(&unmapped).await;
    let answer = restate(&owned(&unmapped), USER, CONVERSATION, source).await;
    assert_eq!(answer, state("unavailable"));
    assert_eq!(facts(&unmapped, source).await.len(), 0);
    unmapped.finish().await;

    // The mapping changed after the announcement: the facts belong to the earlier user.
    let setup = setup("restated-successor").await;
    setup.import(&one_talk("Soil", OLD, "A line")).await;
    let source = conversation(&setup).await;
    let successor = Uuid::now_v7();
    let router = route(&setup, &[(successor, setup.account)], setup.max_event_bytes);
    let answer = restate(&router, successor, CONVERSATION, source).await;
    assert_eq!(answer, state("unavailable"));
    assert_eq!(facts(&setup, source).await.len(), 1);
    setup.finish().await;
}

#[tokio::test]
async fn a_fact_over_the_event_limit_is_unavailable() {
    let setup = setup("restated-too-large").await;
    setup
        .import(&one_talk("Soil", OLD, "An invented line"))
        .await;
    let source = conversation(&setup).await;
    // Below the text of the conversation alone, and between that text and the whole fact.
    for limit in [8, 256] {
        let router = route(&setup, &[(USER, setup.account)], limit);
        let answer = restate(&router, USER, CONVERSATION, source).await;
        assert_eq!(answer, state("unavailable"));
    }
    assert_eq!(facts(&setup, source).await.len(), 1);
    setup.finish().await;
}

#[tokio::test]
async fn a_wrong_body_is_refused_and_other_peers_see_no_route() {
    let setup = setup("restated-peers").await;
    setup.import(&one_talk("Soil", OLD, "A line")).await;
    let source = conversation(&setup).await;
    let router = owned(&setup);
    let good = body(USER, CONVERSATION, source);
    let mut extra: Value = serde_json::from_str(&good).expect("the body is JSON");
    extra["note"] = json!("x");
    for wrong in [
        String::new(),
        "{".to_owned(),
        json!({"owner": USER, "family": CONVERSATION}).to_string(),
        body(USER, "repository", source),
        json!({"owner": USER, "family": CONVERSATION, "source_id": "c-1"}).to_string(),
        extra.to_string(),
    ] {
        let answer = send(&router, Method::POST, ROUTE, Some(LOOPBACK), &wrong).await;
        assert_refused(&answer, 400, "claude.library.invalid_request");
    }
    let method = send(&router, Method::GET, ROUTE, Some(LOOPBACK), "").await;
    assert_refused(&method, 405, "claude.request.method_not_allowed");

    let nowhere = "/internal/nothing";
    let unknown = send(&router, Method::POST, nowhere, Some(LOOPBACK), &good).await;
    assert_eq!(unknown, (404, Value::Null));
    for peer in [Some("192.0.2.7:40000"), Some("[2001:db8::7]:40000"), None] {
        for method in [Method::POST, Method::GET] {
            let answer = send(&router, method, ROUTE, peer, &good).await;
            assert_eq!(answer, unknown);
        }
    }
    assert_eq!(facts(&setup, source).await.len(), 1);

    let mapped = Some("[::ffff:127.0.0.1]:1");
    let answer = send(&router, Method::POST, ROUTE, mapped, &good).await;
    assert_eq!(answer, state("stated"));
    setup.finish().await;
}

#[tokio::test]
async fn a_busy_or_failed_database_asks_for_another_try() {
    let setup = setup("restated-busy").await;
    setup.import(&one_talk("Soil", OLD, "A line")).await;
    let source = conversation(&setup).await;
    let router = owned(&setup);

    // An import or a deletion holds the lock of the account.
    let pool = setup.db.database.pool();
    let mut busy = pool.begin().await.expect("a transaction");
    sqlx::query("select pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(setup.account.to_string())
        .execute(&mut *busy)
        .await
        .expect("the lock is free");
    let refused = restate(&router, USER, CONVERSATION, source).await;
    assert_refused(&refused, 503, "claude.archive.unavailable");
    assert_eq!(refused.1["retryable"], true);
    busy.rollback().await.expect("the lock is given back");
    assert_eq!(facts(&setup, source).await.len(), 1);

    pool.close().await;
    let refused = restate(&router, USER, CONVERSATION, source).await;
    assert_refused(&refused, 503, "claude.archive.unavailable");
    setup.finish().await;
}
