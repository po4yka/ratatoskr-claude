//! A conversation fact carries the text of the attachments (`docs/specs/claude-knowledge-events.md`).

#![expect(
    clippy::expect_used,
    reason = "integration-test scaffolding: a failed setup step must fail the test loudly"
)]
#[allow(
    dead_code,
    reason = "the shared setup also has helpers this file does not use"
)]
mod archive_series;
#[allow(
    dead_code,
    reason = "the shared fixtures also build records this file does not use"
)]
mod claude_export;
#[allow(
    dead_code,
    reason = "the shared setup also builds the older synthetic export"
)]
mod synthetic_import;

use std::fmt::Write as _;

use archive_series::Setup;
use claude_export::{conversation, conversations, message, text};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

/// The smallest limit that the configuration accepts.
const LIMIT: usize = 65_536;
/// The longest text that a part of a fact can hold.
const PART: usize = 65_536;

/// `length` characters that no compression makes much smaller.
fn noise(seed: &str, length: usize) -> String {
    let mut text = String::new();
    let mut block = Sha256::digest(seed);
    while text.len() < length {
        for byte in &block {
            write!(text, "{byte:02x}").expect("a String takes text");
        }
        block = Sha256::digest(block);
    }
    text.truncate(length);
    text
}

fn file(name: &str, content: &str) -> Value {
    json!({"file_name": name, "file_size": content.len(), "file_type": "text/plain",
           "extracted_content": content})
}

/// A conversation of one question with these attachments.
fn asked(own: &str, attachments: &Value) -> Value {
    let mut question = message("message-1", None, "human", &json!([text(own)]));
    question
        .as_object_mut()
        .expect("a message is an object")
        .insert("attachments".to_owned(), attachments.clone());
    conversation("conversation-1", &json!([question]))
}

/// Imports `archive` and returns the status and the warnings of its operation.
async fn import(setup: &Setup, archive: &[u8]) -> (String, Vec<String>) {
    let operation = Uuid::now_v7();
    synthetic_import::receive_for(&setup.db, &setup.store, setup.account, archive, operation).await;
    let worker = synthetic_import::worker(&setup.db, &setup.store, setup.users.clone())
        .with_max_event_bytes(setup.max_event_bytes);
    while worker.process_pending_once().await.expect("the pass runs") > 0 {}
    let report: Value = sqlx::query_scalar(
        "select envelope -> 'payload' from claude_archive.outbox_events
         where aggregate_type = 'operation' and aggregate_id = $1",
    )
    .bind(operation.to_string())
    .fetch_one(setup.db.database.pool())
    .await
    .expect("the operation has a result");
    let codes = report
        .get("warnings")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|warning| warning.get("code")?.as_str().map(str::to_owned))
        .collect();
    let status = report
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or_default();
    (status.to_owned(), codes)
}

/// The envelopes of the conversation facts, in the order of publication.
async fn envelopes(setup: &Setup) -> Vec<Value> {
    sqlx::query_scalar(
        "select envelope from claude_archive.outbox_events
         where aggregate_type = 'conversation' order by occurred_at, event_id",
    )
    .fetch_all(setup.db.database.pool())
    .await
    .expect("the facts are readable")
}

/// The parts of the first message of a fact.
fn parts(envelope: &Value) -> Vec<Value> {
    envelope
        .pointer("/payload/conversation/messages/0/parts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

/// Each part as its kind, its first line and its size.
fn outline(envelope: &Value) -> Vec<String> {
    parts(envelope)
        .iter()
        .map(|part| {
            let field = |name: &str| part.get(name).and_then(Value::as_str);
            match field("text") {
                Some(text) => format!("text {}", text.lines().next().unwrap_or_default()),
                None => format!(
                    "{} {}",
                    field("part_kind").unwrap_or_default(),
                    field("source_kind").unwrap_or_default()
                ),
            }
        })
        .collect()
}

#[tokio::test]
async fn the_text_of_an_attachment_follows_the_text_of_its_message() {
    let setup = Setup::new("attachment-text").await;
    let answer = json!([
        {"type": "thinking", "thinking": "SECRET-THOUGHT"},
        {"type": "tool_use", "id": "call-1", "name": "search", "input": {"query": "SECRET-INPUT"}},
        {"type": "tool_result", "tool_use_id": "call-1", "content": [text("SECRET-OUTPUT")]},
        text("Drain it.")
    ]);
    let mut record = asked(
        "What about this soil?",
        &json!([
            file("soil\nreport.pdf", "Clay\u{c}Sand"),
            {"file_name": "photo.png", "file_size": 9},
            file("empty.txt", ""),
            {"extracted_content": "No name"}
        ]),
    );
    record
        .pointer_mut("/chat_messages")
        .and_then(Value::as_array_mut)
        .expect("the messages are a list")
        .push(message(
            "message-2",
            Some("message-1"),
            "assistant",
            &answer,
        ));
    let outcome = import(&setup, &conversations(&json!([record]))).await;
    let facts = envelopes(&setup).await;
    setup.finish().await;

    let fact = facts.first().expect("the conversation is announced");
    let question = parts(fact);
    let texts: Vec<Option<&str>> = question
        .iter()
        .map(|part| part.get("text").and_then(Value::as_str))
        .collect();
    assert_eq!(
        texts,
        [
            Some("What about this soil?"),
            Some("Attachment: soil report.pdf\nClay Sand"),
            None,
            None,
            Some("Attachment without a name\nNo name")
        ]
    );
    for index in [2, 3] {
        let part = question.get(index);
        let kind = part.and_then(|part| part.get("part_kind")?.as_str());
        assert_eq!(kind, Some("withheld_part"));
    }
    assert!(!fact.to_string().contains("SECRET"), "{fact}");
    assert_eq!(outcome, ("succeeded".to_owned(), Vec::new()));
}

#[tokio::test]
async fn a_long_attachment_is_cut_at_a_character_and_the_rest_is_named() {
    let setup = Setup::new("attachment-cut").await;
    // Three bytes at a time, so the limit falls inside a character.
    let long: String = noise("long", 30_000)
        .chars()
        .flat_map(|character| [character, 'é'])
        .collect();
    let record = asked("Read it.", &json!([file("long.txt", &long)]));
    let outcome = import(&setup, &conversations(&json!([record]))).await;
    let facts = envelopes(&setup).await;
    setup.finish().await;

    let parts = facts.first().map_or_default(parts);
    let carried = parts
        .get(1)
        .and_then(|part| part.get("text")?.as_str())
        .and_then(|text| text.strip_prefix("Attachment: long.txt\n"))
        .expect("the attachment has a part");
    assert!(long.starts_with(carried));
    let header = "Attachment: long.txt\n".len();
    assert!((PART - 2..=PART).contains(&(header + carried.len())));
    assert_eq!(
        parts.get(2),
        Some(
            &json!({"part_kind": "withheld_part", "source_kind": "attachment",
                     "byte_size": long.len() - carried.len()})
        )
    );
    assert_eq!(parts.len(), 3);
    assert_eq!(
        outcome,
        (
            "succeeded".to_owned(),
            vec!["ai_archive.attachments.too_large".to_owned()]
        )
    );
}

#[tokio::test]
async fn the_largest_attachments_leave_a_fact_that_is_too_large() {
    let mut setup = Setup::new("attachment-fit").await;
    setup.max_event_bytes = LIMIT;
    let record = asked(
        "Compare them.",
        &json!([
            file("small.txt", &noise("small", 9_000)),
            file("large.txt", &noise("large", 40_000)),
            file("first.txt", &noise("first", 25_000)),
            file("second.txt", &noise("second", 25_000)),
            file("third.txt", &noise("third", 25_000))
        ]),
    );
    let archive = conversations(&json!([record]));
    let outcome = import(&setup, &archive).await;
    // The same conversation in another archive says nothing new.
    let other = conversations(&json!([record, conversation("conversation-2", &json!([]))]));
    import(&setup, &other).await;
    let facts = envelopes(&setup).await;
    setup.finish().await;

    let same: Vec<&Value> = facts
        .iter()
        .filter(|fact| fact.to_string().contains("Compare them."))
        .collect();
    let [fact] = same.as_slice() else {
        panic!("one fact of the conversation, not {}", same.len());
    };
    assert_eq!(
        outline(fact),
        [
            "text Compare them.",
            "text Attachment: small.txt",
            "withheld_part attachment",
            "text Attachment: first.txt",
            "text Attachment: second.txt",
            "withheld_part attachment",
        ]
    );
    assert!(fact.to_string().len() <= LIMIT);
    assert_eq!(
        outcome,
        (
            "succeeded".to_owned(),
            vec!["ai_archive.attachments.too_large".to_owned()]
        )
    );
}

#[tokio::test]
async fn a_conversation_whose_own_text_fits_is_never_lost_to_an_attachment() {
    let mut setup = Setup::new("attachment-own").await;
    setup.max_event_bytes = LIMIT;
    // The own text leaves no room for an attachment, and quotes double in JSON.
    let own = noise("own", 63_000);
    let quotes: String = noise("quotes", 10_000)
        .chars()
        .flat_map(|character| [character, '"'])
        .collect();
    let mut second = asked("Quote it.", &json!(vec![file("quotes.txt", &quotes); 3]));
    if let Some(object) = second.as_object_mut() {
        object.insert("uuid".to_owned(), json!("conversation-2"));
    }
    let records = json!([asked(&own, &json!([file("note.txt", "Clay")])), second]);
    let outcome = import(&setup, &conversations(&records)).await;
    let facts = envelopes(&setup).await;
    setup.finish().await;

    assert_eq!(facts.len(), 2, "both conversations are announced");
    assert!(facts.iter().all(|fact| fact.to_string().len() <= LIMIT));
    let kinds: Vec<usize> = facts
        .iter()
        .map(|fact| {
            outline(fact)
                .iter()
                .filter(|part| part.starts_with("withheld"))
                .count()
        })
        .collect();
    // Two quoted texts take 60 000 bytes, so one of the three goes.
    assert_eq!(kinds, [1, 1]);
    assert_eq!(outcome.1, ["ai_archive.attachments.too_large"]);
}

#[tokio::test]
async fn a_deletion_announces_a_survivor_with_the_same_text() {
    let mut setup = Setup::new("attachment-survivor").await;
    setup.max_event_bytes = LIMIT;
    let record = asked(
        "Compare them.",
        &json!([
            file("small.txt", &noise("small", 9_000)),
            file("other.txt", &noise("other", 30_000)),
            file("long.txt", &noise("long", 70_000))
        ]),
    );
    let first = conversations(&json!([record]));
    let second = conversations(&json!([record, conversation("conversation-2", &json!([]))]));
    import(&setup, &first).await;
    let before = envelopes(&setup).await;
    import(&setup, &second).await;
    setup.delete(&first).await;
    let after = envelopes(&setup).await;
    setup.finish().await;

    let conversation = |facts: &[Value]| {
        facts
            .iter()
            .rfind(|fact| fact.to_string().contains("Compare them."))
            .and_then(|fact| fact.pointer("/payload/conversation").cloned())
    };
    let announced = conversation(&before).expect("the conversation was announced");
    assert!(announced.to_string().contains("Attachment: other.txt"));
    assert!(!announced.to_string().contains("Attachment: long.txt"));
    assert_eq!(conversation(&after), Some(announced));
}
