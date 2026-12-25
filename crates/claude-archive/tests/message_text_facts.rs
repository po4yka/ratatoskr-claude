//! A conversation fact carries the whole text of every message, also a text that one part of the
//! contract cannot hold (`docs/specs/claude-knowledge-events.md`).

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

use archive_series::Setup;
use claude_export::{conversation, conversations, message, text};
use serde_json::{Value, json};

/// The longest text that a part of a fact can hold.
const PART: usize = 65_536;

/// A conversation of one message with these texts.
fn said(texts: &[&str]) -> Value {
    let blocks: Vec<Value> = texts.iter().map(|block| text(block)).collect();
    let said = message("message-1", None, "human", &json!(blocks));
    conversation("conversation-1", &json!([said]))
}

/// `count` different words with a space after each. The archive inspection refuses a text that
/// compresses too well.
fn words(count: usize) -> String {
    (0..count).fold(String::new(), |text, number| {
        text + "wörd" + &number.to_string() + if number % 9 == 0 { "\n" } else { " " }
    })
}

/// The facts of the first conversation, in the order of publication.
async fn facts(setup: &Setup) -> Vec<Value> {
    sqlx::query_scalar(
        "select envelope from claude_archive.outbox_events
         where aggregate_type = 'conversation'
           and envelope #>> '{payload,conversation,external_conversation_id}' = 'conversation-1'
         order by occurred_at, event_id",
    )
    .fetch_all(setup.db.database.pool())
    .await
    .expect("the facts are readable")
}

fn parts(fact: &Value) -> Vec<Value> {
    fact.pointer("/payload/conversation/messages/0/parts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

/// The texts of the `text` parts of the only fact.
fn texts(facts: &[Value]) -> Vec<String> {
    assert_eq!(facts.len(), 1, "the conversation is announced once");
    facts
        .iter()
        .flat_map(parts)
        .filter(|part| part.get("part_kind") == Some(&json!("text")))
        .filter_map(|part| part.get("text")?.as_str().map(str::to_owned))
        .collect()
}

#[tokio::test]
async fn a_control_character_does_not_cost_the_text_of_its_message() {
    let setup = Setup::new("text-control").await;
    let log = "\u{1b}[31mpump\u{1b}[0m failed\r\n\tretry\u{7f}é";
    setup
        .import(&conversations(&json!([said(&[log, "", "What now?"])])))
        .await;
    let facts = facts(&setup).await;
    let archived = setup.messages().await;
    setup.finish().await;

    assert_eq!(
        texts(&facts),
        [" [31mpump [0m failed\r\n\tretry é", "What now?"]
    );
    // An empty text has no form in the contract.
    let empty = facts.first().map_or_default(parts);
    assert_eq!(
        empty.get(1),
        Some(&json!({"part_kind": "unrepresentable_part", "source_kind": "text", "text": ""}))
    );
    assert!(
        archived.concat().contains(log),
        "the archive keeps the text"
    );
}

#[tokio::test]
async fn a_long_text_goes_out_in_parts_that_split_no_word() {
    let setup = Setup::new("text-words").await;
    let long = words(30_000);
    setup.import(&conversations(&json!([said(&[&long])]))).await;
    let facts = facts(&setup).await;
    setup.finish().await;

    let texts = texts(&facts);
    assert_eq!(texts.concat(), long, "nothing is lost and the order stays");
    assert_eq!(texts.len(), long.len().div_ceil(PART));
    assert!(texts.iter().all(|text| text.len() <= PART));
    assert!(texts.iter().all(|text| text.ends_with([' ', '\n'])));
}

#[tokio::test]
async fn a_long_text_without_spaces_is_cut_at_a_character() {
    let setup = Setup::new("text-character").await;
    // The limit falls inside the second byte of a character.
    let digits = words(6_000);
    let long: String = "aa"
        .chars()
        .chain(
            digits
                .chars()
                .filter(char::is_ascii_digit)
                .flat_map(|digit| [digit, 'é']),
        )
        .collect();
    setup.import(&conversations(&json!([said(&[&long])]))).await;
    let facts = facts(&setup).await;
    setup.finish().await;

    let texts = texts(&facts);
    assert_eq!(texts.concat(), long);
    let sizes: Vec<usize> = texts.iter().map(String::len).collect();
    assert_eq!(sizes, [PART - 1, long.len() - (PART - 1)]);
}

#[tokio::test]
async fn attachments_make_room_for_a_long_text() {
    let mut setup = Setup::new("text-fit").await;
    setup.max_event_bytes = 120_000;
    let own = words(8_000);
    let mut record = said(&[&own]);
    let file = |name: &str, count| json!({"file_name": name, "extracted_content": words(count)});
    record
        .pointer_mut("/chat_messages/0")
        .and_then(Value::as_object_mut)
        .expect("the message is an object")
        .insert(
            "attachments".to_owned(),
            json!([file("large.txt", 4_000), file("small.txt", 500)]),
        );
    setup.import(&conversations(&json!([record]))).await;
    let facts = facts(&setup).await;
    setup.finish().await;

    let texts = texts(&facts);
    let (last, first) = texts.split_last().expect("the message has parts");
    assert_eq!(first.concat(), own);
    assert!(last.starts_with("Attachment: small.txt\n"));
    let kinds: Vec<Value> = facts
        .iter()
        .flat_map(parts)
        .filter_map(|part| part.get("part_kind").cloned())
        .collect();
    assert_eq!(kinds, ["text", "text", "withheld_part", "text"]);
    assert!(facts.iter().all(|fact| fact.to_string().len() <= 120_000));
}

#[tokio::test]
async fn a_conversation_that_was_announced_without_its_text_is_announced_once_more() {
    let setup = Setup::new("text-again").await;
    let record = said(&["pump\u{1b} failed"]);
    let other = |id: &str| conversation(id, &json!([]));
    setup.import(&conversations(&json!([record]))).await;
    // The fact as the service sent it before it could carry such a text.
    sqlx::query(
        "update claude_archive.outbox_events
         set envelope = jsonb_set(envelope, '{payload,conversation,messages,0,parts}', $1)
         where aggregate_type = 'conversation'",
    )
    .bind(
        json!([{"part_kind": "unrepresentable_part", "source_kind": "text",
                "text": "pump\u{1b} failed"}]),
    )
    .execute(setup.db.database.pool())
    .await
    .expect("the old fact is written");
    setup
        .import(&conversations(&json!([record, other("conversation-2")])))
        .await;
    setup
        .import(&conversations(&json!([record, other("conversation-3")])))
        .await;
    let facts = facts(&setup).await;
    setup.finish().await;

    let types: Vec<Option<&str>> = facts
        .iter()
        .map(|fact| fact.get("event_type").and_then(Value::as_str))
        .collect();
    assert_eq!(
        types,
        [
            Some("ai_archive.conversation.added.v1"),
            Some("ai_archive.conversation.updated.v1")
        ]
    );
    let text = facts
        .last()
        .map(parts)
        .and_then(|parts| parts.first()?.get("text").cloned());
    assert_eq!(text, Some(json!("pump  failed")));
}
