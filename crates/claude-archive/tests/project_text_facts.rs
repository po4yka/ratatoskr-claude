//! A project fact carries the description and the instructions of the project, also when the
//! contract cannot hold them as they came (`docs/specs/claude-knowledge-events.md`).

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

use archive_series::{NEW, Setup, project};
use claude_export::{archive, bytes, conversation};
use serde_json::json;

/// The longest text that a field of a fact can hold.
const FIELD: usize = 65_536;

/// A project with these texts, in an archive that also holds an empty conversation, so that two
/// archives of the same project differ.
fn export(description: &str, instructions: &str, other: &str) -> Vec<u8> {
    let mut record = project("Garden", NEW, &[]);
    let fields = record.as_object_mut().expect("the project is an object");
    fields.insert("description".to_owned(), json!(description));
    fields.insert("prompt_template".to_owned(), json!(instructions));
    archive(&[
        ("projects.json", &bytes(&json!([record]))),
        (
            "conversations.json",
            &bytes(&json!([conversation(other, &json!([]))])),
        ),
    ])
}

/// `count` different words with a space after each. The archive inspection refuses a text that
/// compresses too well.
fn words(count: usize) -> String {
    (0..count).fold(String::new(), |text, number| {
        text + "wörd" + &number.to_string() + " "
    })
}

/// The type, the description and the instructions of each project fact, in the order of
/// publication.
async fn facts(setup: &Setup) -> Vec<(String, Option<String>, Option<String>)> {
    sqlx::query_as(
        "select event_type, envelope #>> '{payload,project,description}',
                envelope #>> '{payload,project,instructions}'
         from claude_archive.outbox_events
         where aggregate_type = 'project' order by occurred_at, event_id",
    )
    .fetch_all(setup.db.database.pool())
    .await
    .expect("the facts are readable")
}

/// The description and the instructions as the archive keeps them.
async fn archived(setup: &Setup) -> (Option<String>, Option<String>) {
    sqlx::query_as("select description, instructions from claude_archive.projects")
        .fetch_one(setup.db.database.pool())
        .await
        .expect("the project is readable")
}

fn added(description: &str, instructions: &str) -> (String, Option<String>, Option<String>) {
    (
        "ai_archive.project.added.v1".to_owned(),
        Some(description.to_owned()),
        Some(instructions.to_owned()),
    )
}

#[tokio::test]
async fn a_control_character_does_not_cost_a_project_its_text() {
    let setup = Setup::new("project-control").await;
    let (description, instructions) = ("Beds\u{c}and paths", "Be\u{1b} brief.\r\n\tNo é\u{7f}");
    setup
        .import(&export(description, instructions, "conversation-1"))
        .await;
    let (facts, archived) = (facts(&setup).await, archived(&setup).await);
    setup.finish().await;

    assert_eq!(facts, [added("Beds and paths", "Be  brief.\r\n\tNo é ")]);
    assert_eq!(
        archived,
        (Some(description.to_owned()), Some(instructions.to_owned())),
        "the archive keeps the text"
    );
}

#[tokio::test]
async fn a_long_text_of_a_project_is_cut_after_a_word() {
    let setup = Setup::new("project-long").await;
    let (description, instructions) = (words(9_000), words(20_000));
    setup
        .import(&export(&description, &instructions, "conversation-1"))
        .await;
    let (facts, archived) = (facts(&setup).await, archived(&setup).await);
    setup.finish().await;

    // The longest start of the text that fits and ends with a whole word.
    let start = |text: &str| -> String {
        text.split_inclusive(' ')
            .scan(0, |size, word| {
                *size += word.len();
                (*size <= FIELD).then_some(word)
            })
            .collect()
    };
    assert!(description.len() > FIELD, "both texts are too long");
    assert_eq!(facts, [added(&start(&description), &start(&instructions))]);
    assert_eq!(archived, (Some(description), Some(instructions)));
}

#[tokio::test]
async fn an_empty_text_of_a_project_is_left_out() {
    let setup = Setup::new("project-empty").await;
    setup.import(&export("", "", "conversation-1")).await;
    let facts = facts(&setup).await;
    setup.finish().await;

    assert_eq!(
        facts,
        [("ai_archive.project.added.v1".to_owned(), None, None)]
    );
}

#[tokio::test]
async fn a_project_that_was_announced_without_its_text_is_announced_once_more() {
    let setup = Setup::new("project-again").await;
    let (description, instructions) = ("Beds", "Be\u{1b} brief.");
    setup
        .import(&export(description, instructions, "conversation-1"))
        .await;
    // The fact as the service sent it before it could carry such a text.
    sqlx::query(
        "update claude_archive.outbox_events
         set envelope = envelope #- '{payload,project,instructions}'
         where aggregate_type = 'project'",
    )
    .execute(setup.db.database.pool())
    .await
    .expect("the old fact is written");
    for other in ["conversation-2", "conversation-3"] {
        setup
            .import(&export(description, instructions, other))
            .await;
    }
    let facts = facts(&setup).await;
    setup.finish().await;

    assert_eq!(
        facts,
        [
            (
                "ai_archive.project.added.v1".to_owned(),
                Some(description.to_owned()),
                None
            ),
            (
                "ai_archive.project.updated.v1".to_owned(),
                Some(description.to_owned()),
                Some("Be  brief.".to_owned())
            ),
        ]
    );
}
