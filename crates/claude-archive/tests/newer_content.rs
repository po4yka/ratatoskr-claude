//! The content that the provider changed last is the current content, in whatever order the
//! archives arrive (`docs/specs/import-state.md`).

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
    reason = "the shared setup also builds records this file does not use"
)]
mod synthetic_import;

use archive_series::{MIDDLE, NEW, OLD, Setup, chats, project, projects, talk};
use claude_export::{archive, artifact, bytes, message, text};
use serde_json::{Value, json};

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
