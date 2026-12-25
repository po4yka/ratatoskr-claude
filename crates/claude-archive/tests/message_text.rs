//! The current content decides every part of its messages and the names of its Artifacts, and a
//! deletion leaves what an import of the retained archives alone gives
//! (`docs/specs/import-state.md`, `docs/specs/privacy-deletion.md`).

#![expect(
    clippy::expect_used,
    clippy::indexing_slicing,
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
    reason = "the shared setup also builds records this file does not use"
)]
mod synthetic_import;

use archive_series::{MIDDLE, NEW, OLD, Setup, chats, talk};
use claude_export::{artifact, message, text};
use serde_json::{Value, json};

/// The part rows and the revisions, by which a rewrite of equal content shows.
async fn rows(setup: &Setup) -> Vec<String> {
    setup
        .texts(
            "select row from (
                 select 'part ' || content_part_id || ' ' || part_index as row
                 from claude_archive.content_parts
                 union all
                 select 'revision ' || revision_id from claude_archive.revisions) r order by row",
        )
        .await
}

/// Everything the archive shows of its conversations and Artifacts, without its own ids and times.
async fn state(setup: &Setup) -> Vec<String> {
    let mut state = setup
        .texts(
            "select concat_ws(' ', 'conversation', external_conversation_id, title,
                              provider_updated_at, parser_version)
             from claude_archive.conversations order by 1",
        )
        .await;
    state.extend(
        setup
            .texts(
                "select concat_ws(' ', 'message', m.external_message_id, m.role, m.model,
                                  m.source_ordinal, m.provider_created_at, p.external_message_id,
                                  (select jsonb_agg(jsonb_build_array(c.part_kind, c.body, c.payload)
                                                    order by c.part_index)
                                   from claude_archive.content_parts c
                                   where c.message_id = m.message_id))
                 from claude_archive.messages m
                 left join claude_archive.messages p on p.message_id = m.parent_message_id
                 order by 1",
            )
            .await,
    );
    state.extend(
        setup
            .texts(
                "select concat_ws(' ', 'artifact', a.external_artifact_id, a.title,
                                  a.artifact_type, a.language, v.version_index,
                                  v.external_version_id)
                 from claude_archive.artifacts a
                 join claude_archive.artifact_versions v using (artifact_id) order by 1",
            )
            .await,
    );
    state.extend(
        setup
            .texts(
                "select concat_ws(' ', 'revision', raw_record ->> 'title')
                 from claude_archive.revisions order by 1",
            )
            .await,
    );
    state
}

/// An answer that writes the Artifact `a-1`.
fn drawing(id: &str, title: &str, language: Option<&str>, content: &str) -> Value {
    let mut input = json!({
        "id": "a-1", "command": "create", "type": "text/markdown", "title": title,
        "content": content,
    });
    if let Some(language) = language {
        input["language"] = json!(language);
    }
    message(id, None, "assistant", &json!([artifact(&input)]))
}

fn with(mut talk: Value, messages: &[Value]) -> Value {
    talk["chat_messages"]
        .as_array_mut()
        .expect("the messages are a list")
        .extend_from_slice(messages);
    talk
}

#[tokio::test]
async fn the_parts_of_a_message_become_those_of_the_current_content() {
    let setup = Setup::new("text-parts").await;
    let mut first = talk("c-1", "Plan", OLD, &[("m-1", "one"), ("m-2", "two")]);
    first["chat_messages"][0]["content"] = json!([text("old a"), text("old b"), text("old c")]);
    first["chat_messages"][1]["content"] = json!([text("short")]);
    let mut second = talk("c-1", "Plan", NEW, &[("m-1", "one"), ("m-2", "two")]);
    second["chat_messages"][0]["content"] = json!([text("old a"), text("new b")]);
    second["chat_messages"][1]["content"] = json!([text("longer"), text("text")]);
    setup.import(&chats(&[first])).await;
    setup.import(&chats(&[second])).await;
    let messages = setup.messages().await;
    let facts = setup.facts().await;
    let texts = setup
        .texts(
            "select part ->> 'text' from claude_archive.outbox_events,
                    jsonb_array_elements(envelope #> '{payload,conversation,messages}') m,
                    jsonb_array_elements(m -> 'parts') part
             where event_type = 'ai_archive.conversation.updated.v1'",
        )
        .await;
    setup.finish().await;

    assert_eq!(messages, ["m-1<: old a new b", "m-2<m-1: longer text"]);
    assert_eq!(
        facts,
        [
            "ai_archive.conversation.added.v1 Plan",
            "ai_archive.conversation.updated.v1 Plan"
        ]
    );
    assert_eq!(texts, ["old a", "new b", "longer", "text"]);
}

#[tokio::test]
async fn role_parent_and_time_of_a_message_follow_the_current_content() {
    let setup = Setup::new("text-role").await;
    let first = talk(
        "c-1",
        "Plan",
        OLD,
        &[("m-1", "one"), ("m-2", "two"), ("m-3", "three")],
    );
    let mut second = talk(
        "c-1",
        "Plan",
        NEW,
        &[("m-3", "three"), ("m-1", "one"), ("m-2", "two")],
    );
    second["chat_messages"][0]["sender"] = json!("assistant");
    second["chat_messages"][1]["created_at"] = json!(MIDDLE);
    setup.import(&chats(&[first])).await;
    setup.import(&chats(&[second])).await;
    let messages = setup
        .texts(
            "select concat_ws(' ', m.external_message_id, m.role, m.provider_created_at::date,
                              coalesce(p.external_message_id, 'first'), m.source_ordinal)
             from claude_archive.messages m
             left join claude_archive.messages p on p.message_id = m.parent_message_id
             order by 1",
        )
        .await;
    setup.finish().await;

    // The last number is the place in the reading routes, which an import never changes.
    assert_eq!(
        messages,
        [
            "m-1 user 2026-11-03 m-3 0",
            "m-2 user 2026-11-01 m-1 1",
            "m-3 assistant 2026-11-01 first 2"
        ]
    );
}

#[tokio::test]
async fn an_artifact_takes_its_name_type_and_language_from_the_current_content() {
    let setup = Setup::new("text-artifact").await;
    let content = |clock: &str, title: &str, language: Option<&str>| {
        chats(&[with(
            talk("c-1", "Plan", clock, &[]),
            &[drawing("m-1", title, language, "beds")],
        )])
    };
    let names =
        "select concat_ws('|', title, artifact_type, language) from claude_archive.artifacts";
    setup.import(&content(MIDDLE, "First", Some("en"))).await;
    setup.import(&content(NEW, "Second", None)).await;
    let newer = setup.texts(names).await;
    setup.import(&content(OLD, "Third", Some("de"))).await;
    let older = setup.texts(names).await;
    let facts = setup
        .texts(
            "select envelope #>> '{payload,artifact,title}' from claude_archive.outbox_events
             where aggregate_type = 'artifact' order by occurred_at, event_id",
        )
        .await;
    setup.finish().await;

    assert_eq!(newer, ["Second|text/markdown"]);
    assert_eq!(older, newer, "history changes nothing");
    assert_eq!(facts, ["First", "Second"]);
}

#[tokio::test]
async fn equal_content_from_another_archive_writes_no_part_revision_or_fact() {
    let setup = Setup::new("text-equal").await;
    let same = with(
        talk("c-1", "Plan", OLD, &[("m-1", "one"), ("m-2", "two")]),
        &[drawing("m-3", "Beds", None, "beds")],
    );
    setup.import(&chats(std::slice::from_ref(&same))).await;
    let before = (rows(&setup).await, setup.facts().await);
    // Another conversation makes this another archive.
    let other = talk("c-0", "Other", OLD, &[]);
    setup.import(&chats(&[same, other])).await;
    let after = (rows(&setup).await, setup.facts().await);
    setup.finish().await;

    let added = |before: &[String], after: &[String]| -> Vec<String> {
        after
            .iter()
            .filter(|row| !before.contains(row))
            .cloned()
            .collect()
    };
    assert_eq!(added(&after.0, &before.0), [""; 0]);
    assert_eq!(
        added(&before.0, &after.0).len(),
        1,
        "only the revision of the other conversation is new"
    );
    assert_eq!(
        added(&before.1, &after.1),
        ["ai_archive.conversation.added.v1 Other"]
    );
}

#[tokio::test]
async fn only_a_changed_part_gets_a_new_id() {
    let setup = Setup::new("text-rows").await;
    let ids = "select content_part_id::text from claude_archive.content_parts c
               join claude_archive.messages m using (message_id)
               order by m.external_message_id, part_index";
    setup
        .import(&chats(&[talk(
            "c-1",
            "Plan",
            OLD,
            &[("m-1", "one"), ("m-2", "two")],
        )]))
        .await;
    let before = setup.texts(ids).await;
    setup
        .import(&chats(&[talk(
            "c-1",
            "Plan",
            NEW,
            &[("m-1", "one"), ("m-2", "2")],
        )]))
        .await;
    let after = setup.texts(ids).await;
    setup.finish().await;

    // A cursor inside a text names the id of its part.
    assert_eq!(after.first(), before.first());
    assert_ne!(after.last(), before.last());
}

#[tokio::test]
async fn a_newer_parser_corrects_the_text_of_the_current_content() {
    let setup = Setup::new("text-reparse").await;
    let older = chats(&[talk(
        "c-1",
        "Before",
        OLD,
        &[("m-1", "past"), ("m-2", "branch")],
    )]);
    let newer = chats(&[talk("c-1", "After", NEW, &[("m-1", "hi")])]);
    setup.import(&older).await;
    setup.import(&newer).await;
    setup.reparse(&older, None).await;
    let history = setup.messages().await;
    setup.reparse(&newer, None).await;
    let current = setup.messages().await;
    let facts = setup.facts().await;
    setup.finish().await;

    // No other archive has the second message, so its newer reading counts.
    assert_eq!(history, ["m-1<: hi", "m-2<m-1: branch again"]);
    assert_eq!(current, ["m-1<: hi again", "m-2<m-1: branch again"]);
    assert_eq!(
        facts,
        [
            "ai_archive.conversation.added.v1 Before",
            "ai_archive.conversation.updated.v1 After",
            "ai_archive.conversation.updated.v1 After",
            "ai_archive.conversation.updated.v1 After again"
        ]
    );
}

/// Three archives that disagree about a message, a branch, a title and the versions of an Artifact.
fn disagreeing() -> [Vec<u8>; 3] {
    let state = |name: &str, clock: &str, branch: &str, drawings: &[(&str, &str)]| {
        let drawings: Vec<Value> = drawings
            .iter()
            .map(|(id, content)| drawing(id, name, Some(name), content))
            .collect();
        let mut talk = with(
            talk("c-1", name, clock, &[("m-1", name), (branch, name)]),
            &drawings,
        );
        talk["chat_messages"][0]["content"] = json!([text(name), text("same")]);
        chats(&[talk])
    };
    [
        state(
            "Oldest",
            OLD,
            "m-2",
            &[("d-1", "one"), ("d-2", "Oldest two")],
        ),
        state(
            "Middle",
            MIDDLE,
            "m-2",
            &[("d-1", "one"), ("d-3", "Middle three")],
        ),
        state(
            "Newest",
            NEW,
            "m-3",
            &[("d-1", "one"), ("d-4", "Newest four")],
        ),
    ]
}

/// Imports the archives in `order`, deletes each one in turn, and compares with an import of the
/// two others alone.
async fn delete_each(order: [usize; 3]) {
    let archives = disagreeing();
    let names = ["Oldest", "Middle", "Newest"];
    for deleted in order {
        let (setup, alone) = tokio::join!(Setup::new("text-all"), Setup::new("text-kept"));
        for index in order {
            setup.import(&archives[index]).await;
        }
        for index in order.into_iter().filter(|index| *index != deleted) {
            alone.import(&archives[index]).await;
        }
        setup.delete(&archives[deleted]).await;
        let (after, expected) = tokio::join!(state(&setup), state(&alone));
        let traces = setup
            .texts(
                "select 'version ' || snapshot::text from claude_archive.entity_versions
                 union all select 'fact ' || envelope::text from claude_archive.outbox_events",
            )
            .await;
        tokio::join!(setup.finish(), alone.finish());

        assert_eq!(after, expected, "order {order:?}, deleted {deleted}");
        assert!(
            !after
                .iter()
                .chain(&traces)
                .any(|row| row.contains(names[deleted])),
            "text of the deleted archive is left: order {order:?}, deleted {deleted}"
        );
    }
}

#[tokio::test]
async fn a_deletion_leaves_what_an_import_of_the_other_archives_gives() {
    tokio::join!(
        delete_each([0, 1, 2]),
        delete_each([0, 2, 1]),
        delete_each([1, 0, 2]),
        delete_each([1, 2, 0]),
        delete_each([2, 0, 1]),
        delete_each([2, 1, 0]),
    );
}

#[tokio::test]
async fn a_fact_with_a_version_of_a_deleted_archive_is_replaced() {
    let setup = Setup::new("text-stale").await;
    let content =
        |clock: &str, drawings: &[Value]| chats(&[with(talk("c-1", "Plan", clock, &[]), drawings)]);
    let older = content(
        OLD,
        &[
            drawing("d-1", "First", None, "one"),
            drawing("d-2", "First", None, "two"),
        ],
    );
    // The later archive names the Artifact anew and does not have its last version.
    let newer = content(NEW, &[drawing("d-1", "Second", None, "one")]);
    setup.import(&older).await;
    setup.import(&newer).await;
    setup.delete(&older).await;
    let facts = setup
        .texts(
            "select concat_ws(' ', envelope #>> '{payload,artifact,title}',
                              (envelope #>> '{payload,artifact,content_digest,hex}')
                                  = encode(sha256('one'), 'hex'))
             from claude_archive.outbox_events
             where aggregate_type = 'artifact' order by occurred_at, event_id",
        )
        .await;
    setup.finish().await;

    assert_eq!(facts, ["Second t"]);
}
