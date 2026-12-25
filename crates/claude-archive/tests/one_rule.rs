//! An import, a reparse and a privacy deletion decide by one rule what a record shows
//! (`docs/specs/import-state.md`).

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
    reason = "the shared setup also builds the older synthetic export"
)]
mod synthetic_import;

use archive_series::{MIDDLE, NEW, OLD, Setup, chats, project, projects, talk};
use claude_export::{archive, artifact, bytes, message};
use ratatoskr_claude_archive::test_support::sha256_hex;
use ratatoskr_claude_archive::{ReparseChangeKind, ReparseReport};
use serde_json::{Value, json};

/// A project whose documents have these names and texts.
fn home(name: &str, clock: &str, documents: &[(&str, &str, &str)]) -> Value {
    let ids: Vec<(&str, &str)> = documents.iter().map(|(id, file, _)| (*id, *file)).collect();
    let mut home = project(name, clock, &ids);
    for (index, (_, _, text)) in documents.iter().enumerate() {
        home["docs"][index]["content"] = json!(text);
    }
    home
}

/// A conversation of the project, with these messages and an Artifact whose text is `drawing`.
fn chat(name: &str, clock: &str, lines: &[(&str, &str)], drawing: &str) -> Value {
    let mut chat = talk("c-1", name, clock, lines);
    chat["project_uuid"] = json!("p-1");
    chat["chat_messages"]
        .as_array_mut()
        .expect("the messages are a list")
        .push(message(
            "m-drawing",
            None,
            "assistant",
            &json!([artifact(&json!({
                "id": "a-1", "command": "create", "type": "text/markdown",
                "title": format!("{name} drawing"), "content": drawing, "version_uuid": "v-1",
            }))]),
        ));
    chat
}

fn both(homes: &[Value], chats: &[Value]) -> Vec<u8> {
    archive(&[
        ("projects.json", &bytes(&json!(homes))),
        ("conversations.json", &bytes(&json!(chats))),
    ])
}

/// An archive in which every text and name starts with `name`.
fn export(name: &str, clock: &str) -> Vec<u8> {
    both(
        &[home(
            name,
            clock,
            &[("d-1", &format!("{name}.md"), &format!("{name} document"))],
        )],
        &[chat(
            name,
            clock,
            &[("m-1", &format!("{name} message"))],
            &format!("{name} text"),
        )],
    )
}

/// What the archive shows: every record with its content, without ids and times of this service.
async fn shown(setup: &Setup) -> Vec<String> {
    setup
        .texts(
            "select row from (
                 select concat_ws(' ', 'project', external_project_id, title, description,
                                  instructions, content_digest, provider_updated_at,
                                  local_backup_status) as row
                 from claude_archive.projects
                 union all
                 select concat_ws(' ', 'source', external_source_id, title, mime_type, byte_size,
                                  blob_ref, encode(content_hash, 'hex'), locally_backed_up)
                 from claude_archive.project_sources
                 union all
                 select concat_ws(' ', 'conversation', c.external_conversation_id, c.title,
                                  c.content_digest, c.provider_updated_at, p.external_project_id)
                 from claude_archive.conversations c
                 left join claude_archive.projects p using (project_id)
                 union all
                 select concat_ws(' ', 'message', m.external_message_id, m.role,
                                  p.external_message_id, m.source_ordinal, c.part_index,
                                  c.part_kind, c.body, c.payload)
                 from claude_archive.messages m
                 left join claude_archive.messages p on p.message_id = m.parent_message_id
                 left join claude_archive.content_parts c on c.message_id = m.message_id
                 union all
                 select concat_ws(' ', 'artifact', a.external_artifact_id, a.title, a.language,
                                  a.artifact_type, a.content_digest, a.local_backup_status,
                                  v.external_version_id, v.version_index, v.media_type,
                                  v.blob_ref, v.byte_size, v.raw_record)
                 from claude_archive.artifacts a
                 left join claude_archive.artifact_versions v using (artifact_id)
                 union all
                 select concat_ws(' ', 'version', entity_kind, content_digest)
                 from claude_archive.entity_versions) rows order by row",
        )
        .await
}

/// What an import of `archives` one after the other shows.
async fn imported(archives: &[&[u8]]) -> Vec<String> {
    let setup = Setup::new("rule-expected").await;
    for archive in archives {
        setup.import(archive).await;
    }
    let shown = shown(&setup).await;
    setup.finish().await;
    shown
}

/// The rows of every table with content that hold `text`, and the stored blobs of `texts`.
async fn holding(setup: &Setup, text: &str, texts: &[&str]) -> Vec<String> {
    let rows = setup
        .texts(
            "select 'version ' || snapshot::text from claude_archive.entity_versions
             union all select 'fact ' || envelope::text from claude_archive.outbox_events
             union all select 'revision ' || raw_record::text from claude_archive.revisions
             union all select concat_ws(' ', 'part', body, payload)
                       from claude_archive.content_parts
             union all select concat_ws(' ', 'conversation', title)
                       from claude_archive.conversations
             union all select concat_ws(' ', 'project', title, description, instructions)
                       from claude_archive.projects
             union all select concat_ws(' ', 'source', title) from claude_archive.project_sources
             union all select concat_ws(' ', 'artifact', title) from claude_archive.artifacts
             union all select 'text ' || raw_record::text from claude_archive.artifact_versions",
        )
        .await;
    let blobs = setup.blobs();
    rows.into_iter()
        .filter(|row| row.contains(text))
        .chain(
            texts
                .iter()
                .filter(|text| blobs.contains(&sha256_hex(text.as_bytes())))
                .map(|text| format!("blob {text}")),
        )
        .collect()
}

fn only_unchanged(report: &ReparseReport) -> bool {
    report
        .changes
        .iter()
        .all(|change| change.kind == ReparseChangeKind::Unchanged)
}

#[tokio::test]
async fn a_reparse_of_an_older_archive_that_reads_the_same_changes_nothing() {
    let (older, newer) = (export("Old", NEW), export("New", NEW));
    let setup = Setup::new("rule-same").await;
    setup.import(&older).await;
    setup.import(&newer).await;
    let before = (shown(&setup).await, setup.facts().await, setup.blobs());
    setup.misread(&older, &older).await;
    let report = setup.read_again(&older).await;
    let after = (shown(&setup).await, setup.facts().await, setup.blobs());
    setup.finish().await;

    assert!(only_unchanged(&report), "{report:?}");
    assert_eq!(after, before);
}

#[tokio::test]
async fn a_reparse_that_reads_more_in_an_older_archive_does_not_make_it_current() {
    let (misread, older, newer) = (export("Bad", NEW), export("Old", NEW), export("New", NEW));
    let setup = Setup::new("rule-more").await;
    setup.import(&misread).await;
    setup.import(&newer).await;
    setup.misread(&misread, &older).await;
    setup.read_again(&older).await;
    let after = shown(&setup).await;
    setup.finish().await;

    assert_eq!(after, imported(&[&older, &newer]).await);
}

#[tokio::test]
async fn a_time_that_was_read_too_late_does_not_keep_an_older_archive_current() {
    let late = "2026-11-20T08:00:00Z";
    let (misread, older, newer) = (export("Old", late), export("Old", OLD), export("New", NEW));
    let setup = Setup::new("rule-late").await;
    setup.import(&misread).await;
    setup.import(&newer).await;
    assert_eq!(setup.titles().await, ["Old"]);
    setup.misread(&misread, &older).await;
    setup.read_again(&older).await;
    let (after, facts) = (shown(&setup).await, setup.facts().await);
    setup.finish().await;

    assert_eq!(after, imported(&[&older, &newer]).await);
    assert!(
        facts.contains(&"ai_archive.conversation.updated.v1 New".to_owned())
            && facts.contains(&"ai_archive.project.updated.v1 New".to_owned()),
        "{facts:?}"
    );
}

#[tokio::test]
async fn an_archive_that_holds_a_record_twice_shows_the_later_one_with_all_messages() {
    let later = talk("c-1", "Later", MIDDLE, &[("m-1", "later")]);
    let earlier = talk(
        "c-1",
        "Earlier",
        OLD,
        &[("m-1", "earlier"), ("m-2", "only here")],
    );
    let secret = [("m-1", "newest"), ("m-2", "secret")];
    let newest = chats(&[talk("c-1", "Newest", NEW, &secret)]);
    for (records, twice_first) in [
        ([later.clone(), earlier.clone()], true),
        ([later.clone(), earlier.clone()], false),
        ([earlier.clone(), later.clone()], true),
        ([earlier, later], false),
    ] {
        let twice = chats(&records);
        let setup = Setup::new("rule-twice").await;
        for archive in if twice_first {
            [&twice, &newest]
        } else {
            [&newest, &twice]
        } {
            setup.import(archive).await;
        }
        let current = setup.messages().await;
        setup.delete(&newest).await;
        let (titles, messages) = (setup.titles().await, setup.messages().await);
        let versions = setup
            .texts("select entity_kind from claude_archive.entity_versions")
            .await;
        let left = holding(&setup, "secret", &[]).await;
        setup.finish().await;

        assert_eq!(current, ["m-1<: newest", "m-2<m-1: secret"]);
        assert_eq!(titles, ["Later"]);
        assert_eq!(messages, ["m-1<: later", "m-2<m-1: only here"]);
        assert_eq!(versions, ["conversation"], "one version of a record");
        assert_eq!(left, [""; 0]);
    }
}

#[tokio::test]
async fn an_archive_that_holds_a_project_twice_shows_the_documents_of_both() {
    let later = home("Later", MIDDLE, &[("d-1", "later.md", "later")]);
    let earlier = home(
        "Earlier",
        OLD,
        &[("d-1", "earlier.md", "earlier"), ("d-2", "only.md", "only")],
    );
    let newest = both(
        &[home(
            "Newest",
            NEW,
            &[
                ("d-1", "secret-1.md", "secret one"),
                ("d-2", "secret-2.md", "secret two"),
            ],
        )],
        &[],
    );
    for records in [[later.clone(), earlier.clone()], [earlier, later]] {
        let twice = both(&records, &[]);
        let setup = Setup::new("rule-project-twice").await;
        setup.import(&twice).await;
        let before = shown(&setup).await;
        setup.import(&newest).await;
        setup.delete(&newest).await;
        let after = shown(&setup).await;
        let left = holding(&setup, "secret", &["secret one", "secret two"]).await;
        let titles = setup
            .texts("select title from claude_archive.project_sources order by title")
            .await;
        setup.finish().await;

        assert_eq!(titles, ["later.md", "only.md"]);
        assert_eq!(after, before);
        assert_eq!(left, [""; 0]);
    }
}

#[tokio::test]
async fn a_message_that_the_newer_parser_does_not_read_outlives_a_deletion() {
    let read = [("m-1", "a"), ("m-2", "b"), ("m-3", "c")];
    let whole = chats(&[talk("c-1", "Garden", OLD, &read)]);
    let less = chats(&[talk("c-1", "Garden", OLD, &read[..2])]);
    let other = [("m-1", "d"), ("m-2", "e"), ("m-3", "secret")];
    let other = chats(&[talk("c-1", "Garden", NEW, &other)]);
    let setup = Setup::new("rule-unread").await;
    setup.import(&whole).await;
    setup.misread(&whole, &less).await;
    let report = setup.read_again(&less).await;
    let kept = setup.messages().await;
    setup.import(&other).await;
    setup.delete(&other).await;
    let after = setup.messages().await;
    let left = holding(&setup, "secret", &[]).await;
    setup.finish().await;

    assert_eq!(kept, ["m-1<: a", "m-2<m-1: b", "m-3<m-2: c"]);
    assert_eq!(after, kept);
    assert_eq!(left, [""; 0]);
    assert!(
        report
            .warnings
            .iter()
            .any(|warning| warning.code == "coverage_omission"
                && warning.subject_id.as_deref() == Some("c-1")),
        "a message that is not read any more is a gap: {report:?}"
    );
    assert_eq!(report.completeness, "structurally_partial");
}

#[tokio::test]
async fn an_earlier_fact_with_text_of_a_deleted_archive_goes_too() {
    let (one, two) = (("m-1", "one"), ("m-2", "two"));
    let deleted = chats(&[talk("c-1", "Secret", MIDDLE, &[one])]);
    let older = chats(&[talk("c-1", "Old", OLD, &[one, two])]);
    let newest = chats(&[talk("c-1", "Final", NEW, &[one, two])]);
    let setup = Setup::new("rule-facts").await;
    for archive in [&deleted, &older, &newest] {
        setup.import(archive).await;
    }
    assert_eq!(
        setup.facts().await,
        [
            "ai_archive.conversation.added.v1 Secret",
            "ai_archive.conversation.updated.v1 Secret",
            "ai_archive.conversation.updated.v1 Final"
        ]
    );
    setup.delete(&deleted).await;
    let (facts, left) = (setup.facts().await, holding(&setup, "Secret", &[]).await);
    setup.finish().await;

    assert_eq!(left, [""; 0]);
    assert_eq!(facts, ["ai_archive.conversation.updated.v1 Final"]);
}

#[tokio::test]
async fn a_project_fact_under_a_retained_archive_loses_text_of_the_deleted_one() {
    let (deleted, older) = (
        projects(&project("Secret", NEW, &[])),
        projects(&project("Old", OLD, &[])),
    );
    let setup = Setup::new("rule-project-fact").await;
    setup.import(&deleted).await;
    // The fact as an earlier release sent it, without the instructions. The import of the older
    // archive then announces the current content under its own name.
    sqlx::query(
        "update claude_archive.outbox_events
         set envelope = envelope #- '{payload,project,instructions}'
         where aggregate_type = 'project'",
    )
    .execute(setup.db.database.pool())
    .await
    .expect("the old fact is written");
    setup.import(&older).await;
    assert_eq!(setup.facts().await.len(), 2);
    setup.delete(&deleted).await;
    let (facts, left) = (setup.facts().await, holding(&setup, "Secret", &[]).await);
    setup.finish().await;

    assert_eq!(left, [""; 0]);
    assert_eq!(facts, ["ai_archive.project.updated.v1 Old"]);
}

#[tokio::test]
async fn an_earlier_artifact_fact_with_a_name_of_a_deleted_archive_goes_too() {
    let deleted = both(
        &[],
        &[chat("Secret", MIDDLE, &[("m-1", "one")], "secret text")],
    );
    let mut older = chat("Old", OLD, &[("m-1", "one")], "old text");
    older["chat_messages"]
        .as_array_mut()
        .expect("the messages are a list")
        .push(message(
            "m-more",
            None,
            "assistant",
            &json!([artifact(&json!({
                "id": "a-1", "command": "rewrite", "content": "more", "version_uuid": "v-0",
            }))]),
        ));
    let older = both(&[], &[older]);
    let newest = both(&[], &[chat("Final", NEW, &[("m-1", "one")], "final text")]);
    let setup = Setup::new("rule-artifact-facts").await;
    for archive in [&deleted, &older, &newest] {
        setup.import(archive).await;
    }
    setup.delete(&deleted).await;
    let left = holding(&setup, "Secret", &["secret text"]).await;
    let after = shown(&setup).await;
    setup.finish().await;

    assert_eq!(left, [""; 0]);
    assert_eq!(after, imported(&[&older, &newest]).await);
}

#[tokio::test]
async fn an_earlier_copy_in_a_deleted_archive_leaves_no_history() {
    let new = talk("c-1", "New", NEW, &[("m-1", "new")]);
    let draft = talk(
        "c-1",
        "Secret",
        OLD,
        &[("m-1", "Secret"), ("m-2", "Secret")],
    );
    let twice = chats(&[draft, new.clone()]);
    let retained = chats(&[new]);
    let setup = Setup::new("rule-draft").await;
    setup.import(&twice).await;
    setup.import(&retained).await;
    setup.delete(&twice).await;
    let (left, after) = (holding(&setup, "Secret", &[]).await, shown(&setup).await);
    setup.finish().await;

    assert_eq!(left, [""; 0]);
    assert_eq!(after, imported(&[&retained]).await);
}

#[tokio::test]
async fn the_name_and_the_text_of_a_document_from_a_deleted_archive_go() {
    let file = |clock, name, text| both(&[home("Home", clock, &[("d-1", name, text)])], &[]);
    let deleted = file(MIDDLE, "secret.md", "secret text");
    for clock in [OLD, NEW] {
        let retained = file(clock, "kept.md", "kept text");
        for order in [[&deleted, &retained], [&retained, &deleted]] {
            let setup = Setup::new("rule-document").await;
            for archive in order {
                setup.import(archive).await;
            }
            setup.delete(&deleted).await;
            let left = holding(&setup, "secret", &["secret text"]).await;
            let (after, blobs) = (shown(&setup).await, setup.blobs());
            setup.finish().await;

            assert_eq!(left, [""; 0], "retained {clock}");
            assert_eq!(after, imported(&[&retained]).await);
            assert!(blobs.contains(&sha256_hex(b"kept text")));
        }
    }
}

#[tokio::test]
async fn a_reparse_that_finds_a_project_puts_its_conversations_into_it() {
    let whole = export("Garden", NEW);
    let chat = chat("Garden", NEW, &[("m-1", "Garden message")], "Garden text");
    let misread = both(&[], &[chat]);
    let setup = Setup::new("rule-project-found").await;
    setup.import(&misread).await;
    setup.misread(&misread, &whole).await;
    let before = setup.facts().await.len();
    let report = setup.read_again(&whole).await;
    let (after, facts) = (shown(&setup).await, setup.facts().await);
    let linked = setup
        .texts(
            "select envelope #>> '{payload,conversation,project_ref}'
             from claude_archive.outbox_events where aggregate_type = 'conversation'
             order by occurred_at desc limit 1",
        )
        .await;
    setup.finish().await;

    assert_eq!(after, imported(&[&whole]).await);
    assert!(report.event_subjects.contains(&"project:p-1".to_owned()));
    assert_eq!(linked.len(), 1, "the fact names the project");
    assert_eq!(
        facts[before..],
        [
            "ai_archive.project.added.v1 Garden",
            "ai_archive.conversation.updated.v1 Garden"
        ]
    );
}

#[tokio::test]
async fn the_name_and_the_text_of_an_attachment_from_a_deleted_archive_go() {
    let sent = |clock, name: &str, text: &str| {
        let mut chat = talk("c-1", "Plan", clock, &[("m-1", "see the file")]);
        chat["chat_messages"][0]["attachments"] = json!([{
            "file_name": name, "file_size": 12, "file_type": "text/plain",
            "extracted_content": text,
        }]);
        chats(&[chat])
    };
    let deleted = sent(NEW, "secret.txt", "secret words");
    let retained = sent(OLD, "kept.txt", "kept words");
    let setup = Setup::new("rule-attachment").await;
    setup.import(&retained).await;
    setup.import(&deleted).await;
    assert_ne!(holding(&setup, "secret", &[]).await, [""; 0]);
    setup.delete(&deleted).await;
    let (left, after) = (holding(&setup, "secret", &[]).await, shown(&setup).await);
    setup.finish().await;

    assert_eq!(left, [""; 0]);
    assert_eq!(after, imported(&[&retained]).await);
}

/// An archive with records that no other one has besides the shared ones.
fn mixed(name: &str, clock: &str) -> Vec<u8> {
    let own = format!("{name}.md");
    let text = format!("{name} document");
    both(
        &[home(
            name,
            clock,
            &[("d-1", &own, &text), (&format!("d-{name}"), &own, &text)],
        )],
        &[chat(
            name,
            clock,
            &[
                ("m-1", &format!("{name} message")),
                (&format!("m-{name}"), &format!("{name} alone")),
            ],
            &format!("{name} text"),
        )],
    )
}

#[tokio::test]
async fn a_deletion_leaves_what_an_import_of_the_other_archives_shows_in_every_order_of_times() {
    let mut orders = tokio::task::JoinSet::new();
    for clocks in [
        [OLD, MIDDLE, NEW],
        [OLD, NEW, MIDDLE],
        [MIDDLE, OLD, NEW],
        [MIDDLE, NEW, OLD],
        [NEW, OLD, MIDDLE],
        [NEW, MIDDLE, OLD],
    ] {
        orders.spawn(delete_each(clocks));
    }
    while let Some(order) = orders.join_next().await {
        order.expect("the archives of this order agree");
    }
}

/// Imports three archives with these times, reads the first one again, and deletes one of them.
async fn delete_each(clocks: [&str; 3]) {
    let names = ["One", "Two", "Three"];
    let archives = [0, 1, 2].map(|place: usize| mixed(names[place], clocks[place]));
    for (deleted, name) in names.into_iter().enumerate() {
        let setup = Setup::new("rule-order").await;
        for archive in &archives {
            setup.import(archive).await;
        }
        setup.misread(&archives[0], &archives[0]).await;
        setup.read_again(&archives[0]).await;
        setup.delete(&archives[deleted]).await;
        let after = shown(&setup).await;
        let left = holding(&setup, name, &[&format!("{name} document")]).await;
        setup.finish().await;

        let retained: Vec<&[u8]> = archives
            .iter()
            .enumerate()
            .filter(|(place, _)| *place != deleted)
            .map(|(_, archive)| archive.as_slice())
            .collect();
        assert_eq!(left, [""; 0], "{clocks:?} without {name}");
        assert_eq!(
            after,
            imported(&retained).await,
            "{clocks:?} without {name}"
        );
    }
}
