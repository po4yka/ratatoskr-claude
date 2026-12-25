//! A reparse applies everything that an import with the newer parser applies
//! (`docs/specs/archive-reparse.md`).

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

use archive_series::{NEW, OLD, Setup, project, projects, talk};
use claude_export::{archive, artifact, bytes, message};
use ratatoskr_claude_archive::test_support::sha256_hex;
use ratatoskr_claude_archive::{ReparseChangeKind, ReparseReport};
use serde_json::{Value, json};

/// One project with two documents, and a conversation of it with one Artifact.
fn export(name: &str, documents: [&str; 2], drawing: &str, clock: &str) -> Vec<u8> {
    let mut home = project(name, clock, &[("d-1", "one.md"), ("d-2", "two.md")]);
    for (index, text) in documents.into_iter().enumerate() {
        home["docs"][index]["content"] = json!(text);
    }
    let mut chat = talk("c-1", name, clock, &[("m-1", name), ("m-2", "same")]);
    chat["project_uuid"] = json!("p-1");
    chat["chat_messages"]
        .as_array_mut()
        .expect("the messages are a list")
        .push(message(
            "m-3",
            Some("m-2"),
            "assistant",
            &json!([artifact(&json!({
                "id": "a-1", "command": "create", "type": "text/markdown",
                "title": format!("{name} drawing"), "content": drawing,
            }))]),
        ));
    let other = talk("c-2", "Same", OLD, &[("n-1", "same")]);
    archive(&[
        ("conversations.json", &bytes(&json!([chat, other]))),
        ("projects.json", &bytes(&json!([home]))),
    ])
}

/// Every row that an import writes, without ids and times of this service.
async fn state(setup: &Setup) -> Vec<String> {
    setup
        .texts(
            "select row from (
                 select concat_ws(' ', 'project', external_project_id, title, description,
                                  instructions, parser_version, content_digest,
                                  provider_updated_at, local_backup_status) as row
                 from claude_archive.projects
                 union all
                 select concat_ws(' ', 'source', external_source_id, title, mime_type, byte_size,
                                  blob_ref, locally_backed_up)
                 from claude_archive.project_sources
                 union all
                 select concat_ws(' ', 'conversation', c.external_conversation_id, c.title,
                                  c.content_digest, c.provider_updated_at, p.external_project_id)
                 from claude_archive.conversations c left join claude_archive.projects p using (project_id)
                 union all
                 select concat_ws(' ', 'part', m.external_message_id, m.role, m.source_ordinal,
                                  c.part_index, c.part_kind, c.body, c.payload)
                 from claude_archive.messages m join claude_archive.content_parts c using (message_id)
                 union all
                 select concat_ws(' ', 'version', a.external_artifact_id, a.title, a.artifact_type,
                                  a.content_digest, a.local_backup_status, v.external_version_id,
                                  v.version_index, v.media_type, v.blob_ref, v.byte_size,
                                  encode(v.content_hash, 'hex'), v.raw_record)
                 from claude_archive.artifacts a join claude_archive.artifact_versions v using (artifact_id)
                 union all
                 select concat_ws(' ', 'snapshot', entity_kind, content_digest)
                 from claude_archive.entity_versions
                 union all
                 select concat_ws(' ', 'export', encode(archive_hash, 'hex'), detected_schema,
                                  parser_version)
                 from claude_archive.exports
                 union all
                 (select concat_ws(' ', 'report', r.state, c.status, c.discovered_counts,
                                   c.missing_assets, c.unknown_variants, c.warnings)
                  from claude_archive.import_runs r
                  join claude_archive.completeness_reports c using (run_id)
                  order by c.created_at desc limit 1)) rows order by row",
        )
        .await
}

fn kinds(report: &ReparseReport, wanted: ReparseChangeKind) -> Vec<String> {
    report
        .changes
        .iter()
        .filter(|change| change.kind == wanted)
        .map(|change| format!("{} {}", change.subject_kind, change.subject_id))
        .collect()
}

#[tokio::test]
async fn a_reparse_ends_like_a_new_import_with_the_newer_parser() {
    let wrong = export("Wrong", ["wrong", "same"], "wrong drawing", OLD);
    let right = export("Right", ["right", "same"], "right drawing", NEW);
    let expected = Setup::new("everything-expected").await;
    expected.import(&right).await;
    let (expected_state, expected_blobs) = (state(&expected).await, expected.blobs());
    expected.finish().await;

    let setup = Setup::new("everything-reread").await;
    setup.import(&wrong).await;
    let before = setup.facts().await.len();
    setup.misread(&wrong, &right).await;
    let report = setup.read_again(&right).await;
    let after = state(&setup).await;
    let mut blobs = setup.blobs();
    let facts = setup.facts().await;
    setup.finish().await;

    assert_eq!(after, expected_state);
    assert!(blobs.remove(&sha256_hex(&wrong)), "only the test left it");
    assert_eq!(blobs, expected_blobs, "no text of the wrong reading stays");
    assert_eq!(
        kinds(&report, ReparseChangeKind::Changed),
        [
            "artifact a-1",
            "conversation c-1",
            "project p-1",
            "project_source p-1/d-1"
        ]
    );
    assert_eq!(
        kinds(&report, ReparseChangeKind::Unchanged),
        ["conversation c-2", "project_source p-1/d-2"]
    );
    assert_eq!(
        report.event_subjects,
        ["artifact:a-1", "conversation:c-1", "project:p-1"]
    );
    assert_eq!(
        facts[before..].len(),
        3,
        "each changed subject is announced once: {facts:?}"
    );
}

#[tokio::test]
async fn a_reparse_that_reads_the_same_writes_and_announces_nothing() {
    let same = export("Same", ["one", "two"], "drawing", NEW);
    let rows = "select row from (
                    select 'part ' || content_part_id as row from claude_archive.content_parts
                    union all select 'revision ' || revision_id from claude_archive.revisions
                    union all select 'version ' || version_id from claude_archive.artifact_versions
                    union all select concat_ws(' ', 'project', updated_at, parser_version)
                              from claude_archive.projects
                    union all select 'event ' || event_id from claude_archive.outbox_events) r
                order by row";
    let setup = Setup::new("everything-same").await;
    setup.import(&same).await;
    let before = (setup.texts(rows).await, setup.blobs());
    setup.misread(&same, &same).await;
    let report = setup.read_again(&same).await;
    let after = (setup.texts(rows).await, setup.blobs());
    let version = setup
        .texts("select parser_version from claude_archive.exports")
        .await;
    let runs = setup
        .texts("select state from claude_archive.reparse_runs")
        .await;
    setup.finish().await;

    assert_eq!(after, before);
    assert_eq!(kinds(&report, ReparseChangeKind::Unchanged).len(), 6);
    assert_eq!(report.changes.len(), 6);
    assert_eq!(runs, ["unchanged"]);
    assert_ne!(version, ["2026-01-01"], "the archive is current now");
}

#[tokio::test]
async fn a_dry_run_shows_what_the_apply_does_and_changes_nothing() {
    let wrong = export("Wrong", ["wrong", "same"], "wrong drawing", OLD);
    let right = export("Right", ["right", "same"], "right drawing", NEW);
    let setup = Setup::new("everything-dry").await;
    setup.import(&wrong).await;
    setup.misread(&wrong, &right).await;
    let runs = "select run_id::text from claude_archive.import_runs";
    let before = (
        state(&setup).await,
        setup.blobs(),
        setup.facts().await,
        setup.texts(runs).await,
    );
    let (engine, target) = setup.engine();
    let archive_id = setup.export_of(&right).await.1;
    let plan = engine
        .plan(setup.account, archive_id, target.clone())
        .await
        .expect("the archive can be read again");
    let after = (
        state(&setup).await,
        setup.blobs(),
        setup.facts().await,
        setup.texts(runs).await,
    );
    let applied = engine.apply(&plan).await.expect("the reparse is applied");
    let done = state(&setup).await;
    let repeated = engine
        .plan(setup.account, archive_id, target)
        .await
        .expect("an applied reparse can be repeated");
    let again = engine.apply(&repeated).await.expect("it is applied");
    let done_again = state(&setup).await;
    setup.finish().await;

    assert_eq!(after, before);
    assert_eq!(applied, plan.report);
    assert_ne!(done, before.0);
    assert_eq!((again, done_again), (applied, done));
}

#[tokio::test]
async fn what_a_newer_parser_does_not_read_stays_and_is_named() {
    let wrong = export("Same", ["one", "two"], "drawing", NEW);
    let right = projects(&{
        let mut home: Value = project("Same", NEW, &[("d-1", "one.md")]);
        home["docs"][0]["content"] = json!("one");
        home
    });
    let setup = Setup::new("everything-omitted").await;
    setup.import(&wrong).await;
    setup.misread(&wrong, &right).await;
    let report = setup.read_again(&right).await;
    let left = setup
        .texts(
            "select row from (
                 select external_conversation_id as row from claude_archive.conversations
                 union all select external_source_id from claude_archive.project_sources
                 union all select external_artifact_id from claude_archive.artifacts) r
             order by row",
        )
        .await;
    let tombstones = setup
        .texts(
            "select event_type from claude_archive.outbox_events
             where event_type = 'ai_archive.subject.tombstoned.v1'",
        )
        .await;
    setup.finish().await;

    assert_eq!(
        kinds(&report, ReparseChangeKind::ProposedRemoval),
        [
            "artifact a-1",
            "conversation c-1",
            "conversation c-2",
            "project_source p-1/d-2"
        ]
    );
    assert_eq!(report.warnings.len(), 4);
    assert_eq!(report.completeness, "structurally_partial");
    assert_eq!(left, ["a-1", "c-1", "c-2", "d-1", "d-2"]);
    assert_eq!(tombstones, [""; 0]);
}
