//! The text of an Artifact version follows the current content, and no blob stays that no row names
//! (`docs/specs/import-state.md`, `docs/specs/privacy-deletion.md`).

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

use archive_series::{NEW, OLD, Setup, chats, project, talk};
use claude_export::{archive, artifact, bytes, message};
use ratatoskr_claude_archive::test_support::sha256_hex;
use serde_json::{Value, json};

/// The conversation `c-1` at `clock`, whose messages each write one version of the Artifact `a-1`.
fn drawings(clock: &str, versions: &[(&str, &str)]) -> Value {
    let mut chat = talk("c-1", "Plan", clock, &[]);
    let messages = json!(
        versions
            .iter()
            .map(|(id, content)| message(
                id,
                None,
                "assistant",
                &json!([artifact(&json!({
                    "id": "a-1", "command": "create", "type": "text/markdown",
                    "title": "Plan", "content": content, "note": format!("note of {content}"),
                }))]),
            ))
            .collect::<Vec<_>>()
    );
    if let Some(chat) = chat.as_object_mut() {
        chat.insert("chat_messages".to_owned(), messages);
    }
    chat
}

/// The texts of the versions in their order, by their digests, with the note of the raw record.
async fn versions(setup: &Setup) -> Vec<String> {
    setup
        .texts(
            "select replace(blob_ref, 'sha256/', '') || ' ' || encode(content_hash, 'hex') || ' '
                    || byte_size || ' ' || (raw_record ->> 'note')
             from claude_archive.artifact_versions order by version_index",
        )
        .await
}

fn version(text: &str) -> String {
    let digest = sha256_hex(text.as_bytes());
    format!("{digest} {digest} {} note of {text}", text.len())
}

fn has(setup: &Setup, text: &str) -> bool {
    setup.blobs().contains(&sha256_hex(text.as_bytes()))
}

/// The digests that the Artifact facts carry, in the order in which they are published.
async fn announced(setup: &Setup) -> Vec<String> {
    setup
        .texts(
            "select envelope #>> '{payload,artifact,content_digest,hex}'
             from claude_archive.outbox_events
             where aggregate_type = 'artifact' order by occurred_at, event_id",
        )
        .await
}

#[tokio::test]
async fn current_content_brings_its_text_and_a_deletion_brings_the_retained_one_back() {
    let setup = Setup::new("artifact-current").await;
    let older = chats(&[drawings(OLD, &[("m-1", "first")])]);
    let newer = chats(&[drawings(NEW, &[("m-1", "second")])]);
    setup.import(&older).await;
    setup.import(&newer).await;
    let current = versions(&setup).await;
    let facts = announced(&setup).await;
    let both = (has(&setup, "first"), has(&setup, "second"));
    setup.delete(&newer).await;
    let restored = versions(&setup).await;
    let left = (has(&setup, "first"), has(&setup, "second"));
    let last = announced(&setup).await.pop();
    setup.delete(&older).await;
    let nothing = has(&setup, "first");
    setup.finish().await;

    assert_eq!(current, [version("second")]);
    assert_eq!(facts, [sha256_hex(b"first"), sha256_hex(b"second")]);
    assert_eq!(both, (true, true), "the older archive still names its text");
    assert_eq!(restored, [version("first")]);
    assert_eq!(left, (true, false), "no text of the deleted archive stays");
    assert_eq!(last, Some(sha256_hex(b"first")));
    assert!(!nothing);
}

#[tokio::test]
async fn the_text_of_an_older_archive_changes_nothing_until_it_is_the_retained_one() {
    let setup = Setup::new("artifact-past").await;
    let older = chats(&[drawings(OLD, &[("m-1", "first")])]);
    let newer = chats(&[drawings(NEW, &[("m-1", "second")])]);
    setup.import(&newer).await;
    setup.import(&older).await;
    let current = versions(&setup).await;
    let facts = announced(&setup).await;
    setup.delete(&newer).await;
    let restored = versions(&setup).await;
    let left = (has(&setup, "first"), has(&setup, "second"));
    setup.finish().await;

    assert_eq!(current, [version("second")]);
    assert_eq!(facts, [sha256_hex(b"second")]);
    assert_eq!(restored, [version("first")]);
    assert_eq!(left, (true, false));
}

#[tokio::test]
async fn a_deleted_older_archive_takes_its_replaced_text_along() {
    let setup = Setup::new("artifact-replaced").await;
    let older = chats(&[drawings(OLD, &[("m-1", "first")])]);
    setup.import(&older).await;
    setup
        .import(&chats(&[drawings(NEW, &[("m-1", "second")])]))
        .await;
    setup.delete(&older).await;
    let current = versions(&setup).await;
    let left = (has(&setup, "first"), has(&setup, "second"));
    setup.finish().await;

    assert_eq!(current, [version("second")]);
    assert_eq!(left, (false, true));
}

#[tokio::test]
async fn equal_text_from_another_archive_keeps_the_row_and_sends_no_fact() {
    let setup = Setup::new("artifact-equal").await;
    let rows = "select version_id || ' ' || version_index from claude_archive.artifact_versions";
    setup
        .import(&chats(&[drawings(OLD, &[("m-1", "same")])]))
        .await;
    let before = (setup.texts(rows).await, announced(&setup).await);
    setup
        .import(&chats(&[drawings(NEW, &[("m-1", "same")])]))
        .await;
    let after = (setup.texts(rows).await, announced(&setup).await);
    setup.finish().await;

    assert_eq!(after, before);
}

#[tokio::test]
async fn a_replaced_text_stays_while_another_row_names_it() {
    let setup = Setup::new("artifact-shared").await;
    let with_document = |drawing: &str| {
        let mut home = project("Home", OLD, &[("d-1", "one.md")]);
        if let Some(content) = home.pointer_mut("/docs/0/content") {
            *content = json!("shared");
        }
        archive(&[
            (
                "conversations.json",
                &bytes(&json!([drawings(OLD, &[("m-1", drawing)])])),
            ),
            ("projects.json", &bytes(&json!([home]))),
        ])
    };
    let (wrong, right) = (with_document("shared"), with_document("right"));
    setup.import(&wrong).await;
    setup.misread(&wrong, &right).await;
    setup.read_again(&right).await;
    let current = versions(&setup).await;
    let left = has(&setup, "shared");
    setup.finish().await;

    assert_eq!(current, [version("right")]);
    assert!(left, "the document has the same text");
}

#[tokio::test]
async fn a_newer_parser_corrects_a_version_that_only_an_older_archive_has() {
    let setup = Setup::new("artifact-older").await;
    let wrong = chats(&[drawings(OLD, &[("m-1", "one"), ("m-2", "wrong")])]);
    let right = chats(&[drawings(OLD, &[("m-1", "other"), ("m-2", "right")])]);
    setup
        .import(&chats(&[drawings(
            NEW,
            &[("m-1", "one"), ("m-3", "three")],
        )]))
        .await;
    setup.import(&wrong).await;
    setup.misread(&wrong, &right).await;
    setup.read_again(&right).await;
    let current = versions(&setup).await;
    let left = has(&setup, "wrong");
    setup.finish().await;

    assert_eq!(
        current,
        [version("right"), version("one"), version("three")]
    );
    assert!(!left);
}

#[tokio::test]
async fn a_version_that_the_newer_parser_does_not_read_is_not_the_latest_one() {
    let setup = Setup::new("artifact-phantom").await;
    let wrong = chats(&[drawings(OLD, &[("m-1", "one"), ("m-2", "phantom")])]);
    let right = chats(&[drawings(OLD, &[("m-1", "one")])]);
    setup.import(&wrong).await;
    setup.misread(&wrong, &right).await;
    setup.read_again(&right).await;
    let read = versions(&setup).await;
    let last = announced(&setup).await.pop();
    let other = chats(&[drawings(NEW, &[("m-1", "one"), ("m-3", "three")])]);
    setup.import(&other).await;
    setup.delete(&other).await;
    let restored = versions(&setup).await;
    setup.finish().await;

    assert_eq!(read, [version("phantom"), version("one")]);
    assert_eq!(last, Some(sha256_hex(b"one")));
    assert_eq!(restored, read);
}
