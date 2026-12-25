//! A deletion whose plan no longer matches the archive removes nothing until it is planned again
//! (`docs/specs/privacy-deletion.md`).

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

use archive_series::{NEW, OLD, Setup, chats, talk};
use claude_export::{artifact, message};
use ratatoskr_claude_archive::privacy_deletion::{
    ConversationDeletionPlanRequest, PrivacyDeletionExecutionError, PrivacyDeletionPlanner,
    TenantDeletionPlanRequest,
};
use serde_json::json;
use uuid::Uuid;

/// The conversation `c-1` with one message and one answer that writes an Artifact.
fn chat(clock: &str, line: &str) -> Vec<u8> {
    let mut chat = talk("c-1", "Plan", clock, &[("m-1", line)]);
    if let Some(messages) = chat
        .get_mut("chat_messages")
        .and_then(serde_json::Value::as_array_mut)
    {
        messages.push(message(
            "m-2",
            Some("m-1"),
            "assistant",
            &json!([artifact(&json!({
                "id": "a-1", "command": "create", "type": "text/markdown", "title": "Plan",
                "content": line,
            }))]),
        ));
    }
    chats(&[chat])
}

/// The rows of the archive and of the request, by which any removal shows.
async fn rows(setup: &Setup) -> Vec<String> {
    setup
        .texts(
            "select row from (
                 select 'export ' || export_id as row from claude_archive.exports
                 union all select 'message ' || message_id from claude_archive.messages
                 union all select 'part ' || content_part_id from claude_archive.content_parts
                 union all select 'version ' || version_id from claude_archive.artifact_versions
                 union all select concat_ws(' ', 'observed', export_id, subject_id)
                           from claude_archive.export_observations
                 union all select 'event ' || event_id from claude_archive.outbox_events
                 union all select concat_ws(' ', 'request', request_id, state)
                           from claude_archive.privacy_deletion_requests
                 union all select concat_ws(' ', 'item', subject_id, action, state)
                           from claude_archive.privacy_deletion_items) r order by row",
        )
        .await
}

async fn artifacts(setup: &Setup) -> Vec<String> {
    setup
        .texts(
            "select external_artifact_id || ' ' || external_version_id
             from claude_archive.artifacts join claude_archive.artifact_versions using (artifact_id)",
        )
        .await
}

/// Imports an archive, plans its deletion and imports another one with the same conversation.
async fn a_plan_that_an_import_overtook(line: &str) {
    let setup = Setup::new("outdated").await;
    let (first, second) = (chat(OLD, "hi"), chat(NEW, line));
    setup.import(&first).await;
    let export = setup.export_of(&first).await.0;
    let request = setup.plan(&first).await;
    setup.import(&second).await;
    let before = (rows(&setup).await, setup.blobs());
    let refused = setup.try_execute(request).await;
    let after = (rows(&setup).await, setup.blobs());
    let renewed = setup.plan_as(request, export).await;
    let unchanged = setup.plan_as(request, export).await;
    setup.execute(request).await;
    let messages = setup.messages().await;
    let kept = artifacts(&setup).await;
    // The account is free for a reparse again.
    setup.misread(&second, &second).await;
    setup.read_again(&second).await;
    setup.finish().await;

    assert!(
        matches!(refused, Err(PrivacyDeletionExecutionError::PlanOutdated)),
        "{refused:?}"
    );
    assert_eq!(after, before, "nothing is removed");
    assert_eq!(
        renewed.ok().map(|plan| plan.items),
        unchanged.ok().map(|plan| plan.items)
    );
    assert_eq!(
        messages,
        [format!("m-1<: {line}"), "m-2<m-1: ".to_owned()],
        "the retained archive has both messages"
    );
    assert_eq!(kept, ["a-1 m-2.0"]);
}

#[tokio::test]
async fn an_import_with_equal_content_outdates_the_plan() {
    a_plan_that_an_import_overtook("hi").await;
}

#[tokio::test]
async fn an_import_with_other_content_outdates_the_plan() {
    a_plan_that_an_import_overtook("changed").await;
}

#[tokio::test]
async fn an_import_of_something_else_leaves_the_plan_valid() {
    let setup = Setup::new("outdated-not").await;
    let first = chat(OLD, "hi");
    setup.import(&first).await;
    let request = setup.plan(&first).await;
    setup
        .import(&chats(&[talk("c-2", "Other", NEW, &[("n-1", "other")])]))
        .await;
    setup.execute(request).await;
    let messages = setup.messages().await;
    setup.finish().await;

    assert_eq!(messages, ["n-1<: other"]);
}

#[tokio::test]
async fn a_request_whose_export_another_deletion_removed_ends_after_a_new_plan() {
    let setup = Setup::new("outdated-gone").await;
    let first = chat(OLD, "hi");
    let other = chats(&[talk("c-2", "Other", NEW, &[("n-1", "other")])]);
    setup.import(&first).await;
    setup.import(&other).await;
    let export = setup.export_of(&first).await.0;
    let request = setup.plan(&first).await;
    setup.delete(&first).await;
    let refused = setup.try_execute(request).await;
    let renewed = setup.plan_as(request, export).await;
    setup.execute(request).await;
    let messages = setup.messages().await;
    setup.misread(&other, &other).await;
    setup.read_again(&other).await;
    setup.finish().await;

    assert!(matches!(
        refused,
        Err(PrivacyDeletionExecutionError::PlanOutdated)
    ));
    assert_eq!(renewed.ok().map(|plan| plan.items.len()), Some(0));
    assert_eq!(messages, ["n-1<: other"]);
}

#[tokio::test]
async fn a_conversation_and_a_tenant_plan_are_renewed_too() {
    let setup = Setup::new("outdated-scopes").await;
    let planner = PrivacyDeletionPlanner::new(setup.db.database.pool().clone());
    setup.import(&chat(OLD, "hi")).await;
    let conversation: Uuid =
        sqlx::query_scalar("select conversation_id from claude_archive.conversations")
            .fetch_one(setup.db.database.pool())
            .await
            .unwrap_or_default();
    let by_conversation = ConversationDeletionPlanRequest {
        tenant_ref: setup.account.to_string(),
        account_id: setup.account,
        request_id: Uuid::now_v7(),
        request_key: "conversation".to_owned(),
        correlation_id: "correlation".to_owned(),
        conversation_id: conversation,
    };
    let by_tenant = TenantDeletionPlanRequest {
        tenant_ref: setup.account.to_string(),
        account_id: setup.account,
        request_id: Uuid::now_v7(),
        request_key: "tenant".to_owned(),
        correlation_id: "correlation".to_owned(),
    };
    let first = (
        planner.plan_conversation(&by_conversation).await.is_ok(),
        planner.plan_tenant(&by_tenant).await.is_ok(),
    );
    setup.import(&chat(NEW, "changed")).await;
    let refused = (
        setup.try_execute(by_conversation.request_id).await,
        setup.try_execute(by_tenant.request_id).await,
    );
    let second = planner.plan_conversation(&by_conversation).await.is_ok();
    setup.execute(by_conversation.request_id).await;
    let messages = setup.messages().await;
    let third = planner.plan_tenant(&by_tenant).await.is_ok();
    setup.execute(by_tenant.request_id).await;
    let accounts = setup
        .texts("select account_id::text from claude_archive.accounts")
        .await;
    setup.finish().await;

    assert_eq!((first, second, third), ((true, true), true, true));
    assert!(matches!(
        refused,
        (
            Err(PrivacyDeletionExecutionError::PlanOutdated),
            Err(PrivacyDeletionExecutionError::PlanOutdated)
        )
    ));
    assert_eq!(messages, [""; 0]);
    assert_eq!(accounts, [""; 0]);
}

#[tokio::test]
async fn the_key_of_a_request_belongs_to_its_scope() {
    let setup = Setup::new("outdated-key").await;
    let (first, second) = (chat(OLD, "hi"), chat(NEW, "changed"));
    setup.import(&first).await;
    setup.import(&second).await;
    let request = setup.plan(&first).await;
    let export = setup.export_of(&second).await.0;
    let other = setup.plan_as(request, export).await;
    setup.finish().await;

    assert!(other.is_err());
}
