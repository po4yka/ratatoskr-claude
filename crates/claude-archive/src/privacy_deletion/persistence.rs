//! The durable form of a deletion request and of its inventory.

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::{DeletionAction, DeletionInventoryItem, DeletionItemKind, DeletionScope};

/// What a caller asks to delete, and the identities of the request.
pub(super) struct NewRequest<'a> {
    pub(super) tenant_ref: &'a str,
    pub(super) account_id: Uuid,
    pub(super) request_id: Uuid,
    pub(super) request_key: &'a str,
    pub(super) correlation_id: &'a str,
    pub(super) scope: DeletionScope,
}

/// Reads a scope back from its two columns.
pub(super) fn scope_of(kind: &str, id: Option<Uuid>) -> Option<DeletionScope> {
    match (kind, id) {
        ("tenant", None) => Some(DeletionScope::Tenant),
        ("raw_export", Some(id)) => Some(DeletionScope::RawExport(id)),
        ("conversation", Some(id)) => Some(DeletionScope::Conversation(id)),
        _ => None,
    }
}

pub(super) async fn insert_request(
    transaction: &mut Transaction<'_, Postgres>,
    request: &NewRequest<'_>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "insert into claude_archive.privacy_deletion_requests
         (request_id, tenant_ref, account_id, request_key, scope_kind, scope_id, state,
          correlation_id)
         values ($1, $2, $3, $4, $5, $6, 'planned', $7)",
    )
    .bind(request.request_id)
    .bind(request.tenant_ref)
    .bind(request.account_id)
    .bind(request.request_key)
    .bind(request.scope.kind())
    .bind(request.scope.id())
    .bind(request.correlation_id)
    .execute(&mut **transaction)
    .await?;
    Ok(())
}

/// Makes `items` the inventory of a request that is still planned.
pub(super) async fn renew_inventory(
    transaction: &mut Transaction<'_, Postgres>,
    request_id: Uuid,
    items: &[DeletionInventoryItem],
) -> Result<(), sqlx::Error> {
    sqlx::query("delete from claude_archive.privacy_deletion_items where request_id = $1")
        .bind(request_id)
        .execute(&mut **transaction)
        .await?;
    for (index, item) in items.iter().enumerate() {
        sqlx::query(
            "insert into claude_archive.privacy_deletion_items
             (request_id, item_index, item_kind, subject_id, action, blob_ref)
             values ($1, $2, $3, $4, $5, $6)",
        )
        .bind(request_id)
        .bind(i32::try_from(index).unwrap_or(i32::MAX))
        .bind(item.kind.as_str())
        .bind(&item.subject_id)
        .bind(item.action.as_str())
        .bind(&item.blob_ref)
        .execute(&mut **transaction)
        .await?;
    }
    Ok(())
}

/// The stored inventory of a request, or nothing when this build cannot read an item.
pub(super) async fn load_request_inventory(
    transaction: &mut Transaction<'_, Postgres>,
    request_id: Uuid,
) -> Result<Option<Vec<DeletionInventoryItem>>, sqlx::Error> {
    let rows: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
        "select item_kind, subject_id, action, blob_ref
         from claude_archive.privacy_deletion_items
         where request_id = $1 order by item_index",
    )
    .bind(request_id)
    .fetch_all(&mut **transaction)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(kind, subject_id, action, blob_ref)| {
            Some(DeletionInventoryItem {
                kind: DeletionItemKind::parse(&kind)?,
                subject_id,
                action: DeletionAction::parse(&action)?,
                blob_ref,
            })
        })
        .collect())
}
