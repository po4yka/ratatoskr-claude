//! A new import for an archive that was sent again after an import without a result.

use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::report::{lock_unreported, report_failed_operations_in};
use crate::reparse::ReparseError;

/// Moves the operations that wait for a run without a result to a run that can give them one.
///
/// The receipt binds an operation to the run that the archive already has. When that run failed,
/// was quarantined or was cancelled, and reported its own operations, the operation came later: the
/// user sent the archive again. While a deletion of the archive is planned there is no new run,
/// because the inventory of the deletion would not name what it stores, and the operation is
/// reported as failed.
///
/// Returns whether there was something to do.
pub(super) async fn import_again(pool: &PgPool) -> Result<bool, ReparseError> {
    let mut tx = pool.begin().await?;
    let waiting: Option<(Uuid, Uuid, Option<Uuid>)> = sqlx::query_as(
        "select o.import_run_id, o.export_id, coalesce(e.account_ref, e.organization_ref)
         from claude_archive.platform_operation_imports o
         join claude_archive.import_runs r on r.run_id = o.import_run_id
         join claude_archive.exports e on e.export_id = o.export_id
         where o.reported_at is null and r.state in ('failed', 'quarantined', 'cancelled')
         order by o.created_at, o.operation_id limit 1",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some((ended, export_id, tenant)) = waiting else {
        return Ok(false);
    };
    // The plan of a deletion takes this lock too, so it either names the new run or is seen here.
    // It comes before the lock of the operations, as in an import and in a deletion.
    if let Some(tenant) = tenant {
        sqlx::query("select pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(tenant.to_string())
            .execute(&mut *tx)
            .await?;
    }
    if lock_unreported(&mut tx, ended).await?.is_empty() {
        return Ok(true);
    }
    if deletion_is_planned(&mut tx, export_id).await? {
        report_failed_operations_in(&mut tx, ended).await?;
    } else {
        let run_id = run_with_a_result(&mut tx, export_id).await?;
        sqlx::query(
            "update claude_archive.platform_operation_imports set import_run_id = $2
             where import_run_id = $1 and reported_at is null",
        )
        .bind(ended)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// Whether an unfinished deletion removes the archive.
async fn deletion_is_planned(
    tx: &mut Transaction<'_, Postgres>,
    export_id: Uuid,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "select exists (
             select 1 from claude_archive.privacy_deletion_items i
             join claude_archive.privacy_deletion_requests r on r.request_id = i.request_id
             where i.item_kind = 'raw_archive' and i.subject_id = $1::text
               and r.state <> 'completed')",
    )
    .bind(export_id)
    .fetch_one(&mut **tx)
    .await
}

/// The run of the archive that waits, runs or ended with a result, or a new one. An operation can
/// arrive bound to the old run after another one has already caused the new run.
async fn run_with_a_result(
    tx: &mut Transaction<'_, Postgres>,
    export_id: Uuid,
) -> Result<Uuid, sqlx::Error> {
    let present: Option<Uuid> = sqlx::query_scalar(
        "select run_id from claude_archive.import_runs
         where export_id = $1 and state not in ('failed', 'quarantined', 'cancelled')
         order by started_at limit 1",
    )
    .bind(export_id)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(run_id) = present {
        return Ok(run_id);
    }
    let run_id = Uuid::now_v7();
    sqlx::query(
        "insert into claude_archive.import_runs (run_id, export_id, state)
         values ($1, $2, 'received')",
    )
    .bind(run_id)
    .bind(export_id)
    .execute(&mut **tx)
    .await?;
    Ok(run_id)
}
