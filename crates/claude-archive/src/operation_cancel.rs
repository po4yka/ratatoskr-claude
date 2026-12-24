//! Stopping an import when Platform asks for it (`platform.operation.cancel_requested.v1`).
//!
//! `docs/specs/import-cancel.md` holds the rules. The request is written to the database, because
//! the import it stops can be queued, can run in another task, or can still be on its way through
//! the receipt.

use ratatoskr_event_envelope::{CommandEnvelope, CommandError};
use ratatoskr_operation_contracts::PlatformOperationCancelRequested;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::PlatformUsers;
use crate::initial_import::report_cancelled;
use crate::reparse::ReparseError;

/// The only producer of cancels.
const PRODUCER: &str = "ratatoskr-platform";
/// The command type of a cancel.
const COMMAND_TYPE: &str = "platform.operation.cancel_requested.v1";

/// One request to stop one operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelRequest {
    /// The operation to stop.
    pub operation_id: Uuid,
    /// The owner of the operation, `user:<uuid>`.
    pub tenant_ref: String,
}

/// Why a message is no cancel. The consumer terminates it, because it can never become one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Rejection {
    /// The bytes are not a command envelope.
    #[error("the message is not a command envelope")]
    Undecodable,
    /// The envelope is another command.
    #[error("the envelope is not a cancel")]
    WrongType,
    /// The envelope was not produced by Platform.
    #[error("the envelope was not produced by Platform")]
    WrongProducer,
    /// The envelope names no owner.
    #[error("the envelope names no owner")]
    MissingTenant,
    /// The payload is not a valid cancel.
    #[error("the payload is not a valid cancel")]
    InvalidPayload,
}

/// What a cancel did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOutcome {
    /// The operation was reported `cancelled` now.
    Cancelled,
    /// The request is stored. A running import stops at its next conversation, and an operation
    /// that is unknown here stops when its archive arrives.
    Recorded,
    /// The operation had ended before. Nothing changed.
    Finished,
    /// The operation belongs to another user. Nothing changed.
    Foreign,
}

/// Decodes and validates one message of the cancel subject.
///
/// # Errors
///
/// [`Rejection`] names the first rule the message breaks; no variant carries content.
pub fn decode(bytes: &[u8]) -> Result<CancelRequest, Rejection> {
    let envelope = CommandEnvelope::from_json(bytes).map_err(|_| Rejection::Undecodable)?;
    if envelope.command_type.to_wire() != COMMAND_TYPE {
        return Err(Rejection::WrongType);
    }
    if envelope.producer.as_str() != PRODUCER {
        return Err(Rejection::WrongProducer);
    }
    let payload: Result<PlatformOperationCancelRequested, CommandError> = envelope.payload_as();
    let operation_id = payload
        .map_err(|_| Rejection::InvalidPayload)?
        .operation_id
        .0;
    Ok(CancelRequest {
        operation_id,
        tenant_ref: envelope
            .tenant_id
            .ok_or(Rejection::MissingTenant)?
            .to_string(),
    })
}

/// Stores `request` and applies it as far as the state of the import allows.
///
/// # Errors
///
/// Returns [`ReparseError`] when the database fails. Repeating the call is safe.
pub async fn record(
    pool: &PgPool,
    users: &PlatformUsers,
    request: &CancelRequest,
) -> Result<CancelOutcome, ReparseError> {
    let mut tx = pool.begin().await?;
    // Another service can run the operation, or its archive never arrives here.
    sqlx::query(
        "delete from claude_archive.operation_cancels
         where requested_at < now() - interval '1 day'",
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "insert into claude_archive.operation_cancels (operation_id, tenant_ref)
         values ($1, $2) on conflict (operation_id) do nothing",
    )
    .bind(request.operation_id)
    .bind(&request.tenant_ref)
    .execute(&mut *tx)
    .await?;
    let outcome = settle(&mut tx, users, request.operation_id).await?;
    tx.commit().await?;
    Ok(outcome)
}

/// Applies one stored cancel whose archive has arrived since, or whose import stopped.
///
/// Returns whether there was one that could be applied.
pub(crate) async fn settle_next(
    pool: &PgPool,
    users: &PlatformUsers,
) -> Result<bool, ReparseError> {
    let mut tx = pool.begin().await?;
    let next: Option<Uuid> = sqlx::query_scalar(
        "select c.operation_id from claude_archive.operation_cancels c
         join claude_archive.platform_operation_imports o on o.operation_id = c.operation_id
         order by c.requested_at, c.operation_id limit 1",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(operation_id) = next else {
        return Ok(false);
    };
    let outcome = settle(&mut tx, users, operation_id).await?;
    tx.commit().await?;
    Ok(outcome != CancelOutcome::Recorded)
}

/// Whether nobody waits for `run_id` any longer: it has operations, and each of them is cancelled.
pub(crate) async fn is_abandoned(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    owner: Option<&str>,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "select coalesce(bool_and(c.operation_id is not null), false)
         from claude_archive.platform_operation_imports o
         left join claude_archive.operation_cancels c
           on c.operation_id = o.operation_id and c.tenant_ref = $2
         where o.import_run_id = $1 and o.reported_at is null",
    )
    .bind(run_id)
    .bind(owner)
    .fetch_one(&mut **tx)
    .await
}

/// Decides about one stored cancel. It never waits for a running import.
async fn settle(
    tx: &mut Transaction<'_, Postgres>,
    users: &PlatformUsers,
    operation_id: Uuid,
) -> Result<CancelOutcome, ReparseError> {
    // Two operations of one import must not each see the other as still waiting.
    sqlx::query("select pg_advisory_xact_lock(hashtextextended('operation-cancel', 0))")
        .execute(&mut **tx)
        .await?;
    let operation: Option<(Uuid, Option<Uuid>, bool)> = sqlx::query_as(
        "select o.import_run_id, e.account_ref, o.reported_at is not null
         from claude_archive.platform_operation_imports o
         join claude_archive.exports e on e.export_id = o.export_id
         where o.operation_id = $1 for update of o",
    )
    .bind(operation_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((run_id, account, reported)) = operation else {
        return Ok(CancelOutcome::Recorded);
    };
    let tenant: Option<String> = sqlx::query_scalar(
        "select tenant_ref from claude_archive.operation_cancels where operation_id = $1",
    )
    .bind(operation_id)
    .fetch_optional(&mut **tx)
    .await?;
    let owner = account.and_then(|account| users.tenant_ref_of(account));
    let outcome = if reported || tenant.is_none() {
        CancelOutcome::Finished
    } else if tenant != owner {
        tracing::warn!(
            class = "foreign_cancel",
            "a cancel names an operation of another user"
        );
        CancelOutcome::Foreign
    } else {
        stop(tx, run_id, operation_id, owner.as_deref()).await?
    };
    if outcome != CancelOutcome::Recorded {
        sqlx::query("delete from claude_archive.operation_cancels where operation_id = $1")
            .bind(operation_id)
            .execute(&mut **tx)
            .await?;
    }
    Ok(outcome)
}

/// Ends the operation, and the import with it when no other operation waits for that.
async fn stop(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    operation_id: Uuid,
    owner: Option<&str>,
) -> Result<CancelOutcome, ReparseError> {
    if is_abandoned(tx, run_id, owner).await? {
        let state: Option<String> = sqlx::query_scalar(
            "select state from claude_archive.import_runs
             where run_id = $1 for update skip locked",
        )
        .bind(run_id)
        .fetch_optional(&mut **tx)
        .await?;
        match state.as_deref() {
            // The import runs. It looks for the request before each record and before its end.
            None => return Ok(CancelOutcome::Recorded),
            Some("completed" | "partial" | "failed" | "quarantined") => {
                return Ok(CancelOutcome::Finished);
            }
            Some("cancelled") => {}
            Some(_) => {
                sqlx::query(
                    "update claude_archive.import_runs
                     set state = 'cancelled', finished_at = now() where run_id = $1",
                )
                .bind(run_id)
                .execute(&mut **tx)
                .await?;
            }
        }
    }
    report_cancelled(tx, operation_id).await?;
    Ok(CancelOutcome::Cancelled)
}

/// Gives the operations that arrived after a cancel an import of their own.
///
/// The receipt binds an archive that is already here to its run. When that run was cancelled, the
/// operation waits for nothing, so it moves to a new run.
pub(crate) async fn restart_cancelled(pool: &PgPool) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let waiting: Option<(Uuid, Uuid)> = sqlx::query_as(
        "select o.import_run_id, o.export_id from claude_archive.platform_operation_imports o
         join claude_archive.import_runs r on r.run_id = o.import_run_id
         where o.reported_at is null and r.state = 'cancelled'
         order by o.created_at, o.operation_id limit 1 for update of o",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some((cancelled, export_id)) = waiting else {
        return Ok(false);
    };
    let run_id = Uuid::now_v7();
    sqlx::query(
        "insert into claude_archive.import_runs (run_id, export_id, state)
         values ($1, $2, 'received')",
    )
    .bind(run_id)
    .bind(export_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "update claude_archive.platform_operation_imports set import_run_id = $2
         where import_run_id = $1 and reported_at is null",
    )
    .bind(cancelled)
    .bind(run_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}
