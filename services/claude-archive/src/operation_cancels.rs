//! Consumption of Platform's cancels (`platform.operation.cancel_requested.v1`).
//!
//! Platform sends every cancel to every service that reads the command, so a cancel of an operation
//! that this service does not run is acknowledged like the others.

use std::future::Future;

use async_nats::jetstream::AckKind;
use ratatoskr_claude_archive::PlatformUsers;
use ratatoskr_claude_archive::operation_cancel::{self, CancelOutcome};

use crate::durable::{Durable, DurableError, DurableSpec, Handler, NAK_DELAY, consume};

/// The durable that Edge provisions for this consumer.
pub const DURABLE: DurableSpec = DurableSpec {
    stream: "ratatoskr_commands",
    name: "ratatoskr_claude_operation_cancels",
    filter_subject: "cmd.platform.operation.cancel_requested.v1",
};

/// Totals from one consumer session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CancelsSummary {
    /// Operations that were reported cancelled.
    pub cancelled: u64,
    /// Requests that wait for a running import or for an archive.
    pub recorded: u64,
    /// Requests for an operation that had ended or that belongs to another user.
    pub ignored: u64,
    /// Messages that could never be valid and were terminated.
    pub terminated: u64,
    /// Messages left for redelivery after a database failure.
    pub retried: u64,
}

struct Cancels<'a> {
    pool: &'a sqlx::PgPool,
    users: &'a PlatformUsers,
    summary: CancelsSummary,
}

impl Handler for Cancels<'_> {
    async fn handle(&mut self, payload: &[u8]) -> AckKind {
        let request = match operation_cancel::decode(payload) {
            Ok(request) => request,
            Err(rejection) => {
                tracing::warn!(class = %rejection, "terminating a cancel");
                self.summary.terminated += 1;
                return AckKind::Term;
            }
        };
        let Ok(outcome) = operation_cancel::record(self.pool, self.users, &request).await else {
            self.summary.retried += 1;
            tracing::error!("leaving a cancel for redelivery");
            return AckKind::Nak(Some(NAK_DELAY));
        };
        match outcome {
            CancelOutcome::Cancelled => self.summary.cancelled += 1,
            CancelOutcome::Recorded => self.summary.recorded += 1,
            CancelOutcome::Finished | CancelOutcome::Foreign => self.summary.ignored += 1,
        }
        AckKind::Ack
    }
}

/// Runs the pull loop until `shutdown` resolves.
///
/// A cancel is acknowledged after it is stored. A message that can never be valid is terminated,
/// and a database failure is redelivered after a short delay.
///
/// # Errors
///
/// [`DurableError`] when the durable was deleted or the message stream ended without a shutdown
/// request.
pub async fn consume_operation_cancels(
    consumer: &Durable,
    pool: &sqlx::PgPool,
    users: &PlatformUsers,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<CancelsSummary, DurableError> {
    let mut handler = Cancels {
        pool,
        users,
        summary: CancelsSummary::default(),
    };
    consume(consumer, shutdown, &mut handler).await?;
    Ok(handler.summary)
}
