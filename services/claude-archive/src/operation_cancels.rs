//! Consumption of Platform's cancels (`platform.operation.cancel_requested.v1`).
//!
//! Platform sends every cancel to every service that reads the command, so a cancel of an operation
//! that this service does not run is acknowledged like the others.

use ratatoskr_claude_archive::PlatformUsers;
use ratatoskr_claude_archive::operation_cancel::{self, CancelOutcome};
use ratatoskr_service_runtime::{BoxError, ConsumerSpec, Handler, Incoming, Outcome};
use sqlx::PgTransaction;

use crate::workers::ACK_WAIT;

/// The durable that Edge provisions for this consumer.
pub const DURABLE: &str = "ratatoskr_claude_operation_cancels";
/// The only subject of the durable.
pub const SUBJECT: &str = "cmd.platform.operation.cancel_requested.v1";

/// The durable as Edge provisions it.
#[must_use]
pub fn consumer() -> ConsumerSpec {
    ConsumerSpec::new("ratatoskr_commands", DURABLE, [SUBJECT], ACK_WAIT)
}

/// Stores a cancel and applies it as far as the state of the import allows.
#[derive(Debug, Clone)]
pub struct CancelHandler {
    /// The owners of the archive accounts.
    pub users: PlatformUsers,
}

impl Handler for CancelHandler {
    async fn handle(
        &self,
        transaction: &mut PgTransaction<'_>,
        message: &Incoming,
    ) -> Result<Outcome, BoxError> {
        let request = match operation_cancel::decode(&message.payload) {
            Ok(request) => request,
            Err(rejection) => {
                tracing::warn!(class = %rejection, "terminating a cancel");
                return Ok(Outcome::Rejected);
            }
        };
        Ok(
            match operation_cancel::record(transaction, &self.users, &request).await? {
                CancelOutcome::Cancelled | CancelOutcome::Recorded => Outcome::Applied,
                CancelOutcome::Finished | CancelOutcome::Foreign => Outcome::Skipped,
            },
        )
    }
}
