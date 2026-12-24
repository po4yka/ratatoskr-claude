//! Consumption of Knowledge's deletion acknowledgements (XR-021 CONTRACTS.md R5-11 rule 4).
//!
//! Knowledge answers every applied or refused `ai_archive.subject.tombstoned.v1` with
//! `knowledge.deletion.acknowledged.v1`, and the pump publishes the tombstone again until that
//! answer arrives. An acknowledgement that names no tombstone of this service changes nothing.

use ratatoskr_claude_archive::deletion_ack::{self, Acknowledgement};
use ratatoskr_service_runtime::{BoxError, ConsumerSpec, Handler, Incoming, Outcome};
use sqlx::PgTransaction;

use crate::workers::ACK_WAIT;

/// The durable that Edge provisions for this consumer (XR-021 CONTRACTS.md R5-11 rule 3).
pub const DURABLE: &str = "ratatoskr_claude_deletion_acks";
/// The only subject of the durable.
pub const SUBJECT: &str = "evt.knowledge.deletion.acknowledged.v1";

/// The durable as Edge provisions it.
#[must_use]
pub fn consumer() -> ConsumerSpec {
    ConsumerSpec::new("ratatoskr_events", DURABLE, [SUBJECT], ACK_WAIT)
}

/// Records an acknowledgement on the tombstone that it names.
#[derive(Debug, Clone, Copy)]
pub struct AckHandler;

impl Handler for AckHandler {
    async fn handle(
        &self,
        transaction: &mut PgTransaction<'_>,
        message: &Incoming,
    ) -> Result<Outcome, BoxError> {
        let acknowledgement = match deletion_ack::decode(&message.payload) {
            Ok(acknowledgement) => acknowledgement,
            Err(rejection) => {
                tracing::warn!(class = %rejection, "terminating a deletion acknowledgement");
                return Ok(Outcome::Rejected);
            }
        };
        Ok(
            match deletion_ack::acknowledge(transaction, &acknowledgement).await? {
                Acknowledgement::Recorded => Outcome::Applied,
                Acknowledgement::AlreadyRecorded | Acknowledgement::Unknown => Outcome::Skipped,
            },
        )
    }
}
