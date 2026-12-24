//! Consumption of Knowledge's deletion acknowledgements (XR-021 CONTRACTS.md R5-11 rule 4).
//!
//! Knowledge answers every applied or refused `ai_archive.subject.tombstoned.v1` with
//! `knowledge.deletion.acknowledged.v1`, and the pump publishes the tombstone again until that
//! answer arrives. The durable `ratatoskr_claude_deletion_acks` is provisioned by Edge on the
//! events stream; this consumer only verifies it, and an acknowledgement that names no tombstone of
//! this service is acknowledged to the broker and ignored.

use std::future::Future;

use async_nats::jetstream::AckKind;
use ratatoskr_claude_archive::deletion_ack::{self, Acknowledgement};

use crate::durable::{Durable, DurableError, DurableSpec, Handler, NAK_DELAY, consume};

/// The durable that Edge provisions for this consumer (XR-021 CONTRACTS.md R5-11 rule 3).
pub const DURABLE: DurableSpec = DurableSpec {
    stream: "ratatoskr_events",
    name: "ratatoskr_claude_deletion_acks",
    filter_subject: "evt.knowledge.deletion.acknowledged.v1",
};

/// Totals from one consumer session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AcksSummary {
    /// Acknowledgements that ended the resend of one of this service's tombstones.
    pub recorded: u64,
    /// Acknowledgements for no tombstone of this service, or repeating one already recorded.
    pub ignored: u64,
    /// Messages that could never be valid and were terminated.
    pub terminated: u64,
    /// Messages left for redelivery after a database failure.
    pub retried: u64,
}

struct Acks<'a> {
    pool: &'a sqlx::PgPool,
    summary: AcksSummary,
}

impl Handler for Acks<'_> {
    async fn handle(&mut self, payload: &[u8]) -> AckKind {
        let acknowledgement = match deletion_ack::decode(payload) {
            Ok(acknowledgement) => acknowledgement,
            Err(rejection) => {
                tracing::warn!(class = %rejection, "terminating a deletion acknowledgement");
                self.summary.terminated += 1;
                return AckKind::Term;
            }
        };
        match deletion_ack::acknowledge(self.pool, &acknowledgement).await {
            Ok(Acknowledgement::Recorded) => {
                self.summary.recorded += 1;
                AckKind::Ack
            }
            Ok(Acknowledgement::AlreadyRecorded | Acknowledgement::Unknown) => {
                self.summary.ignored += 1;
                AckKind::Ack
            }
            Err(_) => {
                self.summary.retried += 1;
                tracing::error!("leaving a deletion acknowledgement for redelivery");
                AckKind::Nak(Some(NAK_DELAY))
            }
        }
    }
}

/// Runs the pull loop until `shutdown` resolves.
///
/// An acknowledgement is acknowledged to the broker after its outcome is committed, or when it
/// names no tombstone of this service. A message that can never be valid is terminated, and a
/// database failure is redelivered after a short delay (XR-021 CONTRACTS.md S02 rule 7).
///
/// # Errors
///
/// [`DurableError`] when the durable was deleted or the message stream ended without a shutdown
/// request.
pub async fn consume_deletion_acks(
    consumer: &Durable,
    pool: &sqlx::PgPool,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<AcksSummary, DurableError> {
    let mut handler = Acks {
        pool,
        summary: AcksSummary::default(),
    };
    consume(consumer, shutdown, &mut handler).await?;
    Ok(handler.summary)
}
