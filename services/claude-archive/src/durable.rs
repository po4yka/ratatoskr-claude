//! The pull loop of a durable that Edge provisions, shared by the consumers of this service.

use std::future::Future;
use std::time::Duration;

use async_nats::jetstream;
use async_nats::jetstream::AckKind;
use async_nats::jetstream::consumer::pull::MessagesErrorKind;
use futures_util::StreamExt as _;

/// The attached durable.
pub type Durable = jetstream::consumer::Consumer<jetstream::consumer::pull::Config>;

/// The acknowledgement wait Edge provisions for every durable of this service.
const ACK_WAIT: Duration = Duration::from_secs(30);
/// How long a transiently failed message waits before redelivery.
pub(crate) const NAK_DELAY: Duration = Duration::from_secs(2);
/// Pause after a recoverable stream error, so a broken connection cannot spin the loop.
const RETRY_PAUSE: Duration = Duration::from_secs(1);

/// The durable a consumer expects.
#[derive(Debug, Clone, Copy)]
pub struct DurableSpec {
    /// The stream the durable belongs to.
    pub stream: &'static str,
    /// The name of the durable.
    pub name: &'static str,
    /// The only subject the durable is filtered to.
    pub filter_subject: &'static str,
}

/// Why a consumer could not start or had to stop.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DurableError {
    /// The broker refused the durable lookup, or the durable does not match its spec.
    #[error("the consumer cannot use JetStream: {0}")]
    Bus(String),
    /// The message stream ended without a shutdown request.
    #[error("the consumer stopped without a shutdown request")]
    Stopped,
}

impl DurableSpec {
    /// Opens the durable and verifies its filter, acknowledgement policy and wait.
    ///
    /// # Errors
    ///
    /// [`DurableError::Bus`] when the durable is absent or differs from its spec. This client never
    /// creates a consumer: that could widen a compromised identity's filter.
    pub async fn attach(&self, context: &jetstream::Context) -> Result<Durable, DurableError> {
        let consumer = context
            .get_consumer_from_stream(self.name, self.stream)
            .await
            .map_err(|error| DurableError::Bus(error.to_string()))?;
        let config = &consumer.cached_info().config;
        if config.durable_name.as_deref() != Some(self.name)
            || config.filter_subject != self.filter_subject
            || config.ack_policy != jetstream::consumer::AckPolicy::Explicit
            || config.ack_wait != ACK_WAIT
            || config.deliver_subject.is_some()
        {
            return Err(DurableError::Bus(format!(
                "the Edge-provisioned durable {} is mismatched",
                self.name
            )));
        }
        Ok(consumer)
    }
}

/// What a consumer does with one message.
pub(crate) trait Handler: Send {
    /// Handles the payload and says how the delivery is settled.
    fn handle(&mut self, payload: &[u8]) -> impl Future<Output = AckKind> + Send;
}

/// Gives every message to `handler` and settles it as the answer says, until `shutdown` resolves.
///
/// # Errors
///
/// [`DurableError`] when the durable was deleted or the message stream ended without a shutdown
/// request.
pub(crate) async fn consume(
    consumer: &Durable,
    shutdown: impl Future<Output = ()> + Send,
    handler: &mut impl Handler,
) -> Result<(), DurableError> {
    let mut messages = consumer
        .messages()
        .await
        .map_err(|error| DurableError::Bus(error.to_string()))?;
    tokio::pin!(shutdown);
    loop {
        let next = tokio::select! {
            biased;
            () = &mut shutdown => return Ok(()),
            next = messages.next() => next,
        };
        let message = match next {
            None => return Err(DurableError::Stopped),
            Some(Ok(message)) => message,
            Some(Err(error)) => {
                if matches!(
                    error.kind(),
                    MessagesErrorKind::ConsumerDeleted | MessagesErrorKind::PushBasedConsumer
                ) {
                    return Err(DurableError::Bus(error.to_string()));
                }
                tracing::warn!("the message stream of a consumer reported a recoverable error");
                tokio::select! {
                    biased;
                    () = &mut shutdown => return Ok(()),
                    () = tokio::time::sleep(RETRY_PAUSE) => {}
                }
                continue;
            }
        };
        let answer = handler.handle(&message.payload).await;
        if message.ack_with(answer).await.is_err() {
            tracing::warn!("a message could not be settled with the broker");
        }
    }
}
