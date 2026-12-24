//! Outbox relay: publish with bounded backoff and dead-lettering.

use jiff::Timestamp;
use tracing::Instrument;
use uuid::Uuid;

use crate::{DeadLetterQueue, DeliveryState, MessagingError, Outbox, PublishContext, Publisher};

/// Retry and dead-letter policy for [`relay_once`].
#[derive(Clone, Debug)]
pub struct RelayConfig {
    pub batch: usize,
    /// Attempts after which a message is moved to the dead-letter queue.
    pub max_attempts: u32,
    pub base_backoff: std::time::Duration,
    pub max_backoff: std::time::Duration,
}

impl Default for RelayConfig {
    fn default() -> Self {
        Self {
            batch: 32,
            max_attempts: 8,
            base_backoff: std::time::Duration::from_secs(2),
            max_backoff: std::time::Duration::from_secs(300),
        }
    }
}

/// Outcome of one relay pass.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RelayOutcome {
    pub published: usize,
    pub retried: usize,
    pub dead_lettered: usize,
}

/// Publishes one due batch of outbox messages.
///
/// Successful messages are acknowledged and marked published. Failures are
/// rescheduled with exponential backoff and full jitter, or buried in the
/// dead-letter queue once the attempt budget is exhausted. A broker outage
/// therefore never loses a message.
pub async fn relay_once(
    outbox: &dyn Outbox,
    dead_letters: &dyn DeadLetterQueue,
    publisher: &dyn Publisher,
    config: &RelayConfig,
) -> Result<RelayOutcome, MessagingError> {
    let mut outcome = RelayOutcome::default();
    for message in outbox.pending(config.batch).await? {
        let context = PublishContext::from(&message);
        let traceparent = context.headers.get("traceparent").map(String::as_str);
        let tracestate = context.headers.get("tracestate").map(String::as_str);
        let publish =
            publisher
                .publish(&context, &message.payload)
                .instrument(tracing::info_span!(
                    "outbox.publish",
                    message_id = %message.id,
                    topic = %message.topic,
                    tenant = message.tenant.as_deref(),
                    attempt = context.attempt,
                    traceparent = traceparent,
                    tracestate = tracestate,
                ));
        match publish.await {
            Ok(()) => {
                publisher.ack(message.id).await?;
                outbox.mark_published(message.id).await?;
                outcome.published += 1;
            }
            Err(error) => {
                let attempts = message.attempts.saturating_add(1);
                let failure = error.redacted_summary();
                if attempts >= config.max_attempts {
                    let mut dead_letter = message.clone();
                    dead_letter.state = DeliveryState::DeadLettered;
                    dead_letter.attempts = attempts;
                    dead_letter.next_attempt_at = None;
                    dead_letter.last_error = Some(failure.clone());
                    dead_letters.bury(&dead_letter, &failure).await?;
                    outbox.mark_dead_lettered(message.id, &failure).await?;
                    outcome.dead_lettered += 1;
                } else {
                    let delay = retry_delay(attempts, config);
                    let next = Timestamp::now()
                        .saturating_add(jiff::SignedDuration::from_millis(
                            i64::try_from(delay.as_millis()).unwrap_or(i64::MAX),
                        ))
                        .unwrap_or(Timestamp::MAX);
                    outbox
                        .mark_failed_with(message.id, Some(next), &failure)
                        .await?;
                    outcome.retried += 1;
                }
            }
        }
    }
    Ok(outcome)
}

fn retry_delay(attempt: u32, config: &RelayConfig) -> std::time::Duration {
    let exponent = attempt.saturating_sub(1).min(31);
    let ceiling = config
        .base_backoff
        .saturating_mul(1u32 << exponent)
        .min(config.max_backoff);
    let ceiling_millis = u64::try_from(ceiling.as_millis())
        .unwrap_or(u64::MAX)
        .max(1);
    // Full jitter from a UUID: avoids another RNG dependency while spreading
    // retries of messages that failed in the same relay pass.
    let jitter = (Uuid::new_v4().as_u128() & u128::from(u64::MAX)) as u64;
    std::time::Duration::from_millis(jitter % ceiling_millis)
}
