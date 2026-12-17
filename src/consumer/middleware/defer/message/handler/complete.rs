//! The retry timer that covers a deferred key, and the removal of completed
//! queue entries.
//!
//! A fire that completes queue entries writes the key's retry timer first.
//! Then it moves a [`Completed`] token into its result. The commit hook
//! removes the entries with the token, after settle committed the fire. An
//! abandoned fire drops the token, so the entries stay, and the retry timer
//! runs them again.
//!
//! The timer is at delay 0, or at the first backoff when the call of the
//! entry after the completed entries failed with a transient error. The
//! removal then sets the retry count of that entry to 1. A key has one retry
//! timer, so one write covers the completed entries and backs off the failed
//! one.

use tracing::{debug, warn};

use super::reload::FailedCall;
use super::{HandlerResult, MessageDeferHandler};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::calculate_backoff;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::DeferError;
use crate::consumer::middleware::defer::message::store::{
    MessageDeferStore, MessageRetryCompletionResult,
};
use crate::error::RetryAlert;
use crate::loader::MessageLoader;
use crate::state::retry::{Step, StepOutcome, retry_step};
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use crate::{Key, Offset};

/// The removal step, as its log events name it.
const REMOVE: Step<'static> = Step {
    action: "remove completed messages from the deferral queue",
    key: None,
    collection: None,
    on_rejection: "The store rejected the removal. The retry timer of the key fires again and \
                   repeats the removal.",
};

/// The entries of one key's defer queue, up to one offset, that a fire
/// completed, and the retry timer that the fire wrote for the entry after
/// them. Only a fire that wrote the key's retry timer makes it. The fire
/// moves it into its result, and the commit hook spends it on the removal. It
/// is not `Clone`, so a fire removes its entries at most once.
#[derive(Debug)]
pub struct Completed {
    key: Key,
    through: Offset,
    next: Next,
}

/// The retry timer that a fire wrote. It gives the retry count that the
/// removal sets for the entry after the completed entries.
#[derive(Debug)]
enum Next {
    /// The entry did not fail in this fire. Its retry count is 0.
    Fresh(Covered),
    /// The call of the entry failed in this fire. Its retry count is 1.
    Failed(BackedOff),
}

/// Shows that the key has a retry timer at delay 0. Only
/// [`MessageDeferHandler::cover`] makes it.
#[derive(Debug)]
struct Covered(());

/// Shows that the key has a retry timer at the first backoff of a failed
/// call. Only [`MessageDeferHandler::back_off`] makes it, and it consumes the
/// [`FailedCall`].
#[derive(Debug)]
struct BackedOff(());

#[cfg(test)]
impl Completed {
    /// A token for tests that classify results and need no removal.
    pub(crate) fn for_test(key: Key, through: Offset) -> Self {
        Self {
            key,
            through,
            next: Next::Fresh(Covered(())),
        }
    }
}

impl Next {
    /// The retry count of the entry after the completed entries.
    fn retry_count(&self) -> u32 {
        match self {
            Self::Fresh(Covered(())) => 0,
            Self::Failed(BackedOff(())) => 1,
        }
    }
}

impl<T, M, L, D> MessageDeferHandler<T, M, L, D>
where
    T: FallibleHandler,
    M: MessageDeferStore,
    L: MessageLoader,
    D: DeferralDecider,
{
    /// Returns `now + backoff(retry_count)`; used for scheduling timers.
    fn next_retry_time(&self, retry_count: u32) -> HandlerResult<CompactDateTime, T, M, L> {
        let delay = calculate_backoff(&self.config, retry_count);
        let now = CompactDateTime::now()?;
        Ok(now.add_duration(delay)?)
    }

    /// Schedules a `DeferredMessage` timer with backoff based on retry count.
    pub(super) async fn schedule_retry_timer<C: EventContext>(
        &self,
        context: &C,
        retry_count: u32,
    ) -> HandlerResult<(), T, M, L> {
        let fire_time = self.next_retry_time(retry_count)?;

        context
            .clear_and_schedule(fire_time, TimerType::DeferredMessage)
            .await
            .map_err(|e| DeferError::Timer(Box::new(e)))?;

        debug!(
            fire_time = %fire_time,
            retry_count = retry_count,
            topic = %self.topic,
            partition = self.partition,
            "Scheduled defer retry timer"
        );

        Ok(())
    }

    /// Writes the retry timer of `key` at delay 0. Returns the token that
    /// completes the entries up to `through`.
    ///
    /// The timer comes before the commit. Admission retires the fired
    /// trigger once a commit exists, so without this timer a crash after the
    /// commit leaves entries that no timer runs.
    pub(super) async fn cover<C: EventContext>(
        &self,
        context: &C,
        key: &Key,
        through: Offset,
    ) -> HandlerResult<Completed, T, M, L> {
        self.schedule_retry_timer(context, 0).await?;
        Ok(Completed {
            key: key.clone(),
            through,
            next: Next::Fresh(Covered(())),
        })
    }

    /// Writes the retry timer of `key` at the first backoff of the call that
    /// `failed`, the call after the entries up to `through`. Returns the token
    /// that completes those entries and gives the failed entry the retry
    /// count of a single reload that failed once.
    pub(super) async fn back_off<C: EventContext>(
        &self,
        context: &C,
        key: &Key,
        through: Offset,
        failed: FailedCall,
    ) -> HandlerResult<Completed, T, M, L> {
        self.schedule_retry_timer(context, 1).await?;
        debug!(
            key = %key,
            offset = failed.offset(),
            topic = %self.topic,
            partition = self.partition,
            "The call of a deferred message failed in a run, so the message waits for its first \
             backoff"
        );
        Ok(Completed {
            key: key.clone(),
            through,
            next: Next::Failed(BackedOff(())),
        })
    }

    /// Removes the entries that `completed` names. Only the commit hook
    /// calls it, after settle recorded the fire, when it could, and tried the
    /// trigger commit.
    ///
    /// The removal repeats until it succeeds or shutdown starts. A rejection
    /// or shutdown leaves the entries to the retry timer of the key. That
    /// fire meets the head again, and its own hook repeats the removal. An
    /// empty queue clears the retry timer.
    pub(super) async fn complete<C: EventContext>(&self, context: &C, completed: Completed) {
        let Completed { key, through, next } = completed;
        let step = Step {
            key: Some(&key),
            ..REMOVE
        };

        // This guard is required. Settle fires the hooks of an invalidated
        // context with no promote and no record. That context reports
        // shutdown, so the removal stops before its first try.
        let removed = retry_step(
            &RetryAlert::default(),
            || context.is_shutdown(),
            step,
            || {
                self.store
                    .complete_through(&key, through, next.retry_count())
            },
        )
        .await;
        if !matches!(
            removed,
            StepOutcome::Done(MessageRetryCompletionResult::Completed)
        ) {
            return;
        }

        if let Err(error) = context.clear_scheduled(TimerType::DeferredMessage).await {
            warn!(
                key = %key,
                topic = %self.topic,
                partition = self.partition,
                "Prosody cannot clear the retry timer of an empty deferral queue: {error:#}. The \
                 timer fires once, finds no message, and deletes the key."
            );
        }
    }
}
