use std::cmp::min;
use std::fmt::{self, Display, Formatter};
use std::future::Future;
use std::time::Duration;

use humantime::format_duration;
use rand::RngExt;
use tracing::Level;

use super::{RetryHandler, RetryWaitResult, wait_with_cancellation};
use crate::Offset;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::{ClassifyError, ErrorCategory, next_attempt, recovery_owns};
use crate::error::{RetryAlert, log_at};
use crate::timers::Trigger;

/// How [`RetryHandler::run`] resolved the final retry attempt.
/// The run method owns apply hooks for non-final attempts.
///
/// - [`Resolution::Commit`] — the final attempt is final from the inner's POV:
///   success, `Permanent`, or `Transient` after `max_retries`. The outer routes
///   this through `settle`, which records a marker only for success or
///   `Permanent` (a `Transient` exhaustion commits the offset with no marker)
///   and fires `after_commit` on the inner with this `Result<O, E>`.
/// - [`Resolution::Abort`] — the final attempt was cut short (shutdown
///   mid-loop, or a `Terminal` error) and this dispatch will be redelivered.
///   The marker must NOT advance, and the inner sees `after_abort(Err(error))`.
pub(super) enum Resolution<O, E> {
    Commit(Result<O, E>),
    Abort(E),
}

/// A failed attempt that a retry layer logs.
pub(super) struct Failure<'a, E> {
    attempt: u32,
    error: &'a E,
    next: Next,
    layer: Layer<'a>,
}

/// What a retry layer does after a failed attempt.
#[derive(Clone, Copy)]
enum Next {
    /// Retry after this delay.
    Retry(Duration),
    /// Stop, because the attempt was the last one allowed.
    GiveUp,
    /// Stop, because the error is `Permanent`.
    Skip,
    /// Stop, because the error is `Terminal`.
    Abort,
}

/// The kind of event that failed.
#[derive(Clone, Copy)]
enum Event {
    Message,
    Timer,
}

/// Which retry layer runs an event. It sets the retry limit and who owns the
/// failure's outcome.
#[derive(Clone, Copy)]
pub(super) enum Layer<'a> {
    /// A `FallibleHandler` layer. It retries a `Transient` error up to
    /// `max_retries` times, then returns the error to an outer layer.
    Inner { max_retries: u32 },

    /// The `EventHandler` layer. It retries a `Transient` error without a
    /// limit and discards a failed event. The first `Terminal` abort of this
    /// kind of event in the partition raises this alert.
    Outermost(&'a RetryAlert),
}

impl<E: ClassifyError> Failure<'_, E> {
    /// Returns the level for this failure. A release of the partition is no
    /// failure, and one warning reports it for the whole assignment. So it logs
    /// at debug, and the alert stays unused for a real failure.
    fn level(&self) -> Level {
        if self.error.released().is_some() {
            return Level::DEBUG;
        }
        match (self.next, self.layer) {
            (Next::Retry(_), _) => Level::WARN,
            // The outer layer owns the outcome and logs it.
            (_, Layer::Inner { .. }) => Level::DEBUG,
            (Next::Abort, Layer::Outermost(aborts)) => aborts.level(ErrorCategory::Terminal),
            (Next::GiveUp | Next::Skip, Layer::Outermost(_)) => Level::ERROR,
        }
    }
}

impl Display for Event {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Message => "message",
            Self::Timer => "timer",
        })
    }
}

impl<E: ClassifyError + Display> Failure<'_, E> {
    /// Writes the error, then what Prosody does next.
    fn describe(&self, event: Event) -> impl Display {
        fmt::from_fn(move |f| {
            let Self {
                attempt,
                error,
                next,
                layer,
            } = self;
            if let (Next::Abort, Some(release)) = (next, error.released()) {
                return write!(
                    f,
                    "Prosody dropped this {event}, because {release}. The next owner of the \
                     partition processes the {event} again. No action is needed. Error: {error:#}"
                );
            }
            write!(f, "Prosody cannot process this {event}: {error:#}. ")?;
            match (next, layer, event) {
                (Next::Retry(delay), ..) => {
                    write!(f, "Prosody retries in {}.", format_duration(*delay))
                }
                (_, Layer::Inner { .. }, _) => write!(
                    f,
                    "Prosody stops after {attempt} attempts and returns the error to the outer \
                     middleware."
                ),
                (Next::GiveUp, ..) => {
                    write!(
                        f,
                        "Prosody stops after {attempt} attempts and skips the {event}."
                    )
                }
                (Next::Skip, ..) => write!(
                    f,
                    "The error is permanent, so Prosody skips the {event} and does not retry it."
                ),
                (Next::Abort, _, Event::Message) => f.write_str(
                    "A retry cannot fix this error, so Prosody commits no later offsets for this \
                     partition. Fix the cause, then restart the consumer.",
                ),
                (Next::Abort, _, Event::Timer) => f.write_str(
                    "A retry cannot fix this error, so Prosody stops this attempt and keeps the \
                     timer. Fix the cause, then restart the consumer to run the timer again.",
                ),
            }
        })
    }
}

impl<T> RetryHandler<T> {
    /// Calculates the sleep time for a given retry attempt.
    pub(super) fn sleep_time(&self, attempt: u32) -> Duration {
        let exp_backoff = min(
            2u64.saturating_pow(attempt)
                .saturating_mul(self.base_delay_millis),
            self.max_delay_millis,
        );

        // `random_range` panics on an empty range: a sub-millisecond base delay
        // (or zero max delay) truncates `exp_backoff` to 0, so clamp the bound.
        let jitter = rand::rng().random_range(0..exp_backoff.max(1));
        Duration::from_millis(jitter)
    }

    /// Drives a single dispatch (message or timer) through the retry loop and
    /// returns a [`Resolution`] describing how the **final attempt** should
    /// be handled by the outer layer.
    ///
    /// The [`Layer`] sets the retry limit. An inner layer resolves to
    /// `Commit(Err)` after its last retry, so an outer DLQ middleware can take
    /// over.
    ///
    /// **Apply-hook responsibility split:**
    ///
    /// - For every **non-final** attempt (Transient error followed by a real
    ///   retry within this session), this loop fires `apply_abort(Err(error))`
    ///   on the inner — the inner saw an invocation that returned, and per the
    ///   per-invocation apply-hook contract that attempt is non-final (another
    ///   invocation of the inner is coming), so `after_abort` is the matching
    ///   hook. That hook receives the EXPIRED pre-verb context (the reset has
    ///   already opened the next attempt), so its keyed-state ops error
    ///   `Terminated`. A mid-loop commit of the failed attempt's overlay
    ///   cannot become durable.
    /// - For the **final** attempt (the one whose outcome populates the
    ///   returned `Resolution`), this loop does not fire any apply hook on the
    ///   inner. The outer call site is responsible for that one.
    pub(super) async fn run<C, E, O, F, Fut, A, AFut>(
        &self,
        context: C,
        demand_type: DemandType,
        layer: Layer<'_>,
        mut invoke: F,
        mut apply_abort: A,
        log: impl Fn(&Failure<'_, E>),
    ) -> (Resolution<O, E>, C)
    where
        C: EventContext,
        E: ClassifyError,
        F: FnMut(C, DemandType) -> Fut,
        Fut: Future<Output = Result<O, E>>,
        A: FnMut(C, E) -> AFut,
        AFut: Future<Output = ()>,
    {
        // `run` owns the current dispatch view and drives it across attempt
        // boundaries. It returns the context of the final attempt. For a
        // retried event, that context is a new redispatched `Arc`. The outer
        // layer settles on it, not on the original context, which the
        // framework may invalidate.
        let mut current = context;
        let mut attempt: u32 = 0;
        loop {
            attempt = attempt.saturating_add(1);
            // Attempt `n` adds `n - 1` retries to the incoming demand.
            let demand = demand_type.retried(attempt - 1);
            let error = match invoke(current.clone(), demand).await {
                Ok(output) => return (Resolution::Commit(Ok(output)), current),
                Err(error) => error,
            };

            // Only abort on shutdown. Message cancellation is treated as transient.
            // Shutdown returns Abort *without* firing apply_abort here — the
            // outer layer will fire the inner's after_abort exactly once for
            // this final attempt.
            if current.is_shutdown() {
                return (Resolution::Abort(error), current);
            }

            match error.classify_error() {
                ErrorCategory::Transient => {
                    if matches!(layer, Layer::Inner { max_retries } if attempt > max_retries) {
                        log(&Failure {
                            attempt,
                            error: &error,
                            next: Next::GiveUp,
                            layer,
                        });
                        // Final attempt: outer layer fires the apply hook.
                        return (Resolution::Commit(Err(error)), current);
                    }
                    let sleep_time = self.sleep_time(attempt);
                    log(&Failure {
                        attempt,
                        error: &error,
                        next: Next::Retry(sleep_time),
                        layer,
                    });
                    // Sleep BEFORE firing the per-attempt apply hook. If
                    // shutdown intervenes during the sleep, this attempt
                    // becomes the final attempt of the session and the
                    // outer's after_abort is the only apply-hook firing —
                    // we must not double-fire here.
                    if wait_with_cancellation(&current, sleep_time).await
                        == RetryWaitResult::Shutdown
                    {
                        return (Resolution::Abort(error), current);
                    }
                    // Clone the stale view. `next_attempt` then restores the
                    // stage, discards the dirty overlay, opens the next
                    // attempt, and returns the view of attempt N+1. The hook
                    // gets the expired clone, so a `commit()` from it fails
                    // `Terminated`. This attempt was not final, so
                    // `after_abort` is the matching hook. Message cancellation
                    // counts as transient.
                    let expired = current.clone();
                    current = next_attempt(current).await;
                    // The reset waited for each step of the failed attempt,
                    // also a commit that gave the event to recovery after its
                    // decision write. Such an event abandons, so no handler
                    // call runs for it again.
                    if recovery_owns(&current) {
                        return (Resolution::Abort(error), current);
                    }
                    apply_abort(expired, error).await;
                }
                ErrorCategory::Permanent => {
                    log(&Failure {
                        attempt,
                        error: &error,
                        next: Next::Skip,
                        layer,
                    });
                    return (Resolution::Commit(Err(error)), current);
                }
                ErrorCategory::Terminal => {
                    log(&Failure {
                        attempt,
                        error: &error,
                        next: Next::Abort,
                        layer,
                    });
                    return (Resolution::Abort(error), current);
                }
            }
        }
    }

    /// Logs a failed message attempt.
    pub(super) fn log_message<E: ClassifyError + Display>(
        &self,
        key: &str,
        offset: Offset,
        failure: &Failure<'_, E>,
    ) {
        log_at!(
            failure.level(),
            topic = %self.topic,
            partition = self.partition,
            key,
            offset,
            attempt = failure.attempt,
            "{}",
            failure.describe(Event::Message)
        );
    }

    /// Logs a failed timer attempt.
    pub(super) fn log_timer<E: ClassifyError + Display>(
        &self,
        trigger: &Trigger,
        failure: &Failure<'_, E>,
    ) {
        log_at!(
            failure.level(),
            topic = %self.topic,
            partition = self.partition,
            key = %trigger.key,
            fire_time = %trigger.time,
            timer_type = ?trigger.timer_type,
            attempt = failure.attempt,
            "{}",
            failure.describe(Event::Timer)
        );
    }
}
