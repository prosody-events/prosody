//! Message, trigger, and timer fixtures for middleware tests.

use super::*;
use crate::subsystem::SubsystemName;

/// Wraps `value` in a `ConsumerMessage` holding a fresh capacity permit.
///
/// Surfaces the (never-in-practice) permit-acquisition failure rather than
/// swallowing it, per the testing rules.
pub fn create_test_message_from<P>(
    value: ConsumerMessageValue<P>,
) -> color_eyre::Result<ConsumerMessage<P>> {
    create_answering_message(value, None)
}

/// [`create_test_message_from`] as the reader for `responder` builds it. The
/// message answers a request in `value` only when the request awaits
/// `responder`.
pub fn create_answering_message<P>(
    value: ConsumerMessageValue<P>,
    responder: Option<&SubsystemName>,
) -> color_eyre::Result<ConsumerMessage<P>> {
    let semaphore = Arc::new(Semaphore::new(10));
    let permit = semaphore.try_acquire_owned()?;
    Ok(ConsumerMessage::from_decoded(
        Arc::new(value),
        responder,
        Span::current(),
        permit,
    ))
}

/// [`create_test_message_from`] over the default value (topic `test-topic`,
/// partition 0, offset 0, key `test-key`).
pub fn create_test_message() -> color_eyre::Result<ConsumerMessage<Value>> {
    create_test_message_from(ConsumerMessageValue::default())
}

/// A trigger with the given key, fire time (seconds), and type.
#[must_use]
pub fn create_test_trigger_with(key: &str, time: u32, timer_type: TimerType) -> Trigger {
    Trigger::for_testing(Arc::from(key), CompactDateTime::from(time), timer_type)
}

/// Guard recording whether the trigger committed or aborted.
pub struct RecordingTimerGuard {
    committed: Arc<AtomicUsize>,
    aborted: Arc<AtomicUsize>,
}

impl Uncommitted for RecordingTimerGuard {
    async fn commit(self) {
        self.committed.fetch_add(1, Ordering::SeqCst);
    }

    async fn abort(self) {
        self.aborted.fetch_add(1, Ordering::SeqCst);
    }
}

/// Minimal [`UncommittedTimer`](crate::timers::UncommittedTimer) over a fixed
/// trigger, so a timer dispatch can run through `EventHandler::on_timer` and
/// its settle sequence. Returns `(timer, committed, aborted)` counters.
pub struct RecordingTimer {
    trigger: Trigger,
    committed: Arc<AtomicUsize>,
    aborted: Arc<AtomicUsize>,
}

impl RecordingTimer {
    /// A timer over `trigger` plus its shared commit/abort counters.
    #[must_use]
    pub fn new(trigger: Trigger) -> (Self, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let committed = Arc::new(AtomicUsize::new(0));
        let aborted = Arc::new(AtomicUsize::new(0));
        (
            Self {
                trigger,
                committed: committed.clone(),
                aborted: aborted.clone(),
            },
            committed,
            aborted,
        )
    }
}

impl Keyed for RecordingTimer {
    type Key = Key;

    fn key(&self) -> &Self::Key {
        &self.trigger.key
    }
}

impl Uncommitted for RecordingTimer {
    async fn commit(self) {
        self.committed.fetch_add(1, Ordering::SeqCst);
    }

    async fn abort(self) {
        self.aborted.fetch_add(1, Ordering::SeqCst);
    }
}

impl UncommittedTimer for RecordingTimer {
    type CommitGuard = RecordingTimerGuard;

    fn time(&self) -> CompactDateTime {
        self.trigger.time
    }

    fn timer_type(&self) -> TimerType {
        self.trigger.timer_type
    }

    fn span(&self) -> Span {
        Span::current()
    }

    fn into_inner(self) -> (Trigger, Self::CommitGuard) {
        let guard = RecordingTimerGuard {
            committed: self.committed.clone(),
            aborted: self.aborted.clone(),
        };
        (self.trigger, guard)
    }
}

/// [`create_test_trigger_with`] over defaults: `test-key`, t=1000, default
/// type.
#[must_use]
pub fn create_test_trigger() -> Trigger {
    create_test_trigger_with("test-key", 1000, TimerType::default())
}

/// Outcome a scripted defer `OutcomeHandler` returns for its next dispatch.
#[derive(Clone, Copy, Debug)]
pub enum HandlerOutcome {
    /// Handler succeeds.
    Success,
    /// Handler fails with a permanent error.
    Permanent,
    /// Handler fails with a transient error.
    Transient,
}

impl HandlerOutcome {
    /// The `FallibleHandler` result this outcome dictates.
    pub fn into_result(self) -> Result<(), OutcomeError> {
        match self {
            Self::Success => Ok(()),
            Self::Permanent => Err(OutcomeError::Permanent),
            Self::Transient => Err(OutcomeError::Transient),
        }
    }
}

/// Error a scripted [`HandlerOutcome`] dictates. Two variants only: the defer
/// suites never script a Terminal failure (the old struct's dead Terminal arm
/// was unreachable on both sides).
#[derive(Clone, Copy, Debug, Error)]
pub enum OutcomeError {
    /// A permanent handler failure.
    #[error("permanent test error")]
    Permanent,
    /// A transient handler failure.
    #[error("transient test error")]
    Transient,
}

impl ClassifyError for OutcomeError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Permanent => ErrorCategory::Permanent,
            Self::Transient => ErrorCategory::Transient,
        }
    }
}

/// One-shot outcome slot shared by the defer `OutcomeHandler`s: the harness
/// sets the next outcome before each dispatch; taking it defaults to
/// [`HandlerOutcome::Success`].
#[derive(Clone, Debug, Default)]
pub struct OutcomeSlot(Arc<Mutex<Option<HandlerOutcome>>>);

impl OutcomeSlot {
    /// Queues the outcome for the next dispatch.
    pub fn set(&self, outcome: HandlerOutcome) {
        *self.0.lock() = Some(outcome);
    }

    /// Takes the queued outcome, defaulting to Success when none was set.
    #[must_use]
    pub fn take(&self) -> HandlerOutcome {
        self.0.lock().take().unwrap_or(HandlerOutcome::Success)
    }
}
