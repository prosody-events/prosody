//! The cancel signal of the end of an attempt, and the clock that fires it.

use crate::consumer::event_context::EventContext;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::select;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until};

/// The cancel signal of one step. A step that gets it should stop soon. An
/// error that a step returns after the signal fired classifies `Transient`,
/// because its result is unknown.
#[derive(Clone, Copy)]
pub struct Signal<'a>(&'a Clock);

/// The clock of one run of the phases. It lives on the attempt's future, so
/// it allocates nothing.
#[derive(Default)]
pub(crate) struct Clock {
    fired: AtomicBool,
    notify: Notify,
}

impl Signal<'_> {
    /// Returns `true` once the signal fired.
    #[must_use]
    pub fn should_cancel(&self) -> bool {
        self.0.fired.load(Ordering::Acquire)
    }

    /// Completes when the signal fires.
    pub async fn on_cancel(&self) {
        let notified = self.0.notify.notified();
        if !self.should_cancel() {
            notified.await;
        }
    }
}

impl Clock {
    /// The signal that this clock fires.
    pub(crate) fn signal(&self) -> Signal<'_> {
        Signal(self)
    }

    /// Runs `work` to its end and fires the signal at the phase floor, or at
    /// shutdown, whichever comes first.
    ///
    /// The phase floor is the later of the attempt's cancel and `floor` after
    /// the start of `work`. So a handler that used its whole budget still gets
    /// `floor` for its phases. One clock covers the stage and both phases at
    /// the end of an attempt, so an attempt takes at most its budget plus one
    /// floor before that signal. The caller pins `work`, so the attempt's
    /// future holds it once.
    pub(crate) async fn watch<C, F>(
        &self,
        context: &C,
        floor: Duration,
        mut work: Pin<&mut F>,
    ) -> F::Output
    where
        C: EventContext,
        F: Future,
    {
        let deadline = Instant::now() + floor;
        select! {
            biased;
            output = &mut work => return output,
            () = context.on_shutdown() => {}
            () = async {
                context.on_cancel().await;
                sleep_until(deadline).await;
            } => {}
        }
        self.fired.store(true, Ordering::Release);
        self.notify.notify_waiters();
        work.await
    }
}
