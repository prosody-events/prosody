//! The cancel signal of a phase step, and the canceller that fires it at the
//! end of an attempt or of a group.

use crate::consumer::event_context::EventContext;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::select;
use tokio::sync::Notify;
use tokio::task::coop::unconstrained;
use tokio::time::sleep;

/// The cancel signal of one step. A step that gets the signal must stop as
/// soon as it can. An error that a step returns after the signal has fired
/// classifies `Transient`, because its result is unknown.
#[derive(Clone, Copy)]
pub struct CancelSignal<'a>(&'a Canceller);

/// The canceller of the phases of one attempt, or of one group. It
/// lives on the future that it watches, so it allocates nothing.
#[derive(Default)]
pub(crate) struct Canceller(Latch);

/// A flag that a task can await. It only goes from unset to set.
#[derive(Default)]
pub(crate) struct Latch {
    flag: AtomicBool,
    notify: Notify,
}

impl CancelSignal<'_> {
    /// Returns `true` once the signal has fired.
    #[must_use]
    pub fn should_cancel(&self) -> bool {
        self.0.0.is_set()
    }

    /// Completes when the signal fires.
    pub async fn on_cancel(&self) {
        self.0.0.wait().await;
    }
}

impl Canceller {
    /// The signal that this canceller fires.
    pub(crate) fn signal(&self) -> CancelSignal<'_> {
        CancelSignal(self)
    }

    /// Runs `work` to its end and fires the signal at the phase floor, or at
    /// shutdown, whichever comes first.
    ///
    /// The phase floor is the later of two times: the cancel of the attempt,
    /// and `floor` after `work` starts. A handler that used its whole timeout
    /// still gets `floor` for its phases. One canceller covers the stage and
    /// both phases at the end of an attempt.
    pub(crate) async fn watch<C, F>(
        &self,
        context: &C,
        floor: Duration,
        work: Pin<&mut F>,
    ) -> F::Output
    where
        C: EventContext,
        F: Future,
    {
        let floor = sleep(floor);
        let fire = async {
            select! {
                () = context.on_shutdown() => {}
                () = async {
                    context.on_cancel().await;
                    floor.await;
                } => {}
            }
        };
        self.race(fire, work).await
    }

    /// Runs `work` to its end, and fires the signal when `fire` completes
    /// first. `fire` runs outside the cooperative budget of the task, so work
    /// that uses the whole budget in each poll still gets its signal.
    pub(crate) async fn race<F: Future>(
        &self,
        fire: impl Future,
        mut work: Pin<&mut F>,
    ) -> F::Output {
        select! {
            biased;
            output = &mut work => return output,
            _ = unconstrained(fire) => {}
        }
        self.0.set();
        work.await
    }
}

impl Latch {
    /// Sets the flag, and wakes each task that waits for it.
    pub(crate) fn set(&self) {
        self.flag.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Whether the flag is set.
    pub(crate) fn is_set(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }

    /// Completes once the flag is set. The wait registers before it reads the
    /// flag, so it cannot miss a [`Self::set`].
    pub(crate) async fn wait(&self) {
        let notified = self.notify.notified();
        if !self.is_set() {
            notified.await;
        }
    }
}
