//! The cancel signal of a phase step, and the clock that fires it at the end
//! of an attempt or of a lane flight.

use crate::consumer::event_context::EventContext;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::select;
use tokio::sync::Notify;
use tokio::task::coop::unconstrained;
use tokio::time::sleep;

/// The cancel signal of one step. A step that gets it should stop soon. An
/// error that a step returns after the signal fired classifies `Transient`,
/// because its result is unknown.
#[derive(Clone, Copy)]
pub struct Signal<'a>(&'a Clock);

/// The clock of one pass of the phases, or of one flight of a lane. It lives
/// on the future that it watches, so it allocates nothing.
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
    /// The phase floor is the later of the attempt's cancel, which marks its
    /// deadline, and `floor` after the start of `work`. So a handler that
    /// used its whole budget still gets `floor` for its phases. One clock
    /// covers the stage and both phases at the end of an attempt. The caller
    /// pins `work`, so the attempt's future holds it once.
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
    /// first. `fire` runs outside the task budget, so work that uses the
    /// whole budget in each poll still gets its signal.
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
        self.fired.store(true, Ordering::Release);
        self.notify.notify_waiters();
        work.await
    }
}
