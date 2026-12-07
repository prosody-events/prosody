//! Lane time, and the time budgets that do not count it: the handler
//! timeout and the phase floor.

use super::LaneWait;
use crate::consumer::event_context::EventContext;
use crate::state::access::StateAccessError;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// The lane time of a session: the time in which its attempts wait on a
/// lane. It is the union of the waits, so two concurrent waits count once. It
/// only grows, so each reader subtracts the lane time at its own start.
///
/// The count and the start stay two fields: a pair type grows the code and
/// still needs a `None` arm in the drop.
#[derive(Default)]
pub(super) struct LaneTime {
    /// The count of live waits.
    pub(super) waits: u32,
    /// The start of the live waits.
    pub(super) since: Option<Instant>,
    /// The total of the waits that ended.
    spent: Duration,
}

impl Drop for LaneWait<'_> {
    fn drop(&mut self) {
        let ended = {
            let mut state = self.0.state.lock();
            let lane = &mut state.lane;
            lane.waits = lane.waits.saturating_sub(1);
            let ended = lane.waits == 0;
            if ended && let Some(since) = lane.since.take() {
                lane.spent += since.elapsed();
            }
            ended
        };
        if ended {
            self.0.left.notify_waiters();
        }
    }
}

impl LaneTime {
    /// The lane time up to `now`.
    pub(super) fn total(&self, now: Instant) -> Duration {
        self.spent + self.since.map_or(Duration::ZERO, |since| now - since)
    }
}

/// Measures the lane time of the session of `context` from the call on. A
/// context without a session has none.
pub(crate) fn lane_time<C: EventContext>(context: &C) -> impl Fn() -> Duration + Send + use<C> {
    let (session, base) = lane_start(context);
    move || {
        session.as_ref().map_or(Duration::ZERO, |session| {
            session.holds().gate.lane_time().saturating_sub(base)
        })
    }
}

/// Completes when `budget` of time outside the lane waits of the session of
/// `context` passed. It counts from the call. This is how lane time never
/// counts against the handler timeout or the phase floor.
pub(crate) fn budget<C: EventContext>(
    context: &C,
    budget: Duration,
) -> impl Future<Output = ()> + Send + use<C> {
    let start = Instant::now();
    let (session, base) = lane_start(context);
    async move {
        match session {
            Ok(session) => session.holds().gate.budget(start, base, budget).await,
            // A terminated context has no session, so it counts all time.
            Err(_) => sleep(budget.saturating_sub(start.elapsed())).await,
        }
    }
}

/// Runs `work` inside one lane wait of the session of `context`.
#[cfg(test)]
pub(crate) async fn in_lane<C: EventContext, F: Future>(context: &C, work: F) -> F::Output {
    let session = context.state(Registered::new(LifecycleAccess));
    let _wait = session.as_ref().map(|session| session.holds().gate.wait());
    work.await
}

/// The session of `context`, and its lane time now.
fn lane_start<C: EventContext>(context: &C) -> (Result<C::State, StateAccessError>, Duration) {
    let session = context.state(Registered::new(LifecycleAccess));
    let base = session
        .as_ref()
        .map_or(Duration::ZERO, |session| session.holds().gate.lane_time());
    (session, base)
}
