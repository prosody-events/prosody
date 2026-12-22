//! A retry can overtake an application timer after a restart.

use super::super::replacement::stop;
use super::super::store::{Next, Selected};
use super::{
    DeferError, DeferralDecider, EventContext, FallibleHandler, TimerDeferHandler, TimerDeferStore,
    TimerType,
};

impl<T: FallibleHandler, S: TimerDeferStore, D: DeferralDecider> TimerDeferHandler<T, S, D> {
    /// Give the queue sole ownership before the handler can change the timer.
    /// Save a distinct successor first. A restart can repeat either step.
    pub(super) async fn finish_transfer<C: EventContext>(
        &self,
        context: &C,
        mut row: Selected,
    ) -> Result<Selected, DeferError<S::Error, T::Error>> {
        let time = row.trigger.time;
        let Some(pending) = context
            .pending_application_timer(time)
            .await
            .map_err(|error| DeferError::Timer(Box::new(error)))?
        else {
            return Ok(row);
        };
        if pending.tag != row.trigger.tag && row.next.is_none() {
            let next = Next {
                tag: pending.tag,
                context: pending.context(),
            };
            self.store
                .set_successor(&row, Some(&next))
                .await
                .map_err(|error| {
                    stop(context);
                    DeferError::Store(error)
                })?;
            row.next = Some(next);
        }
        context
            .unschedule(time, TimerType::Application)
            .await
            .map_err(|error| {
                stop(context);
                DeferError::Timer(Box::new(error))
            })?;
        Ok(row)
    }
}
