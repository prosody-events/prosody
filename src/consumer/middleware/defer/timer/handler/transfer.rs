//! A retry can overtake an application timer after a restart.

use super::super::replacement::stop;
use super::super::store::{Next, Selected};
use super::{DeferError, EventContext, TimerDeferStore, TimerType};
use crate::error::{ClassifyError, ErrorCategory};
use std::error::Error;

/// Give the queue sole ownership before the handler can change the timer.
/// Save a distinct successor first. A restart can repeat either step.
pub(super) async fn finish<S, H>(
    store: &S,
    context: &impl EventContext,
    mut row: Selected,
) -> Result<Selected, DeferError<S::Error, H>>
where
    S: TimerDeferStore,
    H: Error + ClassifyError + Send,
{
    let time = row.trigger.time;
    let Some(pending) = context
        .pending_application_timer(time)
        .await
        .map_err(|error| {
            if error.classify_error() != ErrorCategory::Transient {
                stop(context);
            }
            DeferError::Timer(Box::new(error))
        })?
    else {
        return Ok(row);
    };
    if pending.tag != row.trigger.tag && row.next.is_none() {
        let next = Next {
            tag: pending.tag,
            context: pending.context(),
        };
        store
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
