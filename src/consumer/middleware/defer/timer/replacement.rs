//! The next delivery at the original time of a deferred timer.

use super::super::error::TimerDeferContextError;
use super::store::{Next, Selected, TimerDeferStore};
use crate::consumer::event_context::{EventContext, StateAccessError};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use crate::timers::TimerType;
use crate::timers::change::Flush;
use crate::timers::datetime::CompactDateTime;
use opentelemetry::Context;
use parking_lot::Mutex;
use std::mem;
use std::sync::atomic::AtomicBool;
use thiserror::Error;
use tokio::sync::MutexGuard;

/// Settlement uses the selected row even if another timer now comes first.
/// Only an explicit commit changes the successor on that row.
#[derive(Debug)]
pub struct FinalTimer {
    pub(crate) selected: Selected,
    pub(crate) next: Option<Next>,
    pub(crate) retry_time: CompactDateTime,
}

/// The handler can change the waiting delivery until its final flush.
/// The final request stays in memory until settlement decides its outcome.
pub(super) struct Replacement {
    pub(super) time: CompactDateTime,
    pub(super) cleared: AtomicBool,
    state: Mutex<State>,
}

enum State {
    Open(Selected),
    Final(Selected, Option<Next>),
    /// A write without a reply leaves the queue to the next owner.
    Uncertain,
}

impl Replacement {
    pub(super) fn new(selected: Selected) -> Self {
        Self {
            time: selected.trigger.time,
            cleared: AtomicBool::default(),
            state: Mutex::new(State::Open(selected)),
        }
    }

    pub(super) fn scheduled<E>(&self) -> Result<bool, ReplacementError<E>> {
        match &*self.state.lock() {
            State::Open(row) => Ok(row.next.is_some()),
            State::Final(_, next) => Ok(next.is_some()),
            State::Uncertain => Err(ReplacementError::Uncertain),
        }
    }

    /// Repeated schedules keep the first tag and trace. A new delivery uses
    /// the next tag in the cycle of signed 32-bit integers.
    pub(super) async fn change<S: TimerDeferStore>(
        &self,
        store: &S,
        request: Option<Context>,
        flush: Flush,
    ) -> Result<(), ReplacementError<S::Error>> {
        let State::Open(mut row) = self.take() else {
            return Err(ReplacementError::Uncertain);
        };
        if row.next.is_some() == request.is_some() {
            *self.state.lock() = State::Open(row);
            return Ok(());
        }
        let next = request.map(|context| Next {
            tag: row.trigger.tag.wrapping_add(1),
            context,
        });
        let updated = match flush {
            Flush::Commit => {
                store
                    .set_successor(&row, next.as_ref())
                    .await
                    .map_err(ReplacementError::Store)?;
                row.next = next;
                State::Open(row)
            }
            Flush::Final => State::Final(row, next),
        };
        *self.state.lock() = updated;
        Ok(())
    }

    /// Clear the rest of the queue without a scan. The retry still covers
    /// the selected row.
    pub(super) async fn clear<S: TimerDeferStore>(
        &self,
        store: &S,
    ) -> Result<(), ReplacementError<S::Error>> {
        let state = self.take();
        let (State::Open(row) | State::Final(row, _)) = &state else {
            return Err(ReplacementError::Uncertain);
        };
        store
            .clear_except(row)
            .await
            .map_err(ReplacementError::Store)?;
        *self.state.lock() = state;
        Ok(())
    }

    fn take(&self) -> State {
        mem::replace(&mut *self.state.lock(), State::Uncertain)
    }

    /// On rejection, only the last explicit commit survives.
    pub(super) fn finish<E>(
        &self,
        retry_time: CompactDateTime,
        rejected: bool,
    ) -> Result<FinalTimer, ReplacementError<E>> {
        let (selected, next) = match self.take() {
            State::Final(selected, next) if !rejected => (selected, next),
            State::Open(selected) | State::Final(selected, _) => {
                let next = selected.next.clone();
                (selected, next)
            }
            State::Uncertain => return Err(ReplacementError::Uncertain),
        };
        Ok(FinalTimer {
            selected,
            next,
            retry_time,
        })
    }
}

/// Check recovery ownership after any earlier call on the same event.
pub(super) async fn timer_access<S: StateLifecycle, CE, SE>(
    session: &Result<S, StateAccessError>,
    timer_type: TimerType,
) -> Result<Option<MutexGuard<'_, ()>>, TimerDeferContextError<CE, SE>> {
    let Ok(session) = session else {
        return Ok(None);
    };
    let guard = match timer_type {
        TimerType::Application => Some(session.attempt_view().lock_timers().await),
        _ => None,
    };
    if session.recovery_owns() {
        return Err(TimerDeferContextError::Replacement(
            ReplacementError::Uncertain,
        ));
    }
    Ok(guard)
}

/// An uncertain queue write requires fresh admission before the next event.
pub(super) fn stop(context: &impl EventContext) {
    if let Ok(session) = context.state(Registered::new(LifecycleAccess)) {
        session.give_to_recovery();
    }
}

/// A deferred delivery that needs recovery.
#[derive(Debug, Error)]
pub enum ReplacementError<E> {
    /// The queue write has no confirmed outcome.
    #[error("the deferred timer write failed: {0}")]
    Store(#[source] E),
    /// The previous delivery has no reliable outcome.
    #[error("Prosody cannot verify the outcome of a deferred timer")]
    Uncertain,
}

impl<E> ClassifyError for ReplacementError<E> {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Terminal
    }
}
