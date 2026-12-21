//! The successor of a deferred timer at its own application time.

use super::store::{Next, Successor, TimerDeferStore, TimerRetryCompletionResult, Window};
use crate::Key;
use crate::consumer::config::startup::TRANSACTION_TIMEOUT;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::recovery_owns;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::TimerEventRef;
use crate::state::access::StateAccessError;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::MarkerAccessExt;
use crate::state::session::sealed::StateLifecycle;
use crate::timers::change::Flush;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use opentelemetry::Context;
use parking_lot::Mutex;
use std::sync::atomic::AtomicBool;
use thiserror::Error;

/// The row keeps the original tag until completion. A commit can change
/// its successor without a change to that tag. A failed attempt restores
/// only the change of its final flush.
#[derive(Debug)]
pub(super) struct Replacement {
    pub(super) time: CompactDateTime,
    tag: i32,
    ttl: CompactDuration,
    pub(super) cleared: AtomicBool,
    state: Mutex<State>,
}

/// Only a confirmed miss can undo a tentative write from an earlier owner.
/// A failed or cancelled write leaves the row to recovery.
#[derive(Debug)]
enum State {
    Loaded(Successor),
    Applied(Successor),
    Uncertain,
}

impl Replacement {
    pub(super) fn new(
        time: CompactDateTime,
        tag: i32,
        ttl: CompactDuration,
        next: Successor,
    ) -> Self {
        Self {
            time,
            tag,
            ttl,
            cleared: AtomicBool::default(),
            state: Mutex::new(State::Loaded(next)),
        }
    }

    pub(super) fn scheduled(&self) -> bool {
        matches!(
            &*self.state.lock(),
            State::Applied(Successor::Waiting(..) | Successor::Adding(..))
                | State::Loaded(Successor::Waiting(..))
        )
    }

    /// Write only effective changes. A repeated schedule keeps the tag
    /// and trace context of the first schedule.
    pub(super) async fn change<S: TimerDeferStore>(
        &self,
        store: &S,
        key: &Key,
        request: Option<Context>,
        flush: Flush,
    ) -> Result<(), ReplacementError<S::Error>> {
        let change = {
            let state = self.state.lock();
            let (State::Loaded(current) | State::Applied(current)) = &*state else {
                return Err(ReplacementError::Uncertain);
            };
            match (current, request) {
                (Successor::Empty, Some(context)) => {
                    // The first delivery has a random tag. Use each tag once
                    // per cycle.
                    let next = Next {
                        tag: self.tag.wrapping_add(1),
                        context,
                    };
                    let window = Window {
                        assignment: store.assignment(),
                        written: CompactDateTime::now().map_err(|_| ReplacementError::Uncertain)?,
                        ttl: self.ttl,
                    };
                    match flush {
                        Flush::Commit => Successor::Waiting(next, window),
                        Flush::Final => Successor::Adding(next, window),
                    }
                }
                (Successor::Waiting(next, window), None) => match flush {
                    Flush::Commit => Successor::Empty,
                    Flush::Final => Successor::Cancelling(next.clone(), *window),
                },
                (Successor::Empty | Successor::Waiting(..), _) => return Ok(()),
                _ => return Err(ReplacementError::Uncertain),
            }
        };
        self.write(store, key, change).await
    }

    /// An outer rejection can skip the lookup. A failed read must stop the
    /// owner.
    pub(super) fn read_failed(&self) {
        let mut state = self.state.lock();
        if matches!(&*state, State::Loaded(next) if !matches!(next, Successor::Empty)) {
            *state = State::Uncertain;
        }
    }

    /// The dedup filter confirmed a miss. A miss after expiry or a clock
    /// regression cannot distinguish an abort from a lost record.
    pub(super) async fn retry<S: TimerDeferStore>(
        &self,
        store: &S,
        key: &Key,
    ) -> Result<(), ReplacementError<S::Error>> {
        let restore = {
            let mut state = self.state.lock();
            let State::Loaded(next) = &*state else {
                return Err(ReplacementError::Uncertain);
            };
            let window = match next {
                Successor::Empty => return Ok(()),
                Successor::Adding(_, window)
                | Successor::Waiting(_, window)
                | Successor::Cancelling(_, window) => window,
            };
            let age = CompactDateTime::now()
                .and_then(|now| now.compact_duration_since(window.written))
                .map_err(|_| ReplacementError::Uncertain)?;
            // Another assignment could have restored the dedup ID with a
            // shorter TTL. Every consumer must retain it for at least one
            // transaction timeout plus the clock margin.
            let mut limit = self.ttl.min(window.ttl);
            if window.assignment != store.assignment() {
                limit = limit.min(
                    CompactDuration::try_from(TRANSACTION_TIMEOUT)
                        .map_err(|_| ReplacementError::Uncertain)?,
                );
            }
            if age >= limit {
                return Err(ReplacementError::Uncertain);
            }
            match next {
                Successor::Adding(..) => Successor::Empty,
                Successor::Waiting(_, window) if self.ttl >= window.ttl => {
                    *state = State::Applied(next.clone());
                    return Ok(());
                }
                Successor::Cancelling(next, window) | Successor::Waiting(next, window) => {
                    // Keep the shortest retention across all assignments.
                    let window = Window {
                        ttl: window.ttl.min(self.ttl),
                        ..*window
                    };
                    Successor::Waiting(next.clone(), window)
                }
                Successor::Empty => return Ok(()),
            }
        };
        self.write(store, key, restore).await
    }

    /// A failed repair cannot permit a retry or a failure marker in this
    /// assignment.
    pub(super) async fn restore<C: EventContext, S: TimerDeferStore>(
        &self,
        context: &C,
        store: &S,
        key: &Key,
    ) -> Result<(), ReplacementError<S::Error>> {
        self.abort(store, key).await.inspect_err(|_| stop(context))
    }

    /// Undo only a final change of this attempt, before any failure marker.
    async fn abort<S: TimerDeferStore>(
        &self,
        store: &S,
        key: &Key,
    ) -> Result<(), ReplacementError<S::Error>> {
        let restore = match &*self.state.lock() {
            State::Uncertain => return Err(ReplacementError::Uncertain),
            State::Applied(Successor::Adding(..)) => Successor::Empty,
            State::Applied(Successor::Cancelling(next, window)) => {
                Successor::Waiting(next.clone(), *window)
            }
            _ => return Ok(()),
        };
        self.write(store, key, restore).await
    }

    async fn write<S: TimerDeferStore>(
        &self,
        store: &S,
        key: &Key,
        next: Successor,
    ) -> Result<(), ReplacementError<S::Error>> {
        *self.state.lock() = State::Uncertain;
        store
            .set_successor(key, self.time, self.tag, &next)
            .await
            .map_err(ReplacementError::Store)?;
        *self.state.lock() = State::Applied(next);
        Ok(())
    }
}

/// A publish can stop before recovery records the original ID. Even a
/// hook that only reads the queue can undo a committed timer change.
pub(super) fn check_access<E>(context: &impl EventContext) -> Result<(), ReplacementError<E>> {
    if recovery_owns(context) {
        return Err(ReplacementError::Uncertain);
    }
    Ok(())
}

/// A different event can reach the key before a deferred timer retries.
/// Resolve its tentative change before any operation can overwrite the row.
/// A hit resets the retry count. A miss leaves the original timer in place.
pub(super) async fn resolve_other<C: EventContext, S: TimerDeferStore>(
    context: &C,
    store: &S,
    key: &Key,
    count: u32,
    pending: bool,
) -> Result<Option<u32>, ReplacementError<S::Error>> {
    if !pending {
        return Ok(Some(count));
    }
    let resolve = async {
        let Some((timer, next)) = store.pending(key).await.map_err(ReplacementError::Store)? else {
            return Ok(Some(count));
        };
        let marker = context
            .marker_identity()
            .map_err(|_| ReplacementError::Uncertain)?;
        let event = TimerEventRef::new(timer.timer_type, timer.time, timer.tag);
        if marker
            .recorded_timer(event)
            .await
            .map_err(ReplacementError::Evidence)?
        {
            let result = store
                .complete_retry_success(key, timer.time, timer.tag)
                .await
                .map_err(ReplacementError::Store)?;
            return Ok((result == TimerRetryCompletionResult::MoreTimers).then_some(0));
        }
        let row = Replacement::new(timer.time, timer.tag, marker.dedup_ttl(), next);
        row.retry(store, key).await?;
        Ok(Some(count))
    };
    resolve.await.inspect_err(|_| stop(context))
}

/// A retry cannot decide the outcome when the store cannot supply its evidence.
pub(super) fn stop(context: &impl EventContext) {
    if let Ok(session) = context.state(Registered::new(LifecycleAccess)) {
        session.give_to_recovery();
    }
}

/// A deferred delivery that needs recovery.
#[derive(Debug, Error)]
pub enum ReplacementError<E> {
    /// The dedup store could not confirm the outcome.
    #[error("cannot read the record of the deferred timer: {0}")]
    Evidence(#[source] StateAccessError),

    /// The successor write has no confirmed outcome.
    #[error("the deferred timer successor write failed: {0}")]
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
