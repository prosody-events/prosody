//! The attempt gate records which attempt of a session can use batch objects
//! and hold work. A `commit()` asks that attempt to flush through tickets.

use super::FlushError;
use super::held::{HeldWork, Unflushed};
use super::table::{BatchRegistration, Row, Used};
use super::tables::Tables;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::DispatchProof;
use crate::producer::transaction::{Publisher, Transaction};
use crate::state::StateAccessError;
use crate::state::descriptor::Registered;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{LifecycleAccess, OpPermit};
use crate::{Key, state::EventRef};
use futures::future::OptionFuture;
use parking_lot::Mutex;
use run::RunState;
use scope::{Epoch, Lifecycle, MiddlewareScope, Tickets};
use std::mem::take;
use std::pin::pin;
use std::sync::OnceLock;
use tokio::sync::Notify;
use tokio::time::Instant;
use uuid::Uuid;

/// The attempt gate of one session.
///
/// The leaf starts each handler call on the gate, and takes the attempt out
/// when the attempt ends. It holds the attempt's sends, timer calls, and
/// answers, and the [`Lifecycle`] that every state handle and batch use
/// checks.
///
/// Every access checks the gate under its mutex, then again under the slot
/// mutex. After `take_attempt`, no access can make or change an object, and
/// the leaf handler takes each object.
///
/// A `commit()` takes a ticket. The leaf handler serves the tickets in order,
/// while each call of a single attempt or a run runs. Each serve moves the
/// held work and the current objects out, and flushes them. A `commit()`
/// returns `Ok` only after the serves up to its ticket succeed. The first
/// failed serve fails the attempt. Each later `commit()` of the attempt then
/// fails with the same error.
///
/// The concurrent tasks of one handler call share its session. Their commits
/// run one at a time, because each holds the session gate's exclusive
/// permit. The steps of a commit run on their own task, so its serve still
/// runs when its caller drops it.
///
/// The gate records the phase start that [`phase_start`] reads.
///
/// The gate mutex guards only plain data. It never awaits, logs, wakes a
/// task, or runs a hook or client code. Clients call it on a client event
/// loop, or with an interpreter lock held.
#[derive(Default)]
pub struct AttemptGate {
    pub(crate) publisher: OnceLock<(Publisher, Key, EventRef)>,
    pub(crate) transaction: Mutex<Option<Transaction>>,
    state: Mutex<State>,
    asked: Notify,
    /// Wakes the waiters of a serve and of a lifecycle change.
    changed: Notify,
}

/// Whether the objects of the phases of one attempt may join a group, and the
/// count of messages of the attempt.
///
/// Only the end of an attempt may join. An attempt with failure demand never
/// joins, and neither does a commit. A failing key then does not fail each
/// group. An answer never waits for another key, because it flushes beside
/// the group wait. Do not exclude a key with a backlog. Under load most keys
/// have one, and their attempts gain most from a group flush.
///
/// The default never joins. Only [`AttemptGate::take_attempt`] makes a
/// `JoinFacts` that may join. A wait for a group then occurs only in the
/// phases at the end of an attempt, and never counts as handler time.
#[derive(Clone, Copy, Default)]
pub struct JoinFacts {
    /// The messages of the attempt: one for a single event, and the calls of
    /// a run.
    messages: Option<usize>,
}

/// The open attempt: its row and the definitions that it used. Only an
/// attempt of a subscription with definitions has a row.
pub(super) struct OpenAttempt {
    pub(super) row: Option<Row>,
    pub(super) used: u8,
    /// The definitions that the running call used since the last serve
    /// retired their objects. A current object of such a definition can
    /// hold work of the call. It clears when a call of a run returns `Ok`.
    pub(super) call_used: u8,
    /// The error of the first serve that failed. It never changes.
    failed: Option<FlushError>,
}

#[derive(Default)]
struct State {
    /// The lifecycle of the event's state. See [`Lifecycle`].
    lifecycle: Lifecycle,
    /// The one counter of the gate. See [`Epoch`].
    epoch: Epoch,
    /// The value of `epoch` when the current attempt opened.
    opened: Epoch,
    /// The batch attempt. Its row has its own end, so it stays apart from
    /// `lifecycle`.
    status: AttemptStatus,
    /// The access locks of the row of the open attempt.
    locks: AccessLocks,
    /// The held access locks of the last commit that waits for its serve, and
    /// its ticket. The serve of that ticket releases them once it has taken
    /// the objects. A serve that ends at or past the ticket releases them too,
    /// and so does a failed serve, after which no serve runs.
    access: (u32, Accesses),
    /// The run of the session, from its first call to its end.
    run: Option<RunState>,
    /// The held work of the open attempt. Only a use in the open attempt
    /// changes it. A serve moves its unflushed work out, and `take_attempt`
    /// empties it. Do not move it into `OpenAttempt`: the status would then
    /// grow and need a box.
    held: HeldWork,
}

#[derive(Default)]
enum AttemptStatus {
    /// No attempt ran on this session.
    #[default]
    NotStarted,
    /// The attempt's calls run.
    Open(OpenAttempt),
    /// The phases of the attempt started at `start`.
    Phases { start: Instant },
}

impl AttemptGate {
    pub(crate) async fn confirm(&self) -> Result<(), StateAccessError> {
        let vote = match self.transaction.lock().take() {
            None => return Ok(()),
            Some(Transaction::Prepared(vote)) => vote,
            _ => return Err(StateAccessError::Terminated),
        };
        *self.transaction.lock() = Some(Transaction::Failed);
        let pending = vote.decide().await?;
        *self.transaction.lock() = Some(Transaction::Decided(pending));
        Ok(())
    }

    /// A new gate, and the middleware scope of its first attempt.
    pub(crate) fn with_scope() -> (Self, HandleScope) {
        let scope = HandleScope::Middleware(MiddlewareScope(Epoch::default()));
        (Self::default(), scope)
    }

    /// The middleware scope of the current attempt.
    pub(crate) fn middleware_scope(&self, _proof: DispatchProof) -> HandleScope {
        HandleScope::Middleware(MiddlewareScope(self.state.lock().opened))
    }

    /// The view from a context clone of `scope`.
    pub(crate) fn attempt_view(&self, scope: HandleScope) -> AttemptView<'_> {
        AttemptView { gate: self, scope }
    }

    /// The run view of the gate.
    pub(crate) fn run_view(&self) -> RunView<'_> {
        RunView(self)
    }

    /// The view of this gate that the serve of commits uses.
    pub(in crate::batch) fn serve_view(&self) -> ServeView<'_> {
        ServeView(self)
    }

    /// What a handle of `scope` may do now. See [`Lifecycle`].
    pub(crate) fn access(&self, scope: HandleScope) -> Access {
        self.state.lock().access(scope)
    }

    /// Starts a handler call. Claims a row of the subscription of `tables`
    /// and opens the batch attempt, unless an earlier call of the run opened
    /// it. Only the leaf calls it. [`StateLifecycle::next_call`] takes the
    /// session gate between two calls, so no commit of an earlier call still
    /// waits on a ticket.
    ///
    /// `event` is the send source of the session's event. The call handles
    /// that event, or in a run the record of the call.
    pub(in crate::batch) async fn start_call<T: Tables>(
        &self,
        tables: &T,
        event: Uuid,
    ) -> LiveCall<'_> {
        let open = matches!(self.state.lock().status, AttemptStatus::Open(_));
        if !open {
            let claim = tables.subscription().map(BatchRegistration::claim);
            let row = OptionFuture::from(claim).await;
            let mut locks = AccessLocks::default();
            if let Some(row) = &row {
                tables.locks(row, &mut locks);
            }
            let mut state = self.state.lock();
            state.status = AttemptStatus::Open(OpenAttempt {
                row,
                used: 0,
                call_used: 0,
                failed: None,
            });
            state.locks = locks;
        }
        let mut state = self.state.lock();
        state.epoch = state.epoch.next();
        let source = state.run.as_ref().and_then(RunState::current);
        state.held.start_call(source.unwrap_or(event));
        state.held.limit = self.publisher.get().map(|(p, ..)| p.pool.limit);
        if let Lifecycle::Idle = state.lifecycle {
            state.lifecycle = Lifecycle::InCall(Tickets::default());
        }
        LiveCall {
            gate: self,
            call: state.epoch,
        }
    }

    /// Drops the held work of the failed call: the work that it held since
    /// it started or since the last flush. A call that failed before it
    /// started holds none. The call ended, so each handle of the call already
    /// fails. Returns `false`, and drops nothing, when a current batch object
    /// can hold work of the call or a serve of the attempt failed.
    pub(in crate::batch) fn discard_call(&self) -> bool {
        // A whole commit can take the prefix before it fails. Replay that
        // prefix.
        if self.transaction.lock().is_some() {
            return false;
        }
        let mut state = self.state.lock();
        let open = |open: &OpenAttempt| open.call_used == 0 && open.failed.is_none();
        if !matches!(&state.status, AttemptStatus::Open(attempt) if open(attempt)) {
            return false;
        }
        state.held.discard_call();
        true
    }

    /// Closes the state. See [`Lifecycle`] for what each handle may then do.
    /// The permit shows that no operation that holds the session gate runs.
    pub(crate) fn close_state(&self, _permit: &OpPermit<'_>) {
        let mut state = self.state.lock();
        if !matches!(state.lifecycle, Lifecycle::Ended) {
            state.lifecycle = Lifecycle::Closed;
        }
        drop(state);
        self.changed.notify_waiters();
    }

    /// Starts the next attempt. Each handle of an earlier attempt then fails.
    /// The permit shows that the caller holds the session gate for the whole
    /// reset.
    pub(crate) fn reset(&self, _permit: &OpPermit<'_>) {
        self.transaction.lock().take();
        let mut state = self.state.lock();
        if !matches!(state.lifecycle, Lifecycle::Ended) {
            state.lifecycle = Lifecycle::Idle;
        }
        state.epoch = state.epoch.next();
        state.opened = state.epoch;
        if let AttemptStatus::Phases { .. } = state.status {
            state.status = AttemptStatus::NotStarted;
        }
    }

    /// Ends the event. Every handle then fails.
    pub(crate) fn end(&self) {
        self.transaction.lock().take();
        self.state.lock().lifecycle = Lifecycle::Ended;
        self.changed.notify_waiters();
    }

    /// Completes after [`Self::end`] ran.
    pub(crate) async fn ended(&self) {
        loop {
            let mut changed = pin!(self.changed.notified());
            changed.as_mut().enable();
            if let Lifecycle::Ended = self.state.lock().lifecycle {
                return;
            }
            changed.await;
        }
    }

    /// Takes the open attempt out of the gate, and records the start of its
    /// phases. Returns the row, its access locks, the work that no serve
    /// moved out, and the [`JoinFacts`] of the phases. A gate without an open
    /// attempt stays as it is. Only the leaf handler calls it, after its
    /// [`LiveCall`] drops. A commit that still waits gets `Terminated`.
    pub(super) fn take_attempt(&self) -> Option<(OpenAttempt, AccessLocks, Unflushed, JoinFacts)> {
        let (closed, access) = {
            let mut state = self.state.lock();
            let access = take(&mut state.access);
            let unflushed = take(&mut state.held).take_unflushed();
            match take(&mut state.status) {
                AttemptStatus::Open(open) => {
                    state.status = AttemptStatus::Phases {
                        start: Instant::now(),
                    };
                    let messages = Some(state.run.as_ref().map_or(1, |run| run.calls));
                    let locks = take(&mut state.locks);
                    (
                        Some((open, locks, unflushed, JoinFacts { messages })),
                        access,
                    )
                }
                hold => {
                    state.status = hold;
                    (None, access)
                }
            }
        };
        drop(access);
        self.changed.notify_waiters();
        closed
    }
}

impl OpenAttempt {
    /// The row of the attempt and the definitions that it used. `None` for an
    /// attempt without a row.
    pub(super) fn used(&self) -> Option<Used> {
        (self.row.as_ref()).map(|row| row.used(self.used))
    }
}

impl JoinFacts {
    /// These facts, which join only when `join` also lets them.
    pub(super) fn only_if(self, join: bool) -> Self {
        Self {
            messages: self.messages.filter(|_| join),
        }
    }

    /// The count of messages of facts that may join a group, or `None`.
    pub(super) fn messages(self) -> Option<usize> {
        self.messages
    }
}

/// When the phases of the current attempt of the session of `context`
/// started: when its handler call returned. `None` while the call runs,
/// before the attempt, and for a context without a session.
///
/// The phases at the end of the attempt are phase time. The handler timeout
/// does not cut them. Telemetry does not count them as handler time. Both
/// read this start. A reset clears it, so it never applies to the next
/// attempt.
pub(crate) fn phase_start<C: EventContext>(context: &C) -> Option<Instant> {
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        return None;
    };
    match session.attempt_view().gate.state.lock().status {
        AttemptStatus::Phases { start } => Some(start),
        AttemptStatus::NotStarted | AttemptStatus::Open(_) => None,
    }
}

mod locks;
mod run;
mod scope;
mod serve;
mod view;

pub(crate) use locks::{AccessLocks, Accesses};
pub(crate) use run::{EarlierCalls, RunView, with_run_view};
pub(crate) use scope::{Access, CallScope, HandleScope, LiveCall};
pub(crate) use serve::Emptied;
pub(in crate::batch) use serve::ServeView;
pub(crate) use view::AttemptView;
