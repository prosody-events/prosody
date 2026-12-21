//! The handshake between a commit and the serve of its attempt. A commit
//! asks for a ticket and hands over its access locks. The serve takes the
//! objects and the held work of the ticket, flushes them, and answers it.
//! The commit then holds an [`Emptied`] proof.

use super::super::FlushError;
use super::super::held::SEND;
use super::super::held::Unflushed;
use super::super::table::Used;
use super::scope::Lifecycle;
use super::{Accesses, AttemptGate, AttemptStatus, EarlierCalls};
use crate::error::ErrorCategory;
use std::marker::PhantomData;
use std::mem::take;
use std::pin::pin;
use std::sync::Arc;

/// Shows that the held work of the running call flushed under the exclusive
/// session-gate permit. It borrows the permit, so the session gate stays held
/// until the commit that takes it ends. Only
/// [`AttemptView::flush`](super::AttemptView::flush) makes it.
#[must_use]
pub(crate) struct Emptied<'p> {
    /// The records of the run whose calls have returned. The flush reads them
    /// in the lock section that ends it, so they never include the running
    /// call. `None` outside a run, in its first call, and for a gate that no
    /// attempt opened.
    pub(crate) returned: Option<EarlierCalls>,
    pub(super) permit: PhantomData<&'p ()>,
}

/// The commit that asks for a serve.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum CommitKind {
    /// A whole context commit. A transaction can publish its held sends.
    #[default]
    Whole,
    /// The commit of one collection. No transaction can publish its held
    /// sends.
    Collection,
}

/// The ticket of the latest commit that asked for a serve. Only the gate makes
/// one, from the count of asked tickets, and a serve answers it by value. A
/// serve therefore answers only the ticket that it took, and only once.
pub(in crate::batch) struct Ticket {
    id: u32,
    /// The commit of the ticket.
    pub(in crate::batch) kind: CommitKind,
    /// The calls of the run that returned before the commit. Zero outside a
    /// run.
    pub(in crate::batch) calls: usize,
}

/// The view of the attempt gate that the serve of commits uses.
#[derive(Clone, Copy)]
pub(in crate::batch) struct ServeView<'a>(pub(super) &'a AttemptGate);

impl ServeView<'_> {
    /// Waits for a ticket that no serve answered. Then, under the gate
    /// mutex, reads the used slots of the open row, and moves the held work
    /// and the access locks of the commit out. The running call then holds
    /// work in no current object. Returns the last ticket, which
    /// the serve answers. The serve takes the objects after the gate mutex
    /// ends, and then releases the access locks.
    pub(in crate::batch) async fn asked(self) -> (Option<Used>, Unflushed, Ticket, Accesses) {
        loop {
            let mut asked = pin!(self.0.asked.notified());
            asked.as_mut().enable();
            {
                let mut guard = self.0.state.lock();
                let state = &mut *guard;
                if let AttemptStatus::Open(open) = &mut state.status
                    && open.failed.is_none()
                    && let Lifecycle::InCall(tickets) = &state.lifecycle
                    && tickets.done < tickets.asked
                {
                    // The serve retires each current object, so no object
                    // holds work of the call after it.
                    open.call_used = 0;
                    let ticket = Ticket {
                        id: tickets.asked,
                        kind: tickets.kind,
                        calls: state.run.as_ref().map_or(0, |run| run.calls),
                    };
                    let (_, access) = take(&mut state.access);
                    return (open.used(), state.held.take_unflushed(), ticket, access);
                }
            }
            asked.await;
        }
    }

    /// Records the end of the serve of `ticket`, with its error if it
    /// `failed`. Releases the access locks that no later serve takes. Wakes
    /// the commits that wait. The leaf handler ends each serve before it
    /// takes the attempt, so the attempt is still open.
    pub(in crate::batch) fn served(
        self,
        Ticket { id: ticket, .. }: Ticket,
        failed: Option<FlushError>,
    ) {
        let mut guard = self.0.state.lock();
        let state = &mut *guard;
        if let Lifecycle::InCall(tickets) = &mut state.lifecycle {
            tickets.done = tickets.done.max(ticket);
        }
        let mut ends = state.access.0 <= ticket;
        if let AttemptStatus::Open(open) = &mut state.status {
            open.failed = open.failed.take().or(failed);
            ends |= open.failed.is_some();
        }
        let access = ends.then(|| take(&mut state.access));
        drop(guard);
        drop(access);
        self.0.changed.notify_waiters();
    }

    /// Ends the serves of a call that returned. A call that returns while a
    /// whole commit is `publishing` fails the attempt: the transaction of the
    /// commit has not yet passed its decision. Returns the error of a failed
    /// commit of the attempt.
    ///
    /// A failed serve ends the serves with its own error, so the error here
    /// is never the error of a serve.
    pub(in crate::batch) fn left(self, publishing: bool) -> Option<FlushError> {
        let mut state = self.0.state.lock();
        let AttemptStatus::Open(open) = &mut state.status else {
            return None;
        };
        if publishing {
            open.failed
                .get_or_insert_with(|| unpublished(ErrorCategory::Transient));
        }
        open.failed.clone()
    }
}

/// The error of a whole commit whose held sends did not publish, with the
/// category of its cause. A commit that its call left has a `Transient`
/// error: the reset of the attempt aborts or waits for its Kafka
/// transaction, and a retry sends again.
pub(crate) fn unpublished(category: ErrorCategory) -> FlushError {
    FlushError::Batch {
        batch: Arc::from(SEND),
        category,
    }
}
