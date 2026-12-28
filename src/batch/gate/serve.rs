//! The handshake between a commit and the serve of its attempt. A commit
//! asks for a ticket and hands over its access locks. The serve takes the
//! objects and the held work of the ticket, flushes them, and answers it.
//! The commit then holds an [`Emptied`] proof.

use super::super::held::SEND;
use super::super::held::Unflushed;
use super::super::table::Used;
use super::super::{FlushCause, FlushError};
use super::scope::Lifecycle;
use super::{Accesses, AttemptGate, AttemptStatus, EarlierCalls};
use crate::error::{ErrorCategory, Release};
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CommitKind {
    /// A whole context commit. A transaction can publish its held sends.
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
                    && let Lifecycle::InCall(tickets) = &mut state.lifecycle
                    && tickets.done < tickets.asked
                    && let Some(kind) = tickets.kind
                {
                    // A send can arrive after the request. Check and take the
                    // work under one lock. A refusal leaves the attempt open.
                    let (_, access) = take(&mut state.access);
                    if kind == CommitKind::Collection && state.held.has_transactional_sends() {
                        tickets.kind = None;
                        tickets.done = tickets.asked;
                        drop(guard);
                        drop(access);
                        self.0.changed.notify_waiters();
                        continue;
                    }
                    // The serve retires each current object, so no object
                    // holds work of the call after it.
                    open.call_used = 0;
                    let ticket = Ticket {
                        id: tickets.asked,
                        kind,
                        calls: state.run.as_ref().map_or(0, |run| run.calls),
                    };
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

    /// Record a commit that the caller left before its decision or that
    /// recovery must finish. A failed commit prevents discard of this call.
    /// `release` is the release of the partition that caused it, if any.
    pub(in crate::batch) fn left(
        self,
        failure: Option<ErrorCategory>,
        release: Option<Release>,
    ) -> Option<FlushError> {
        let mut state = self.0.state.lock();
        let AttemptStatus::Open(open) = &mut state.status else {
            return None;
        };
        if let Some(category) = failure {
            open.failed
                .get_or_insert_with(|| unpublished(category, release));
        }
        open.failed.clone()
    }
}

/// The error of a commit that cannot publish its held sends. `release` is the
/// release of the partition that caused it, if any.
pub(crate) fn unpublished(category: ErrorCategory, release: Option<Release>) -> FlushError {
    FlushError::Batch {
        batch: Arc::from(SEND),
        category,
        cause: release.map_or(FlushCause::Unpublished, FlushCause::Released),
    }
}
