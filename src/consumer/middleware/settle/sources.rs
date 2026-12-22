//! The shapes of the sources that one settle resolves, a single event or a
//! run that ended, and the dedup records that let them commit.

use std::future::{Future, ready};
use std::iter::{Once, once};
use std::num::NonZeroUsize;
use std::vec::IntoIter;

use futures::{StreamExt, stream};
use tokio::task::coop::cooperative;

use super::{abort, record_required};
use crate::batch::EarlierCalls;
use crate::consumer::middleware::TimerPlan;
use crate::consumer::middleware::defer::timer::store::Prepared;
use crate::consumer::Uncommitted;
use crate::consumer::event_context::EventContext;
use crate::error::RetryAlert;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::{
    MarkerIdentity, MessageMarker, Persisted, Restored, StateLifecycle,
};

/// Shows that every record of one call of [`record_all`] succeeded. Only
/// `record_all` makes it.
pub(crate) struct RecordedAll(());

/// Shows that each dedup record that a result needs succeeded. A result needs
/// none when the stage restored or the context has no session. Only this
/// module makes this value. [`Sources::commit`] takes it, and is the only step
/// in settle that commits a source. A committed transactional batch retires
/// only with it.
pub struct Recorded(());

/// The sources that one settle resolves, each with the result of its own
/// call, in offset order.
///
/// [`One`] contains a single event, and [`Many`] contains a run that ended.
/// Each dispatch strategy builds only the shapes that it dispatches.
pub(crate) trait Sources<O, E>: Send + Sized + sealed::Sealed {
    /// Prepare a deferred delivery before its decision or promotion.
    #[doc(hidden)]
    fn prepare_timer(&mut self, _: TimerPlan) -> impl Future<Output = Option<Prepared>> + Send {
        ready(None)
    }

    /// Apply the prepared change before source retirement.
    #[doc(hidden)]
    fn finish_timer(&mut self, _: Prepared) -> impl Future<Output = bool> + Send {
        ready(false)
    }

    /// The result of each call, in offset order.
    type Results: DoubleEndedIterator<Item = Result<O, E>> + Send;

    /// The result that classifies the sources.
    fn result(&self) -> Result<&O, &E>;

    /// Retire the timer after Kafka commits and all required dedup writes
    /// succeed. A run of messages has no timer.
    fn retire_timer(&mut self, _: &Recorded) -> impl Future<Output = bool> + Send {
        ready(true)
    }

    /// Commits each source in offset order. Returns the result of each call
    /// that settles, and the result of a discarded call, which settles no
    /// event.
    fn commit(
        self,
        recorded: Recorded,
    ) -> impl Future<Output = (Self::Results, Option<Result<O, E>>)> + Send;

    /// Aborts each source, and returns every result, a discarded call last.
    fn abort(self) -> impl Future<Output = Self::Results> + Send;
}

/// The source of a single event, and the result of its call.
pub(crate) struct One<G, O, E>(pub(crate) G, pub(crate) Result<O, E>);

/// The sources of a run that ended, each with the output of its own call, in
/// offset order. The head holds the output of the end, which carries the
/// run's flushed objects. `discarded` holds the error of the call after
/// them that the leaf discarded. That call settles no event, so it gets
/// `after_abort`.
///
/// Only the constructors of
/// [`RunRecords`](crate::consumer::middleware::run::RunRecords) make it, in
/// the fold that ran the calls, and only
/// [`RunOutcome::map`](crate::consumer::middleware::run::RunOutcome::map)
/// changes it.
pub(crate) struct Many<G, O, E> {
    pub(in crate::consumer::middleware) first: (G, O),
    pub(in crate::consumer::middleware) rest: Vec<(G, O)>,
    pub(in crate::consumer::middleware) discarded: Option<E>,
}

impl From<Restored> for Recorded {
    fn from(_: Restored) -> Self {
        Self(())
    }
}

impl<G, O, E> Sources<O, E> for One<G, O, E>
where
    G: Uncommitted + Send,
    O: Send,
    E: Send,
{
    type Results = Once<Result<O, E>>;

    fn prepare_timer(&mut self, plan: TimerPlan) -> impl Future<Output = Option<Prepared>> + Send {
        self.0.prepare_timer(plan)
    }

    fn finish_timer(&mut self, timer: Prepared) -> impl Future<Output = bool> + Send {
        self.0.finish_timer(timer)
    }

    fn result(&self) -> Result<&O, &E> {
        self.1.as_ref()
    }

    fn retire_timer(&mut self, recorded: &Recorded) -> impl Future<Output = bool> + Send {
        self.0.retire_timer(recorded)
    }

    async fn commit(self, _: Recorded) -> (Self::Results, Option<Result<O, E>>) {
        self.0.commit().await;
        (once(self.1), None)
    }

    fn abort(self) -> impl Future<Output = Self::Results> + Send {
        abort([self.0], once(self.1))
    }
}

impl<G, O, E> Many<G, O, E> {
    /// The count of calls that settle, one for each source.
    pub(crate) fn calls(&self) -> usize {
        self.rest.len() + 1
    }

    /// Ends each source with `end`, in offset order. Returns the result of
    /// each call that settles, and the error of the discarded call. The
    /// results take one allocation, because each source leaves its pair.
    async fn end<F>(self, end: impl Fn(G) -> F) -> (Vec<Result<O, E>>, Option<Result<O, E>>)
    where
        F: Future<Output = ()>,
    {
        let discarded = usize::from(self.discarded.is_some());
        let mut results = Vec::with_capacity(self.rest.len() + 1 + discarded);
        for (source, output) in once(self.first).chain(self.rest) {
            end(source).await;
            results.push(Ok(output));
        }
        (results, self.discarded.map(Err))
    }
}

impl<G, O, E> Sources<O, E> for Many<G, O, E>
where
    G: Uncommitted + Send,
    O: Send,
    E: Send,
{
    type Results = IntoIter<Result<O, E>>;

    /// The output of the end, which settles every call of the run.
    fn result(&self) -> Result<&O, &E> {
        Ok(&self.first.1)
    }

    async fn commit(self, _: Recorded) -> (Self::Results, Option<Result<O, E>>) {
        let (results, discarded) = self.end(G::commit).await;
        (results.into_iter(), discarded)
    }

    async fn abort(self) -> Self::Results {
        let (mut results, discarded) = self.end(G::abort).await;
        results.extend(discarded);
        results.into_iter()
    }
}

/// Records the session's dedup id and the later ids of `persisted`, in the
/// order of `persisted`. It skips the ids that a whole checkpoint of the run
/// recorded. Returns `None` when shutdown stops a record.
///
/// The stage names exactly the messages whose calls it settles. So settle
/// records the same ids that admission records from a Committed row.
pub(super) async fn record<L: StateLifecycle + MarkerIdentity>(
    lifecycle: &L,
    persisted: &Persisted,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Copy + Send + Sync,
) -> Option<Recorded> {
    let (head, later) = (lifecycle.message_marker(), persisted.later());
    let recorded = lifecycle.attempt_view().run_view().recorded_count();
    let count = (usize::from(head.is_some()) + later.len()).saturating_sub(recorded);
    if let Some(count) = NonZeroUsize::new(count) {
        let later = later.ids().map(MessageMarker::new);
        let markers = head.into_iter().chain(later).skip(recorded);
        record_all(lifecycle, markers, count, persisted, alert, shutdown).await?;
    }
    Some(Recorded(()))
}

/// Records the dedup ids of the earlier calls of a run that a whole
/// checkpoint completed, in the order of its `Persisted` proof. It skips the
/// ids that an earlier checkpoint of the run recorded. `completed` is `None`
/// when the checkpoint completed no call. Returns `None` when shutdown stops
/// a record.
pub(super) async fn record_completed<L: StateLifecycle>(
    lifecycle: &L,
    completed: Option<(Persisted, EarlierCalls)>,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Copy + Send + Sync,
) -> Option<Recorded> {
    let Some((persisted, returned)) = completed else {
        return Some(Recorded(()));
    };
    let Some((markers, count)) = returned.unrecorded() else {
        return Some(Recorded(()));
    };
    let all = record_all(lifecycle, markers, count, &persisted, alert, shutdown).await?;
    lifecycle.attempt_view().run_view().recorded(returned, all);
    Some(Recorded(()))
}

/// Records the dedup ids `markers`, each until it succeeds. After a promote,
/// two or more records run at once, at most `count` together, and admission
/// completes an interrupted record from the Committed row. After a clean
/// stage, they run in offset order. An interrupted record then leaves a
/// prefix, so an older message never runs again after a newer one was
/// filtered. Returns `None` when shutdown stops a record.
///
/// One record runs directly, with no allocation, because it is the record of
/// each single event.
async fn record_all<L: StateLifecycle>(
    lifecycle: &L,
    markers: impl Iterator<Item = MessageMarker> + Send,
    count: NonZeroUsize,
    persisted: &Persisted,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Copy + Send + Sync,
) -> Option<RecordedAll> {
    let markers = stream::iter(markers);
    let write = move |marker| cooperative(record_required(lifecycle, marker, alert, shutdown));
    let recorded_all = match persisted {
        Persisted::Promoted(_) if count.get() > 1 => {
            let concurrent = markers.map(write).buffer_unordered(count.get());
            concurrent.all(ready).await
        }
        Persisted::Promoted(_) | Persisted::Clean(_) => markers.then(write).all(ready).await,
    };
    recorded_all.then_some(RecordedAll(()))
}

/// Binds the sealed session lifecycle of `context` for the settlement
/// boundary. Fails only when the context is terminated, because
/// [`LifecycleAccess`] ignores registration. A context with no session has
/// no stage and no dedup record, so the failure is a [`Recorded`].
pub(super) fn settle_lifecycle<C: EventContext>(context: &C) -> Result<C::State, Recorded> {
    context
        .state(Registered::new(LifecycleAccess))
        .map_err(|_| Recorded(()))
}

/// Closes [`Sources`] to this module.
mod sealed {
    pub trait Sealed {}
    impl<G, O, E> Sealed for super::One<G, O, E> {}
    impl<G, O, E> Sealed for super::Many<G, O, E> {}
}
