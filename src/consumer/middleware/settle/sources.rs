//! The shapes of the sources that one settle resolves: a single event, or a
//! run that ended.

use std::convert::Infallible;
use std::future::{Future, ready};
use std::iter::{Once, once};
use std::num::NonZeroUsize;
use std::vec::IntoIter;

use futures::future::OptionFuture;
use futures::{FutureExt, StreamExt, stream};
use tokio::task::coop::cooperative;

use super::{abort, record_required};
use crate::consumer::Uncommitted;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::run::SplitCause;
use crate::consumer::partition::RunBuf;
use crate::error::RetryAlert;
use crate::state::descriptor::Registered;
use crate::state::marker::LaterIds;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::{
    MarkerIdentity, MessageMarker, Persisted, Restored, StateLifecycle,
};

/// Shows that every record of one call of [`record_all`] succeeded. Only
/// `record_all` makes it.
pub(crate) struct RecordedAll(());

/// Shows that the sources can commit. Each dedup record that a success needs
/// succeeded. A result needs none when the stage restored or the context has
/// no session. Only this module makes this value, and [`Sources::commit`] is
/// the only step in settle that commits a source.
pub(crate) struct Recorded(());

/// The sources that one settle resolves, each with the result of its own
/// call, in offset order.
///
/// [`One`] contains a single event, and [`Many`] contains a run that ended.
/// Each dispatch strategy builds only the shapes that it dispatches, so the
/// single-event strategy compiles no run code.
pub(crate) trait Sources<O, E>: Send + Sized + sealed::Sealed {
    /// The result of each call, in offset order.
    type Results: DoubleEndedIterator<Item = Result<O, E>> + Send;
    /// What a split returns to the dispatch.
    type Split;

    /// The result that classifies the sources.
    fn result(&self) -> Result<&O, &E>;

    /// Records the session's dedup id and the dedup id of each later source,
    /// in the order of `persisted`. Returns `None` when shutdown
    /// stops a record.
    fn record<L: StateLifecycle + MarkerIdentity>(
        &self,
        lifecycle: &L,
        persisted: Persisted,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Copy + Send + Sync,
    ) -> impl Future<Output = Option<Recorded>> + Send;

    /// Takes the sources apart for a split after a rejected stage, or returns
    /// them whole when they cannot split.
    fn into_split(self) -> Result<(Self::Split, Self::Results), Self>;

    /// Commits each source in offset order, and returns the results.
    fn commit(self, recorded: Recorded) -> impl Future<Output = Self::Results> + Send;

    /// Aborts each source, and returns the results.
    fn abort(self) -> impl Future<Output = Self::Results> + Send;
}

/// The source of a single event, and the result of its call. It never
/// splits, so its split type has no value.
pub(crate) struct One<G, O, E>(pub(crate) G, pub(crate) Result<O, E>);

/// The sources of a run that ended, each with the output of its own call, in
/// offset order. The head holds the output of the end, which carries the
/// run's flushed objects. `later` holds the dedup ids of the other sources.
///
/// Only [`RunRecords::ended`](crate::consumer::middleware::run::RunRecords::ended)
/// makes it, in the fold that ran the calls, and only
/// [`RunOutcome::map`](crate::consumer::middleware::run::RunOutcome::map)
/// changes it.
pub(crate) struct Many<G, O> {
    pub(in crate::consumer::middleware) first: (G, O),
    pub(in crate::consumer::middleware) rest: Vec<(G, O)>,
    pub(in crate::consumer::middleware) later: LaterIds,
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
    type Split = Infallible;

    fn result(&self) -> Result<&O, &E> {
        self.1.as_ref()
    }

    fn record<L: StateLifecycle + MarkerIdentity>(
        &self,
        lifecycle: &L,
        _: Persisted,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Copy + Send + Sync,
    ) -> impl Future<Output = Option<Recorded>> + Send {
        let head = lifecycle.message_marker();
        let write = head.map(|marker| record_required(lifecycle, marker, alert, shutdown));
        OptionFuture::from(write).map(|recorded| recorded.unwrap_or(true).then_some(Recorded(())))
    }

    fn into_split(self) -> Result<(Infallible, Self::Results), Self> {
        Err(self)
    }

    async fn commit(self, _: Recorded) -> Self::Results {
        self.0.commit().await;
        once(self.1)
    }

    fn abort(self) -> impl Future<Output = Self::Results> + Send {
        abort([self.0], once(self.1))
    }
}

impl<G, O> Many<G, O> {
    /// The count of calls that ran, one for each source.
    pub(crate) fn calls(&self) -> usize {
        self.rest.len() + 1
    }

    /// Ends each source with `end`, in offset order, and returns the
    /// result of each call. The results take one allocation, because each
    /// source leaves its pair.
    async fn end<E, F: Future<Output = ()>>(self, end: impl Fn(G) -> F) -> IntoIter<Result<O, E>> {
        let mut results = Vec::with_capacity(self.rest.len() + 1);
        for (source, output) in once(self.first).chain(self.rest) {
            end(source).await;
            results.push(Ok(output));
        }
        results.into_iter()
    }
}

impl<G, O, E> Sources<O, E> for Many<G, O>
where
    G: Uncommitted + Send,
    O: Send,
    E: Send,
{
    type Results = IntoIter<Result<O, E>>;
    type Split = (SplitCause, RunBuf<G>);

    /// The output of the end, which settles every call of the run.
    fn result(&self) -> Result<&O, &E> {
        Ok(&self.first.1)
    }

    fn record<L: StateLifecycle + MarkerIdentity>(
        &self,
        lifecycle: &L,
        persisted: Persisted,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Copy + Send + Sync,
    ) -> impl Future<Output = Option<Recorded>> + Send {
        // A `context.commit()` of the run already recorded the ids of its
        // earlier calls, so the end records only the ids after them.
        let recorded = lifecycle.attempt_view().run_view().recorded_count();
        let later = self.later.ids().map(MessageMarker::new);
        let markers = lifecycle
            .message_marker()
            .into_iter()
            .chain(later)
            .skip(recorded);
        let count = NonZeroUsize::new(self.calls().saturating_sub(recorded));
        let write =
            count.map(|count| record_all(lifecycle, markers, count, persisted, alert, shutdown));
        OptionFuture::from(write).map(|recorded_all| {
            recorded_all
                .unwrap_or(Some(RecordedAll(())))
                .map(|_| Recorded(()))
        })
    }

    /// A run of one call does not split. Its source commits with no record,
    /// as a single event does.
    fn into_split(self) -> Result<(Self::Split, Self::Results), Self> {
        if self.rest.is_empty() {
            return Err(self);
        }
        let pairs = once(self.first).chain(self.rest);
        let (guards, results): (RunBuf<_>, Vec<_>) =
            pairs.map(|(guard, output)| (guard, Ok(output))).unzip();
        Ok(((SplitCause::StageRejected, guards), results.into_iter()))
    }

    fn commit(self, _: Recorded) -> impl Future<Output = Self::Results> + Send {
        self.end(G::commit)
    }

    fn abort(self) -> impl Future<Output = Self::Results> + Send {
        self.end(G::abort)
    }
}

/// Records the dedup ids `markers`, each until it succeeds. After a promote,
/// the records run at once, at most `count` together, and admission
/// completes an interrupted record from the Committed row. After a clean
/// stage, they run in offset order. An interrupted record then leaves a
/// prefix, so an older message never runs again after a newer one was
/// filtered. Returns `None` when shutdown stops a record.
pub(super) async fn record_all<L: StateLifecycle>(
    lifecycle: &L,
    markers: impl Iterator<Item = MessageMarker> + Send,
    count: NonZeroUsize,
    persisted: Persisted,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Copy + Send + Sync,
) -> Option<RecordedAll> {
    let markers = stream::iter(markers);
    let write = move |marker| cooperative(record_required(lifecycle, marker, alert, shutdown));
    let recorded_all = match persisted {
        Persisted::Promoted(_) => {
            let concurrent = markers.map(write).buffer_unordered(count.get());
            concurrent.all(ready).await
        }
        Persisted::Clean(_) => markers.then(write).all(ready).await,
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
    impl<G, O> Sealed for super::Many<G, O> {}
}
