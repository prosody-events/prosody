//! The shapes of the sources that one settle resolves: a single event, or a
//! run that ended.

use std::convert::Infallible;
use std::future::{Future, ready};
use std::iter::{Chain, Map, Once, once};
use std::vec::IntoIter;

use futures::future::OptionFuture;
use futures::{FutureExt, StreamExt, stream};
use tokio::task::coop::cooperative;

use super::{abort, record_required};
use crate::consumer::Uncommitted;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::deduplication::Outputs;
use crate::consumer::middleware::run::{RunSources, SplitCause};
use crate::consumer::partition::Rest;
use crate::error::RetryAlert;
use crate::state::descriptor::Registered;
use crate::state::marker::RunList;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::{
    MarkerIdentity, MessageMarker, Promoted, Restored, StateLifecycle,
};

/// The order in which settle records the dedup ids of its sources.
#[derive(Clone, Copy)]
pub(crate) enum Order {
    /// All at once. Admission completes an interrupted record from the
    /// Committed row that the promote wrote.
    Concurrent,
    /// In offset order. An interrupted record then leaves a prefix, so an
    /// older message never runs again after a newer one was filtered.
    Offset,
}

/// Shows that the sources can commit. Each dedup record that a success
/// requires landed, or the result requires none, because the stage restored
/// or the context has no session. Only this module makes this value, and
/// [`Sources::commit`] is the only step in settle that commits a source.
pub(crate) struct Recorded(());

/// Shows that a context has no session, so it has no stage and no dedup
/// record. Only [`settle_lifecycle`] makes this value.
pub(super) struct NoSession(());

/// The sources that one settle resolves, each with the result of its own
/// call, in offset order.
///
/// [`One`] holds a single event, and [`Many`] holds a run that ended. Each
/// dispatch strategy builds only the shapes that it dispatches, so settle
/// holds no run code for the singles strategy.
pub(crate) trait Sources<O, E>: Send + Sized + sealed::Sealed {
    /// The result of each call, in offset order.
    type Results: DoubleEndedIterator<Item = Result<O, E>> + Send;
    /// What a split gives back to the dispatch.
    type Split;

    /// The result that classifies the sources.
    fn result(&self) -> Result<&O, &E>;

    /// Records the session's dedup id and the dedup id of each later source,
    /// in `order`. Returns `None` when shutdown stops a record.
    fn record<L: StateLifecycle + MarkerIdentity>(
        &self,
        lifecycle: &L,
        promoted: Promoted,
        order: Order,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Copy + Send + Sync,
    ) -> impl Future<Output = Option<Recorded>> + Send;

    /// Takes the sources apart for a split after a rejected stage, or gives
    /// them back whole when they cannot split.
    fn into_split(self) -> Result<(Self::Split, Self::Results), Self>;

    /// Commits each source in offset order, and gives back the results.
    fn commit(self, recorded: Recorded) -> impl Future<Output = Self::Results> + Send;

    /// Aborts each source, and gives back the results.
    fn abort(self) -> impl Future<Output = Self::Results> + Send;
}

/// The source of a single event, and the result of its call. It never
/// splits, so its split type has no value.
pub(crate) struct One<G, O, E>(pub(crate) G, pub(crate) Result<O, E>);

/// The sources of a run that ended, each with the output of its own call, in
/// offset order.
///
/// [`Many::pair`] is the only constructor. It takes the guards and their ids
/// from one [`RunSources`]. Only the fold of the calls makes the [`Outputs`],
/// so each guard gets the output of its own call.
pub(crate) struct Many<G, O> {
    guards: Vec<G>,
    first: O,
    rest: Vec<O>,
    later: RunList,
}

/// The results of a run that ended. Every call of the run succeeded.
type Ended<O, E> = Map<Chain<Once<O>, IntoIter<O>>, fn(O) -> Result<O, E>>;

impl From<Restored> for Recorded {
    fn from(_: Restored) -> Self {
        Self(())
    }
}

impl From<NoSession> for Recorded {
    fn from(_: NoSession) -> Self {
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
        _: Promoted,
        _: Order,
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
    /// Pairs `first` with the head of `sources`, and each output of `rest`
    /// with the next message. Returns the messages after the calls, which a
    /// cut leaves for a new attempt.
    pub(crate) fn pair(
        sources: RunSources<G>,
        first: O,
        rest: Outputs<O>,
    ) -> (Self, Option<Rest<G>>) {
        let rest = Vec::from(rest);
        let (guards, later, after) = sources.cut(rest.len() + 1);
        let many = Self {
            guards,
            first,
            rest,
            later,
        };
        (many, after)
    }

    /// The guards and the result of each call.
    fn into_parts<E>(self) -> (Vec<G>, Ended<O, E>) {
        let ok: fn(O) -> Result<O, E> = Ok;
        (self.guards, once(self.first).chain(self.rest).map(ok))
    }
}

impl<G, O, E> Sources<O, E> for Many<G, O>
where
    G: Uncommitted + Send,
    O: Send,
{
    type Results = Ended<O, E>;
    type Split = (SplitCause, Vec<G>);

    /// The output of the end, which settles every call of the run.
    fn result(&self) -> Result<&O, &E> {
        Ok(&self.first)
    }

    fn record<L: StateLifecycle + MarkerIdentity>(
        &self,
        lifecycle: &L,
        _: Promoted,
        order: Order,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Copy + Send + Sync,
    ) -> impl Future<Output = Option<Recorded>> + Send {
        let count = self.later.len() + 1;
        let later = self.later.ids().map(MessageMarker::new);
        let markers = stream::iter(lifecycle.message_marker().into_iter().chain(later));
        let write = move |marker| cooperative(record_required(lifecycle, marker, alert, shutdown));
        async move {
            let recorded = match order {
                Order::Concurrent => markers.map(write).buffer_unordered(count).all(ready).await,
                Order::Offset => markers.then(write).all(ready).await,
            };
            recorded.then_some(Recorded(()))
        }
    }

    /// A run of one call does not split. Its source commits with no record,
    /// as a single event does.
    fn into_split(self) -> Result<(Self::Split, Self::Results), Self> {
        if self.rest.is_empty() {
            return Err(self);
        }
        let (guards, results) = self.into_parts();
        Ok(((SplitCause::Stage, guards), results))
    }

    async fn commit(self, _: Recorded) -> Self::Results {
        let (guards, results) = self.into_parts();
        for guard in guards {
            guard.commit().await;
        }
        results
    }

    fn abort(self) -> impl Future<Output = Self::Results> + Send {
        let (guards, results) = self.into_parts();
        abort(guards, results)
    }
}

/// Binds the sealed session lifecycle of `context` for the settlement
/// boundary. Fails only when the context is terminated, because
/// [`LifecycleAccess`] ignores registration.
pub(super) fn settle_lifecycle<C: EventContext>(context: &C) -> Result<C::State, NoSession> {
    context
        .state(Registered::new(LifecycleAccess))
        .map_err(|_| NoSession(()))
}

/// Closes [`Sources`] to this module.
mod sealed {
    pub trait Sealed {}
    impl<G, O, E> Sealed for super::One<G, O, E> {}
    impl<G, O> Sealed for super::Many<G, O> {}
}
