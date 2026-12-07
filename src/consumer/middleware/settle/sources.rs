//! The shapes of the sources that one settle resolves: a single event, or a
//! run that ended.

use std::convert::Infallible;
use std::future::{Future, ready};
use std::iter::{Chain, Map, Once, once};
use std::vec::IntoIter;

use futures::future::OptionFuture;
use futures::{FutureExt, StreamExt, stream};
use tokio::task::coop::cooperative;

use super::record_required;
use crate::consumer::Uncommitted;
use crate::consumer::middleware::run::{RunIds, SplitCause};
use crate::consumer::partition::{Rest, Run};
use crate::error::RetryAlert;
use crate::state::marker::RunList;
use crate::state::session::sealed::{MarkerIdentity, MessageMarker, StateLifecycle};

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

/// The sources that one settle resolves, each with the result of its own
/// call, in offset order.
///
/// [`One`] holds a single event, and [`Many`] holds a run that ended. Each
/// dispatch strategy builds only the shapes that it dispatches, so settle
/// holds no run code for the singles strategy.
pub(crate) trait Sources<O, E>: Send + Sized + sealed::Sealed {
    /// The offset guards, in offset order.
    type Guards: IntoIterator<Item: Uncommitted + Send, IntoIter: Send> + Send;
    /// The result of each call, in offset order.
    type Results: DoubleEndedIterator<Item = Result<O, E>> + Send;
    /// What a split gives back to the dispatch.
    type Split;

    /// The result that classifies the sources. `None` is a final success.
    fn result(&self) -> Option<Result<&O, &E>>;

    /// Records the session's dedup id and the dedup id of each later source,
    /// in `order`. Returns `false` when shutdown stops a record.
    fn record<L: StateLifecycle + MarkerIdentity>(
        &self,
        lifecycle: &L,
        order: Order,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Copy + Send + Sync,
    ) -> impl Future<Output = bool> + Send;

    /// Takes the sources apart for a split after a rejected stage, or gives
    /// them back whole when they cannot split.
    fn into_split(self) -> Result<(Self::Split, Self::Results), Self>;

    /// The guards and the results.
    fn into_parts(self) -> (Self::Guards, Self::Results);
}

/// The source of a single event, and the result of its call. It never
/// splits, so its split type has no value.
pub(crate) struct One<G, O, E>(pub(crate) G, pub(crate) Result<O, E>);

/// The sources of a run that ended, each with the output of its own call, in
/// offset order.
///
/// A source commits only with the output of its own call. [`Many::pair`] is
/// the only constructor, and it cuts the run after its calls, so the guards
/// never outnumber the outputs. The stack holds only clones of the messages,
/// so [`Ran`](crate::consumer::middleware::run::Ran) cannot hold the guards,
/// and `pair` pairs them by count.
pub(crate) struct Many<G, O> {
    guards: Vec<G>,
    first: O,
    rest: Vec<O>,
    later: RunList,
}

impl<G, O, E> Sources<O, E> for One<G, O, E>
where
    G: Uncommitted + Send,
    O: Send,
    E: Send,
{
    type Guards = [G; 1];
    type Results = Once<Result<O, E>>;
    type Split = Infallible;

    fn result(&self) -> Option<Result<&O, &E>> {
        Some(self.1.as_ref())
    }

    fn record<L: StateLifecycle + MarkerIdentity>(
        &self,
        lifecycle: &L,
        _: Order,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Copy + Send + Sync,
    ) -> impl Future<Output = bool> + Send {
        let head = lifecycle.message_marker();
        let write = head.map(|marker| record_required(lifecycle, marker, alert, shutdown));
        OptionFuture::from(write).map(|recorded| recorded.unwrap_or(true))
    }

    fn into_split(self) -> Result<(Infallible, Self::Results), Self> {
        Err(self)
    }

    fn into_parts(self) -> (Self::Guards, Self::Results) {
        ([self.0], once(self.1))
    }
}

impl<G, O> Many<G, O> {
    /// Pairs `first` with the head of `run`, and each output of `rest` with
    /// the next message. Returns the messages after the calls, which a cut
    /// leaves for a new attempt. `ids` must hold the dedup ids of `run`.
    pub(crate) fn pair(
        run: Run<G>,
        ids: &RunIds,
        first: O,
        rest: Vec<O>,
    ) -> (Self, Option<Rest<G>>) {
        let calls = rest.len() + 1;
        let (guards, after) = run.cut(calls);
        let later = ids.list(calls);
        (
            Self {
                guards,
                first,
                rest,
                later,
            },
            after,
        )
    }
}

impl<G, O, E> Sources<O, E> for Many<G, O>
where
    G: Uncommitted + Send,
    O: Send,
{
    type Guards = Vec<G>;
    type Results = Map<Chain<Once<O>, IntoIter<O>>, fn(O) -> Result<O, E>>;
    type Split = (SplitCause, Vec<G>);

    /// None: a run that ended is a final success, because the fold ends a
    /// run only after calls whose outputs settle their events.
    fn result(&self) -> Option<Result<&O, &E>> {
        None
    }

    fn record<L: StateLifecycle + MarkerIdentity>(
        &self,
        lifecycle: &L,
        order: Order,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Copy + Send + Sync,
    ) -> impl Future<Output = bool> + Send {
        let count = self.later.len() + 1;
        let later = self.later.ids().map(MessageMarker::new);
        let markers = stream::iter(lifecycle.message_marker().into_iter().chain(later));
        let write = move |marker| cooperative(record_required(lifecycle, marker, alert, shutdown));
        async move {
            match order {
                Order::Concurrent => markers.map(write).buffer_unordered(count).all(ready).await,
                Order::Offset => markers.then(write).all(ready).await,
            }
        }
    }

    /// A run of one call does not split. Its source commits with no record,
    /// as a single event does.
    fn into_split(self) -> Result<(Self::Split, Self::Results), Self> {
        if self.rest.is_empty() {
            return Err(self);
        }
        let (guards, results) = Sources::<O, E>::into_parts(self);
        Ok(((SplitCause::Stage, guards), results))
    }

    fn into_parts(self) -> (Self::Guards, Self::Results) {
        let ok: fn(O) -> Result<O, E> = Ok;
        (self.guards, once(self.first).chain(self.rest).map(ok))
    }
}

/// Closes [`Sources`] to this module.
mod sealed {
    pub trait Sealed {}
    impl<G, O, E> Sealed for super::One<G, O, E> {}
    impl<G, O> Sealed for super::Many<G, O> {}
}
