//! The selection of a partition follows its `Option`.

use crate::batch::{CancelSignal, Sends};
use crate::coordinator::{Completes, Decide, SessionStage, Transactional};
use crate::state::session::sealed::{MarkerIdentity, Persisted, StateLifecycle};
use quickcheck_macros::quickcheck;
use std::convert::Infallible;
use std::future::{Future, Pending, pending};

/// A partition coordinator that reports a fixed selection and never sends.
#[derive(Clone, Copy)]
struct Fixed(bool);

impl Transactional for Fixed {
    type Committed = Infallible;
    type Decided = Infallible;
    type Error = Infallible;
    type Prepared = Infallible;

    fn selected(&self) -> bool {
        self.0
    }

    fn prepare<'a>(
        &'a self,
        sends: Sends,
        _cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<Infallible, Infallible>> + Send + 'a, Sends> {
        Err::<Pending<_>, _>(sends)
    }

    fn abort(&self, _prepared: Infallible) -> impl Future<Output = ()> + Send + '_ {
        pending()
    }

    fn decide<'a, L>(
        &'a self,
        _prepared: Infallible,
        _session: &'a L,
        _stage: SessionStage<L>,
        _completes: Completes<'a>,
    ) -> impl Future<Output = Decide<Infallible, L>> + Send + 'a
    where
        L: StateLifecycle + MarkerIdentity,
    {
        pending()
    }

    fn commit<'a>(
        &'a self,
        _decided: Infallible,
        _promoted: &'a Persisted,
    ) -> impl Future<Output = Option<Infallible>> + Send + 'a {
        pending()
    }

    fn retire(&self, _committed: Infallible) -> impl Future<Output = ()> + Send + '_ {
        pending()
    }
}

/// A partition sends transactionally exactly when it holds a coordinator that
/// is selected. `None` never sends.
///
/// Falsify: report every `Some` as selected.
#[quickcheck]
fn prop_selection_follows_the_coordinator(partition: Option<bool>) -> bool {
    partition.map(Fixed).selected() == (partition == Some(true))
}
