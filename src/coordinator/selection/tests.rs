//! Only a selected partition sends transactionally.

use crate::batch::{CancelSignal, Sends};
use crate::coordinator::{Completes, Decide, Selection, SessionStage, Transactional};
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

/// A partition sends transactionally exactly when it is selected and its
/// coordinator is selected. A draining partition never sends.
///
/// Falsify: report a draining partition as selected.
#[quickcheck]
fn prop_only_a_selected_partition_sends(state: u8, inner: bool) -> bool {
    let (partition, expected) = match state % 3 {
        0 => (Selection::Off, false),
        1 => (Selection::Draining(Fixed(inner)), false),
        _ => (Selection::Selected(Fixed(inner)), inner),
    };
    partition.selected() == expected
}
