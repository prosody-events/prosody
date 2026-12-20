//! The settlement of a final success whose held sends wait in an open Kafka
//! transaction.

use super::sources::{Recorded, record};
use crate::coordinator::Transactional;
use crate::error::RetryAlert;
use crate::state::session::StageResult;
use crate::state::session::sealed::{MarkerIdentity, StateLifecycle, restore};

/// The decided batch of a session's partition.
pub(super) type Decided<L> = <<L as StateLifecycle>::Transactional as Transactional>::Decided;

/// The open transaction of a session's partition.
pub(super) type Prepared<L> = <<L as StateLifecycle>::Transactional as Transactional>::Prepared;

/// Publishes `prepared`, the transaction of the final success of `lifecycle`,
/// whose stage result is `stage`. See [`Transactional::publish`].
///
/// Returns the proof that the dedup ids recorded and the decided batch, after
/// Kafka committed. The caller commits the sources and then retires the
/// batch. Returns no proof when the publish failed, so the sources abandon. A
/// publish with no decision restores the stage first.
pub(super) async fn publish<L>(
    lifecycle: &L,
    prepared: Prepared<L>,
    stage: StageResult<L::Cell, L::Checks>,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Copy + Send + Sync,
) -> (Option<Recorded>, Option<Decided<L>>)
where
    L: StateLifecycle + MarkerIdentity,
{
    let record = |persisted| record(lifecycle, persisted, alert, shutdown);
    let published = lifecycle
        .transactional()
        .publish(prepared, lifecycle, stage, record, alert, shutdown)
        .await;
    match published {
        Ok((recorded, decided)) => (Some(recorded), Some(decided)),
        Err(Some(stage)) => {
            // An incomplete restore leaves the residue to admission.
            let _ = restore(Some(stage), alert, shutdown).await;
            (None, None)
        }
        Err(None) => (None, None),
    }
}
