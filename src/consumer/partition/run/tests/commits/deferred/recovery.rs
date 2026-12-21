//! Interrupt recovery while the original timer still owns the queue row.

use super::*;
use crate::error::ErrorCategory;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::tests::transactional::broker::Broker;
use parking_lot::Mutex;

/// The owner cannot read the marker of the original delivery.
pub(super) async fn incomplete<S, H>(
    fixture: &Fixture<S>,
    handler: &H,
    event: PendingTimer<S>,
    raw: &MemoryCellStore,
    broker: &Broker,
    decisions: &Decisions,
) -> Result<()>
where
    S: TriggerStore,
    H: EventHandler<Payload = Value>,
{
    let poison = Poison::MarkerRead(ErrorCategory::Permanent);
    let failing = FailingCellStore::with_handle(raw.clone(), Arc::new(Mutex::new(Some(poison))));
    let cells = selected::Cells::new(failing);
    let blocked = selected::owner(
        &cells,
        fixture.dedup.clone(),
        fixture.segment,
        broker,
        decisions.clone(),
    )?;
    let stop = Stop::new(IDENTITY.topic.into(), IDENTITY.partition);
    let retry = event.trigger().clone();
    fixture.dispatch(event, handler, &blocked, &stop).await?;
    ensure!(
        stop.is_set() && cells.marker_reads() > 0,
        "incomplete admission did not stop the owner"
    );

    // The abort removes the delivery from this scheduler.
    // Reload the same durable tag as a new owner would.
    ensure!(
        fixture
            .timers
            .current_timer_tag(&fixture.key, retry.time, retry.timer_type)
            .await?
            == Some(retry.tag),
        "incomplete admission lost the durable retry"
    );
    fixture.timers.schedule_trigger(retry).await?;
    Ok(())
}

/// Stop the next owner after it clears the original decision.
pub(super) async fn interrupt<S: TriggerStore>(
    fixture: &Fixture<S>,
    cells: &selected::Cells,
    broker: &Broker,
    decisions: &Decisions,
) -> Result<()> {
    let crashed = &fixture.tally.crashed;
    let partial = selected::owner(
        cells,
        fixture.dedup.clone(),
        fixture.segment,
        broker,
        decisions.stalling(Stall::Cleared, crashed.clone()),
    )?;
    let interrupted = async {
        select! {
            () = crashed.notified() => true,
            _ = partial.recover(&fixture.timers) => false,
        }
    };
    ensure!(
        timeout(GUARD, interrupted).await?,
        "recovery missed its crash point"
    );
    Ok(())
}
