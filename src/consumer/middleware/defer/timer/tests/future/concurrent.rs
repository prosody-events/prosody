//! Timer operations that overlap on one event context.

use super::{APPLICATION, SCHEDULE_TIME};
use crate::Key;
use crate::consumer::event_context::EventContext;
use crate::state::tests::support::Hold;
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::TriggerStore;
use crate::timers::{TimerChange, TimerManager};
use color_eyre::eyre::{Result, bail, ensure, eyre};
use futures::pin_mut;
use std::time::Duration;
use tokio::time::timeout;

pub(super) async fn overlap<T: TriggerStore>(
    wrapped: &impl EventContext,
    probe: &Hold,
    first: CompactDateTime,
    time: CompactDateTime,
    manager: &TimerManager<T>,
    key: &Key,
) -> Result<()> {
    // Delay the negative queue reply across the due time. A clone
    // of the same hook context then tries to schedule the same time.
    probe.arm(1);
    let early = SCHEDULE_TIME.scope(first, wrapped.schedule(time, APPLICATION));
    pin_mut!(early);
    tokio::select! {
        entered = timeout(Duration::from_secs(10), probe.entered()) => entered?,
        _ = &mut early => bail!("the schedule skipped the probe"),
    }

    let clone = (*wrapped).clone();
    let due = SCHEDULE_TIME.scope(time, clone.schedule(time, APPLICATION));
    pin_mut!(due);
    assert!(
        futures::poll!(due.as_mut()).is_pending(),
        "the repeat ran early"
    );
    // The actor answers any earlier ownership check before this list.
    assert!(manager.scheduled_times(key, APPLICATION).await?.is_empty());
    probe.release();
    tokio::try_join!(biased; due, early)?;
    Ok(())
}

/// A list read can stay pending while a commit flushes the held changes.
/// The single-thread runtime cannot answer the actor request during this poll.
pub(super) async fn with_pending_read(
    context: &impl EventContext,
    change: &TimerChange,
) -> Result<()> {
    let read = context.scheduled(APPLICATION);
    tokio::pin!(read);
    ensure!(
        futures::poll!(read.as_mut()).is_pending(),
        "the list must wait for the actor"
    );
    context.cancel();
    timeout(Duration::from_secs(10), context.apply_timers(change))
        .await
        .map_err(|_| eyre!("a pending list blocked the flush"))??;
    Ok(())
}
