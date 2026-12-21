//! The redelivery of every message to the owner that follows a crash or a
//! stopped partition.

use std::collections::VecDeque;
use std::sync::Arc;

use color_eyre::eyre::{Result, ensure};
use serde_json::Value;
use tokio::task::yield_now;
use tokio::time::timeout;
use uuid::Uuid;

use super::super::leaf::{Script, Step};
use super::super::{Adapter, drain, events, tracker};
use super::selected::{self, Decisions};
use super::{Commit, GUARD, Plan, Publisher, Tally, filter};
use crate::consumer::EventHandler;
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::run::RunHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::{ShutdownPhase, Stop};
use crate::loader::MessageLoader;
use crate::state::manager::PartitionStateManager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::session::EventSession;
use crate::timers::test_support::setup_timer_manager;

/// The messages of the key in the stop test.
const LENGTH: usize = 3;

/// A Kafka commit that fails after the decision stops the partition for the
/// rest of the assignment. The messages of one key dispatch alone, and each
/// call sends one record. Message 0 loses the writer, so messages 1 and 2 do
/// not run before the next owner. No offset commits, the stall detection
/// reports the partition, and the segment row keeps the decision. The next
/// owner publishes the batch, then runs messages 1 and 2 in offset order.
#[test]
fn a_lost_writer_stops_the_partition_until_the_next_owner() -> Result<()> {
    paused(lost_writer())
}

async fn lost_writer() -> Result<()> {
    let cells = selected::cells(&MemoryCellStore::new(MemoryCells::new()), false)?;
    let dedup = MemoryDeduplicationStore::new();
    let segment = Uuid::new_v4();
    let script = Arc::new(Script::one_key(&[Step::Count; LENGTH], LENGTH));
    let first = tracker(LENGTH);
    let ([queue, ..], ids) = events(&script, &first).await?;
    let ids: Arc<[Uuid]> = Arc::from(ids);

    // No call commits, so every record publishes at the end of an attempt.
    let tally = Tally::default();
    let publisher = Publisher {
        plan: Plan {
            at: LENGTH,
            commit: Commit::Whole,
            heals: 1,
            crash: false,
            overflows: false,
        },
        writes: true,
        reschedule: false,
        ids: ids.clone(),
        shapes: Arc::from([]),
        dedup: dedup.clone(),
        tally: tally.clone(),
    };
    let handler = retry(filter(publisher, dedup.clone()))?;
    let decisions = Decisions::new(&cells, tally.decisions.clone()).await?;
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown_rx = shutdown.subscribe();

    tally.broker.fail_commits(true);
    let manager = selected::owner(
        &cells,
        dedup.clone(),
        segment,
        &tally.broker,
        decisions.clone(),
    )?;
    let stop = Stop::new("test-topic".into(), 0);
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
        stop: &stop,
    };
    timeout(GUARD, drain(queue, None, &handler, services)).await?;
    let called = tally.calls.lock().clone();
    ensure!(
        called == [0],
        "the first owner made the calls {called:?}, so a later message ran before the abandoned \
         one"
    );
    ensure!(stop.is_set(), "the lost writer did not stop the partition");
    ensure!(
        first.watermark().is_none(),
        "the stopped partition committed an offset"
    );
    timeout(GUARD, first.wait_for_stall_state(true)).await??;
    ensure!(
        decisions.saved().await?.is_some(),
        "the segment row lost the decision"
    );

    tally.broker.fail_commits(false);
    let broker = tally.broker.restarted();
    broker.expire();
    let next = selected::owner(&cells, dedup.clone(), segment, &broker, decisions.clone())?;
    let stop = Stop::new("test-topic".into(), 0);
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &next,
        stop: &stop,
    };
    resume(&script, &ids, &dedup, &handler, services).await?;
    let called = tally.calls.lock().clone();
    ensure!(called == [0, 1, 2], "the handler calls are {called:?}");
    tally.check(LENGTH, |_| (1, 1), |index| ids[index])?;
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

/// Delivers every message of `script` again to the owner of `services`, one
/// at a time, as after a crash before any offset commit. The owner commits no
/// offset before its first dispatch. After message `index`, its source
/// position is exactly `index`, and `dedup` holds the ids of every message up
/// to `index`. So an offset commits only after the dedup record of its
/// message, and the last offset commits after the last message settled.
pub(super) async fn resume<T, M>(
    script: &Arc<Script>,
    ids: &[Uuid],
    dedup: &MemoryDeduplicationStore,
    handler: &T,
    services: Services<'_, Adapter, M>,
) -> Result<()>
where
    T: RunHandler<Payload = Value> + EventHandler<Payload = Value>,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
{
    let total = script.messages.len();
    let source = tracker(total);
    let ([queue, ..], _ids) = events(script, &source).await?;
    ensure!(
        source.watermark().is_none(),
        "the next owner committed an offset before it dispatched"
    );
    for (index, event) in queue.into_iter().enumerate() {
        drain(VecDeque::from([event]), None, handler, services).await;
        // The tracker commits on its own task, so let it run.
        let position = Some(i64::try_from(index)?);
        for _ in 0_u8..100 {
            if source.watermark() >= position {
                break;
            }
            yield_now().await;
        }
        ensure!(
            source.watermark() == position,
            "after message {index}, the next owner is at {:?}",
            source.watermark()
        );
        for (earlier, id) in ids.iter().enumerate().take(index + 1) {
            ensure!(
                dedup.exists(*id).await?,
                "the next owner committed offset {index} before the dedup record of message \
                 {earlier}"
            );
        }
    }
    ensure!(
        source.shutdown().await == Some(i64::try_from(total)? - 1),
        "the next owner left an offset uncommitted"
    );
    Ok(())
}
