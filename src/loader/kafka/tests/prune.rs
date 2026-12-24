//! The cancelled loads in the poll thread: their admission and their prune.
//! These tests need no broker, because an assignment is local.

use super::request::handle_request;
use super::worker::prune;
use super::*;
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::collections::BTreeSet;

/// One load: its partition, its offset, and when its caller cancels it:
/// never, before its admission, or after it. Small ranges make loads share
/// partitions and offsets.
type Load = (u8, u8, u8);

/// The poll thread admits no load that its caller already cancelled. A prune
/// drops exactly the cancelled loads, so their permits return, and keeps no
/// offset without a load. It unassigns each partition without a load, but it
/// keeps such a partition while its unassign fails.
#[quickcheck]
fn a_prune_drops_exactly_the_cancelled_loads(
    loads: Vec<Load>,
    all_cancelled: u8,
    failing: u8,
) -> Result<bool> {
    let consumer: BaseConsumer<LogContext> =
        client_config(&loader_config()?, "prune").create_with_context(LogContext)?;
    let topic = Topic::from("prune");
    let partitions = |active: &ActiveRequests<()>| -> BTreeSet<Partition> {
        active.keys().map(|&(_, partition)| partition).collect()
    };
    let total = loads.len();
    let semaphore = Arc::new(Semaphore::new(total));
    let mut active = ActiveRequests::<()>::default();
    let (mut live, mut cancel_later) = (Vec::new(), Vec::new());
    let (mut admitted, mut live_partitions) = (BTreeSet::new(), BTreeSet::new());

    for (partition, offset, when) in loads {
        let partition = i32::from(partition % 3);
        // Each load on a partition in `all_cancelled` is cancelled.
        let when = if all_cancelled & (1 << partition) == 0 {
            when % 3
        } else {
            1 + when % 2
        };
        let (tx, rx) = oneshot::channel();
        match when {
            0 => {
                live_partitions.insert(partition);
                live.push(rx);
            }
            1 => drop(rx),
            _ => cancel_later.push(rx),
        }
        if when != 1 {
            admitted.insert(partition);
        }
        let request = Request {
            topic,
            partition,
            offset: i64::from(offset % 4),
            waiter: Waiter::Load {
                tx,
                permit: semaphore.clone().try_acquire_owned()?,
            },
        };
        handle_request(request, &mut active, &consumer);
    }
    let admission = partitions(&active) == admitted
        && consumer.assignment()?.count() == admitted.len()
        && semaphore.available_permits() + live.len() + cancel_later.len() == total;
    drop(cancel_later);

    // The unassign of a partition that the consumer does not hold fails.
    let emptied = &admitted - &live_partitions;
    let failed: BTreeSet<_> = emptied
        .into_iter()
        .filter(|p| failing & (1 << p) != 0)
        .collect();
    let mut unassign = TopicPartitionList::new();
    for &partition in &failed {
        unassign.add_partition(topic.as_ref(), partition);
    }
    consumer.incremental_unassign(&unassign)?;

    prune(&mut active, &consumer);
    let kept = || active.values().flat_map(|state| state.offsets.values());
    Ok(admission
        && semaphore.available_permits() + live.len() == total
        && kept().all(|waiters| !waiters.is_empty())
        && kept().flatten().count() == live.len()
        && partitions(&active) == &live_partitions | &failed
        && consumer.assignment()?.count() == live_partitions.len())
}
