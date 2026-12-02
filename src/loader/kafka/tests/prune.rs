//! The cancelled loads in the poll thread: the prune and the admission.

use super::request::handle_request;
use super::worker::prune_cancelled;
use super::*;
use std::collections::BTreeSet;

/// One waiting load: its partition, its offset, and whether its caller
/// cancelled it. Small ranges make loads share partitions and offsets.
type Load = (u8, u8, bool);

/// A prune drops exactly the cancelled loads and returns their permits. It
/// keeps each other load. It removes and unassigns exactly the partitions
/// whose loads were all cancelled, and it keeps no offset without a load.
#[test]
fn a_prune_drops_exactly_the_cancelled_loads() {
    fn property(loads: Vec<Load>) -> bool {
        let topic = Topic::from("prune");
        let semaphore = Arc::new(Semaphore::new(loads.len()));
        let mut active = ActiveRequests::<()>::default();
        let mut receivers = Vec::with_capacity(loads.len());
        let mut cancelled = 0;
        let mut live_partitions = BTreeSet::new();
        let mut all_partitions = BTreeSet::new();

        for (partition, offset, cancel) in loads {
            let partition = i32::from(partition % 3);
            let (tx, rx) = oneshot::channel();
            let Ok(permit) = semaphore.clone().try_acquire_owned() else {
                return false;
            };
            all_partitions.insert(partition);
            if cancel {
                cancelled += 1;
            } else {
                live_partitions.insert(partition);
                receivers.push(rx);
            }
            active
                .entry((topic, partition))
                .or_default()
                .offsets
                .entry(i64::from(offset % 4))
                .or_default()
                .push(Waiter { tx, permit });
        }

        let mut unassigned = BTreeSet::new();
        prune_cancelled(&mut active, |_, partition| {
            unassigned.insert(partition);
        });

        let kept = active
            .values()
            .flat_map(|state| state.offsets.values())
            .flatten()
            .count();
        let kept_partitions: BTreeSet<_> = active.keys().map(|&(_, partition)| partition).collect();
        let no_empty_offset = active
            .values()
            .all(|state| state.offsets.values().all(|waiters| !waiters.is_empty()));
        semaphore.available_permits() == cancelled
            && kept == receivers.len()
            && kept_partitions == live_partitions
            && unassigned == &all_partitions - &live_partitions
            && no_empty_offset
    }
    QuickCheck::new().quickcheck(property as fn(Vec<Load>) -> bool);
}

/// The poll thread drops a request whose caller already cancelled it. It
/// assigns no partition, and the permit returns.
#[test]
fn a_cancelled_request_is_not_admitted() -> color_eyre::Result<()> {
    let consumer: BaseConsumer<LogContext> =
        client_config(&loader_config(), "admission").create_with_context(LogContext)?;
    let semaphore = Arc::new(Semaphore::new(1));
    let (tx, rx) = oneshot::channel();
    drop(rx);
    let waiter = Waiter {
        tx,
        permit: semaphore.clone().try_acquire_owned()?,
    };
    let mut active = ActiveRequests::<()>::default();

    handle_request(
        Request {
            topic: Topic::from("admission"),
            partition: 0,
            offset: 0,
            waiter,
        },
        &mut active,
        &consumer,
    );

    assert!(active.is_empty());
    assert_eq!(consumer.assignment()?.count(), 0);
    assert_eq!(semaphore.available_permits(), 1);
    Ok(())
}
