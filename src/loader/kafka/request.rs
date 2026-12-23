use super::{
    ActiveRequests, BTreeMap, BaseConsumer, Consumer, Duration, KafkaLoaderError, KafkaResult,
    LogContext, Offset, Partition, PartitionState, Request, Timeout, Topic, TopicPartitionList,
    debug, warn,
};
use std::collections::hash_map::Entry;

/// Adds one load to the waiters of its partition.
///
/// The first load of a partition assigns the partition at the load's offset.
/// An assignment positions the consumer as a seek does, so the offset becomes
/// the partition's `pending_seek` and no second seek follows.
pub(super) fn handle_request<P>(
    request: Request<P>,
    active: &mut ActiveRequests<P>,
    consumer: &BaseConsumer<LogContext>,
) {
    let Request {
        topic,
        partition,
        offset,
        waiter,
    } = request;

    // The drop of a cancelled load returns its permit before any assignment.
    if waiter.is_cancelled() {
        return;
    }

    let state = match active.entry((topic, partition)) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => {
            if let Err(error) = assign_partition(consumer, topic, partition, offset) {
                // The caller logs the error it receives.
                waiter.fail(KafkaLoaderError::Kafka(error));
                return;
            }
            entry.insert(PartitionState {
                offsets: BTreeMap::new(),
                pending_seek: Some(offset),
            })
        }
    };

    let waiters = state.offsets.entry(offset).or_default();
    waiters.push(waiter);
    debug!(
        topic = %topic,
        partition = partition,
        offset = offset,
        waiters = waiters.len(),
        "Queued a message load"
    );
}

/// Seek when a sequential read costs more than a seek or cannot reach the
/// target. Let a pending seek finish unless an earlier request arrives.
/// A repeated seek can prevent Kafka from reaching the new log start.
///
/// After a failed seek, retry before the next poll. A poll at an unknown
/// position can report a false gap.
pub(super) fn seek_to_first_active_offset<P>(
    active: &mut ActiveRequests<P>,
    consumer: &BaseConsumer<LogContext>,
    discard_threshold: i64,
    seek_timeout: Duration,
) -> KafkaResult<()> {
    if active.is_empty() {
        return Ok(());
    }

    let mut seek_list = TopicPartitionList::new();

    // One call retrieves positions for all assigned partitions from local
    // librdkafka state — no network round-trip.
    let positions = consumer.position()?;

    for ((topic, partition), state) in active.iter() {
        let Some((&min_offset, _)) = state.offsets.first_key_value() else {
            continue;
        };

        // Skip if we already have a seek in flight that will land at or before
        // min_offset. If a new lower-offset request arrived after the seek was
        // dispatched, min_offset < pending_seek and we must re-seek.
        if state.pending_seek.is_some_and(|s| s <= min_offset) {
            continue;
        }

        let current_position = positions
            .find_partition(topic.as_ref(), *partition)
            .and_then(|elem| match elem.offset() {
                rdkafka::Offset::Offset(offset) => Some(offset),
                _ => None,
            });

        // Avoid expensive seeks when close enough to read sequentially.
        // Seek (~10-100ms) vs sequential read of N messages (~1-10ms):
        // - Don't seek: within threshold and before target (sequential read
        //   cheaper)
        // - Seek: past target (backward), too far behind
        // - Seek: unknown position (Invalid). position() returns Invalid after
        //   incremental_assign() until the first message arrives.
        //   assign_partition records the assigned offset as pending_seek, so
        //   this case occurs only when a lower-offset request arrives before
        //   that message.
        let should_seek = match current_position {
            None => true,
            Some(position) => {
                let past_target = position > min_offset;
                let too_far_behind = position + discard_threshold < min_offset;
                past_target || too_far_behind
            }
        };

        debug!(
            topic = %AsRef::<str>::as_ref(topic),
            partition = partition,
            min_offset = min_offset,
            current_position = ?current_position,
            should_seek = should_seek,
            "Evaluating seek decision for partition"
        );

        if should_seek {
            debug!(
                topic = %AsRef::<str>::as_ref(topic),
                partition = partition,
                target_offset = min_offset,
                "Adding partition to seek list"
            );
            seek_list.add_partition_offset(
                topic.as_ref(),
                *partition,
                rdkafka::Offset::Offset(min_offset),
            )?;
        }
    }

    if seek_list.count() == 0 {
        return Ok(());
    }

    debug!(
        partition_count = seek_list.count(),
        "Executing seek operation"
    );
    let result = consumer.seek_partitions(seek_list, Timeout::After(seek_timeout))?;

    // Set pending_seek for each partition that succeeded before checking for
    // errors. This way, if partition A succeeds and partition B fails, A's flag
    // is correctly set before we return the error.
    for elem in result.elements() {
        if let Err(e) = elem.error() {
            warn!(
                topic = elem.topic(),
                partition = elem.partition(),
                offset = ?elem.offset(),
                "Seek failed for partition: {e:#}"
            );
            return Err(e);
        }
        debug!(
            topic = elem.topic(),
            partition = elem.partition(),
            offset = ?elem.offset(),
            "Seek succeeded for partition"
        );
        if let rdkafka::Offset::Offset(sought_offset) = elem.offset() {
            let key = (Topic::from(elem.topic()), elem.partition());
            if let Some(state) = active.get_mut(&key) {
                state.pending_seek = Some(sought_offset);
            }
        }
    }

    Ok(())
}

/// Assign the partition at the requested offset. Kafka resets to the log
/// start if retention has removed that offset.
pub(super) fn assign_partition(
    consumer: &BaseConsumer<LogContext>,
    topic: Topic,
    partition: Partition,
    offset: Offset,
) -> KafkaResult<()> {
    let mut to_assign = TopicPartitionList::new();
    to_assign.add_partition_offset(topic.as_ref(), partition, rdkafka::Offset::Offset(offset))?;
    consumer.incremental_assign(&to_assign)?;

    debug!(
        topic = %topic,
        partition = partition,
        offset = offset,
        "Assigned partition"
    );

    Ok(())
}

/// Unassigns a partition from the consumer.
///
/// The caller removes a partition when it needs no more records from it. This
/// keeps assignments only for partitions with active reads.
pub(super) fn unassign_partition(
    consumer: &BaseConsumer<LogContext>,
    topic: Topic,
    partition: Partition,
) -> KafkaResult<()> {
    let mut to_unassign = TopicPartitionList::new();
    to_unassign.add_partition(topic.as_ref(), partition);
    consumer.incremental_unassign(&to_unassign)?;
    debug!(
        topic = %topic,
        partition = partition,
        "Unassigned partition"
    );
    Ok(())
}
