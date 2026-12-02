use super::request::{handle_request, seek_to_first_active_offset, unassign_partition};
use super::{
    ActiveRequests, BTreeMap, BaseConsumer, BorrowedMessage, Codec, Duration, HashMap, Heartbeat,
    KafkaError, KafkaLoaderError, LoaderConfiguration, LogContext, Message, Offset, Partition,
    Receiver, RecordMeta, Request, Responses, Span, SpanRelation, TextMapCompositePropagator,
    Timeout, Topic, debug, decode_record, error, new_propagator, related_span, warn,
};
use crate::kafka::log_error;
use crate::subsystem::SubsystemName;
use std::sync::mpsc::RecvTimeoutError;

/// Serves `first` and then each request in `requests`, until every sender of
/// `requests` drops. The last loader handle holds the last sender.
///
/// Each pass takes the queued requests first. When the queue reports that
/// its senders dropped, the loop returns before any further librdkafka call.
/// The loader can no longer send a load then, and each queued load was
/// cancelled.
///
/// The loop runs on its own thread and uses no Tokio resource. So a Tokio
/// runtime can shut down at any time without a wait for this loop and without
/// a wake into a stopped timer driver.
pub(super) fn poll_loop<C: Codec>(
    first: Request<C::Payload>,
    requests: &Receiver<Request<C::Payload>>,
    consumer: &BaseConsumer<LogContext>,
    config: &LoaderConfiguration,
    heartbeat: &Heartbeat,
) where
    C::Payload: Clone,
{
    let mut active: ActiveRequests<C::Payload> = HashMap::default();
    let propagator = new_propagator();
    let mut codec = C::default();

    debug!("Message loader poll loop started");
    handle_request(first, &mut active, consumer);

    loop {
        heartbeat.beat();
        if !take_requests(requests, &mut active, consumer, heartbeat) {
            break;
        }
        prune_cancelled(&mut active, |topic, partition| {
            release(consumer, topic, partition)
        });

        if active.is_empty() {
            continue;
        }

        debug!(
            active_partitions = active.len(),
            total_pending_offsets = active.values().map(|s| s.offsets.len()).sum::<usize>(),
            "Poll loop iteration with active requests"
        );

        // Seek partitions that need it. Per-partition pending_seek flags prevent
        // re-seeking a partition before the broker's auto-reset delivers the LSO
        // message. Partitions with pending_seek are skipped inside the function.
        if let Err(error) = seek_to_first_active_offset(
            &mut active,
            consumer,
            config.discard_threshold,
            config.seek_timeout,
        ) {
            warn!("Seek failed, retrying next iteration: {error:#}");
            // Do NOT fall through to poll(). If the seek failed, the
            // consumer's position is unknown — polling and running
            // split_off with an untrustworthy position would
            // misclassify pending offsets as deleted, which is data
            // corruption. Skip this iteration and retry the seek next
            // time around. The seek timeout is the backoff, so this does
            // not spin.
            continue;
        }

        let Some(result) = consumer.poll(Timeout::After(config.poll_interval)) else {
            debug!("Poll returned no message");
            continue;
        };

        process_poll_result::<C>(
            result,
            &propagator,
            &mut codec,
            &mut active,
            consumer,
            config.responder.as_ref(),
        );
    }
    debug!("Message loader poll loop ended because no loader handle remains");
}

/// Takes each queued request into `active`. Waits only for the first, for the
/// time that [`request_wait`] returns.
///
/// Returns `false` when every sender dropped and the queue is empty.
fn take_requests<P>(
    requests: &Receiver<Request<P>>,
    active: &mut ActiveRequests<P>,
    consumer: &BaseConsumer<LogContext>,
    heartbeat: &Heartbeat,
) -> bool {
    let mut wait = request_wait(active, heartbeat);
    loop {
        match requests.recv_timeout(wait) {
            Ok(request) => handle_request(request, active, consumer),
            Err(RecvTimeoutError::Timeout) => return true,
            Err(RecvTimeoutError::Disconnected) => return false,
        }
        wait = Duration::ZERO;
    }
}

/// Returns how long the poll loop waits for its first request on one pass.
///
/// An idle loop waits one heartbeat interval, so it beats again before its
/// heartbeat stalls. A loop with active requests does not wait, because it
/// must poll Kafka.
pub(super) fn request_wait<P>(active: &ActiveRequests<P>, heartbeat: &Heartbeat) -> Duration {
    if active.is_empty() {
        heartbeat.interval()
    } else {
        Duration::ZERO
    }
}

/// Drops each waiting load that its caller cancelled, so its permit returns.
/// Then passes each partition for which no load waits to `unassign`, and
/// removes it when `unassign` returns `true`.
///
/// The poll loop calls it on each pass, so a cancelled load returns its permit
/// within one pass. A pass can block in a seek for up to the seek timeout.
/// Without the prune, an offset that never arrives keeps the permit of each
/// cancelled load for it while the poll thread runs.
pub(super) fn prune_cancelled<P>(
    active: &mut ActiveRequests<P>,
    mut unassign: impl FnMut(Topic, Partition) -> bool,
) {
    active.retain(|&(topic, partition), state| {
        state.offsets.retain(|_, waiters| {
            waiters.retain(|waiter| !waiter.is_cancelled());
            !waiters.is_empty()
        });
        !state.offsets.is_empty() || !unassign(topic, partition)
    });
}

/// Unassigns a partition for which no load waits. Returns whether the
/// unassign succeeded.
///
/// Invariant: `active` holds each partition that the consumer holds. So the
/// caller removes the partition from `active` only after a successful
/// unassign. Then the next pass tries a failed unassign again, and
/// [`handle_request`] does not assign the partition a second time.
fn release(consumer: &BaseConsumer<LogContext>, topic: Topic, partition: Partition) -> bool {
    match unassign_partition(consumer, topic, partition) {
        Ok(()) => true,
        Err(error) => {
            warn!(topic = %topic, partition = partition, error = %format_args!("{error:#}"),
                "Failed to unassign a partition without loads. The next pass tries again");
            false
        }
    }
}

/// Processes a poll result and fulfills any matching active requests.
///
/// Performs lazy validation to detect deleted offsets by comparing requested
/// offsets against the received offset. Decodes the message once and answers
/// each waiting load. Unassigns the partition if all requests are fulfilled.
fn process_poll_result<C: Codec>(
    result: Result<BorrowedMessage, KafkaError>,
    propagator: &TextMapCompositePropagator,
    codec: &mut C,
    active: &mut ActiveRequests<C::Payload>,
    consumer: &BaseConsumer<LogContext>,
    responder: Option<&SubsystemName>,
) where
    C::Payload: Clone,
{
    let mut message = match result {
        Ok(message) => message,
        Err(error) => {
            log_error(&error, "message loader poll failed");
            return;
        }
    };

    let msg_topic = Topic::from(message.topic());
    let msg_partition = message.partition();
    let msg_offset = message.offset();

    debug!(topic = %msg_topic, partition = msg_partition, offset = msg_offset, "Polled message");

    let Some(state) = active.get_mut(&(msg_topic, msg_partition)) else {
        debug!(topic = %msg_topic, partition = msg_partition, offset = msg_offset,
            "Received message for partition with no active requests");
        return;
    };

    // LAZY VALIDATION: Detect deleted offsets (LSO moved forward).
    //
    // `pending_seek` records the offset we sought to when the seek was
    // dispatched. Requests that arrived in the channel AFTER the seek was
    // issued have offsets below `pending_seek` and are NOT deleted — they
    // just arrived late and need a fresh seek. Only offsets in the range
    // `[pending_seek, msg_offset)` were genuinely skipped by the broker
    // (i.e., deleted via retention/compaction).
    //
    // When `pending_seek` is None (sequential read, no seek was issued), fall
    // back to the current minimum offset as the split boundary — the original
    // behaviour before this fix was introduced.
    let split_start = state
        .pending_seek
        .take()
        .unwrap_or_else(|| state.offsets.keys().next().copied().unwrap_or(msg_offset));

    // Split out entries that were present at seek time: [split_start..)
    // Entries in [0..split_start) are late arrivals; they stay in state.offsets.
    let working_set = state.offsets.split_off(&split_start);

    // Within the seek-time entries, partition into deleted and future:
    //   deleted  = [split_start..msg_offset)
    //   remaining = [msg_offset..)
    let mut deleted_offsets = working_set;
    let remaining = deleted_offsets.split_off(&msg_offset);

    // Merge future entries back so they aren't lost.
    state.offsets.extend(remaining);

    notify_deleted_offsets(deleted_offsets, msg_topic, msg_partition, msg_offset);

    let Some(senders) = state.offsets.remove(&msg_offset) else {
        debug!(topic = %msg_topic, partition = msg_partition, offset = msg_offset,
            "Discarding intermediate message (not requested)");
        cleanup_if_empty(active, consumer, msg_topic, msg_partition);
        return;
    };

    fulfill_requests::<C>(
        senders,
        &mut message,
        propagator,
        codec,
        msg_topic,
        responder,
    );

    cleanup_if_empty(active, consumer, msg_topic, msg_partition);
}

/// Fails the loads of deleted offsets and logs warnings.
fn notify_deleted_offsets<P>(
    deleted_offsets: BTreeMap<Offset, Responses<P>>,
    topic: Topic,
    partition: Partition,
    next_offset: Offset,
) {
    for (requested_offset, senders) in deleted_offsets {
        warn!(
            topic = %topic,
            partition = partition,
            requested_offset = requested_offset,
            next_offset = next_offset,
            affected_requests = senders.len(),
            "Message offset no longer exists (deleted by retention or compaction)"
        );
        let error = KafkaLoaderError::OffsetDeleted {
            topic,
            partition,
            requested_offset,
            next_offset,
        };
        for waiter in senders {
            waiter.fail(error.clone());
        }
    }
}

/// Decodes and fulfills requests for a specific offset.
fn fulfill_requests<C: Codec>(
    senders: Responses<C::Payload>,
    message: &mut BorrowedMessage<'_>,
    propagator: &TextMapCompositePropagator,
    codec: &mut C,
    topic: Topic,
    responder: Option<&SubsystemName>,
) where
    C::Payload: Clone,
{
    // Read before the `&mut` borrow the decode takes; the caller already
    // matched this message to these loads by both coordinates.
    let partition = message.partition();
    let offset = message.offset();

    let request_count = senders.len();
    debug!(topic = %topic, partition = partition, offset = offset, request_count = request_count,
        "Fulfilling active requests for message");

    let decoded_message = decode_record(message, propagator, codec, &responder);

    if let Some(decoded) = decoded_message {
        debug!(topic = %topic, partition = partition, offset = offset, request_count = request_count,
            "Message loaded successfully");
        for waiter in senders {
            waiter.fulfill(decoded.clone());
        }
    } else {
        error!(topic = %topic, partition = partition, offset = offset,
            "Failed to decode message");
        let error = KafkaLoaderError::DecodeError(topic, partition, offset);
        for waiter in senders {
            waiter.fail(error.clone());
        }
    }
}

/// Unassigns the partition and removes it from `active` when no load waits
/// for it. Keeps it when the unassign fails, as [`release`] states.
pub(super) fn cleanup_if_empty<P>(
    active: &mut ActiveRequests<P>,
    consumer: &BaseConsumer<LogContext>,
    topic: Topic,
    partition: Partition,
) {
    let key = (topic, partition);
    if active.get(&key).is_some_and(|s| s.offsets.is_empty()) && release(consumer, topic, partition)
    {
        active.remove(&key);
    }
}

/// Creates a load span with the decoded record's upstream context.
///
/// The span lifecycle does not depend on cache eviction.
pub(super) fn create_load_span(meta: RecordMeta<'_>, cached: bool, relation: SpanRelation) -> Span {
    related_span!(
        relation,
        meta.parent_context.clone(),
        "load",
        messaging.system = "kafka",
        partition = meta.partition,
        offset = meta.offset,
        topic = %meta.topic,
        key = %meta.key,
        cached = cached,
    )
}
