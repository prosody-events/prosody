use super::request::{handle_request, seek_to_first_active_offset, unassign_partition};
use super::{
    ActiveRequests, Arc, BTreeMap, BaseConsumer, BorrowedMessage, ClientConfig, Codec, Duration,
    HashMap, Heartbeat, HeartbeatRegistry, KafkaError, KafkaLoaderError, LoaderConfiguration,
    LogContext, Message, Offset, Partition, RecordMeta, Request, Responses, Span, SpanRelation,
    TextMapCompositePropagator, Timeout, Topic, debug, decode_record, error, new_propagator,
    related_span, warn,
};
use crate::kafka::log_error;
use crate::subsystem::SubsystemName;
use std::iter::once;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError, sync_channel};
use std::thread;

/// The poll thread that every clone of one loader shares.
///
/// Invariant: at most one poll thread of a loader holds a Kafka consumer.
/// `requests` holds the only sender of the queue of the last thread, so that
/// thread runs until the last loader handle drops. A load starts a new thread
/// only when no queue exists or the thread failed to create its consumer. The
/// lock on this state never covers the creation of the consumer.
pub(super) struct Lifecycle<C: Codec> {
    pub(super) client: ClientConfig,
    pub(super) config: LoaderConfiguration,
    pub(super) heartbeats: HeartbeatRegistry,
    /// Each queued request holds a permit, and the queue has a slot for each
    /// permit. So the queue is never full.
    pub(super) requests: Option<SyncSender<Request<C::Payload>>>,
}

impl<C: Codec> Lifecycle<C>
where
    C::Payload: Clone,
{
    /// Sends `request` to the poll thread. Starts a thread when none runs.
    pub(super) fn load(&mut self, request: Request<C::Payload>) -> Result<(), KafkaLoaderError> {
        let request = match &self.requests {
            Some(requests) => match requests.try_send(request) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(_)) => return Err(KafkaLoaderError::CapacityExhausted),
                Err(TrySendError::Disconnected(request)) => request,
            },
            None => request,
        };

        let (requests, queue) = sync_channel(self.config.max_permits);
        let (client, config) = (self.client.clone(), self.config.clone());
        let heartbeats = self.heartbeats.clone();
        // Do not use `spawn_blocking`: a runtime drop waits for each blocking task.
        thread::Builder::new()
            .name("prosody-loader".to_owned())
            .spawn(move || match client.create_with_context(LogContext) {
                Ok(consumer) => {
                    let heartbeat = heartbeats.register("kafka loader");
                    poll_loop::<C>(request, &queue, &consumer, &config, &heartbeat);
                    // A live heartbeat shows each thread that holds a consumer.
                    drop(consumer);
                }
                Err(error) => {
                    let error = KafkaLoaderError::ConsumerCreation(error);
                    for request in once(request).chain(queue.try_iter()) {
                        request.waiter.fail(error.clone());
                    }
                }
            })
            .map_err(|error| KafkaLoaderError::Thread(Arc::new(error)))?;
        self.requests = Some(requests);
        Ok(())
    }
}

/// Serves `first` and then each queued request until every sender of
/// `requests` drops. The loop uses no Tokio resource, so a Tokio runtime can
/// drop while it runs.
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

        // Drain all pending requests. Wait only for the first.
        let mut wait = request_wait(&active, heartbeat);
        loop {
            match requests.recv_timeout(wait) {
                Ok(request) => handle_request(request, &mut active, consumer),
                Err(RecvTimeoutError::Timeout) => break,
                Err(RecvTimeoutError::Disconnected) => {
                    debug!("Message loader poll loop shutting down");
                    return;
                }
            }
            wait = Duration::ZERO;
        }
        prune(&mut active, consumer);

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
            config.responder.as_ref(),
        );
    }
}

/// Returns how long the poll loop waits for a request. An idle loop waits one
/// heartbeat interval, so it beats before a stall. A busy loop polls Kafka.
pub(super) fn request_wait<P>(active: &ActiveRequests<P>, heartbeat: &Heartbeat) -> Duration {
    if active.is_empty() {
        heartbeat.interval()
    } else {
        Duration::ZERO
    }
}

/// Drops each load whose caller cancelled it, so its permit returns. Then
/// unassigns and removes each partition for which no load waits.
///
/// Invariant: `active` holds each partition that the consumer holds. So a
/// partition whose unassign fails stays, and the next pass tries again.
pub(super) fn prune<P>(active: &mut ActiveRequests<P>, consumer: &BaseConsumer<LogContext>) {
    active.retain(|&(topic, partition), state| {
        state.offsets.retain(|_, waiters| {
            waiters.retain(|waiter| !waiter.is_cancelled());
            !waiters.is_empty()
        });
        !state.offsets.is_empty()
            || unassign_partition(consumer, topic, partition)
                .inspect_err(|error| {
                    warn!(topic = %topic, partition = partition, error = %format_args!("{error:#}"),
                        "Failed to unassign a partition without loads. The next pass tries again");
                })
                .is_err()
    });
}

/// Processes a poll result and fulfills any matching active requests.
///
/// Performs lazy validation to detect deleted offsets by comparing requested
/// offsets against the received offset. Decodes the message once and answers
/// each waiting load.
fn process_poll_result<C: Codec>(
    result: Result<BorrowedMessage, KafkaError>,
    propagator: &TextMapCompositePropagator,
    codec: &mut C,
    active: &mut ActiveRequests<C::Payload>,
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
            let _ = waiter.tx.send(Ok((decoded.clone(), waiter.permit)));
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
