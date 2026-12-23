use super::request::{handle_request, seek_to_first_active_offset, unassign_partition};
use super::{
    ActiveRequests, Arc, BaseConsumer, BorrowedMessage, ClientConfig, Codec, Consumer, Duration,
    HeartbeatRegistry, KafkaError, KafkaLoaderError, LoaderConfiguration, LogContext, Message,
    Offset, Partition, PartitionState, Request, Responses, TextMapCompositePropagator, Timeout,
    Topic, Waiter, decode_record, new_propagator, outcome, warn,
};
use crate::heartbeat::Heartbeat;
use crate::kafka::{is_connection_failure, log_error};
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::{Offset as KafkaOffset, TopicPartitionList};
use std::iter::once;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError, sync_channel};
use std::thread;
use std::time::Instant;

/// How long one poll waits for a message. A new request waits at most this
/// long for the poll thread, which wakes this often only while loads wait.
const POLL_TIMEOUT: Duration = Duration::from_millis(5);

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
    /// The queue reserves one slot per ordinary permit and one for each
    /// partition that a recovery proof can read concurrently.
    pub(super) requests: Option<SyncSender<Request<C::Payload>>>,
}

impl<C: Codec> Lifecycle<C> {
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

        let (requests, queue) = sync_channel(self.config.max_permits + outcome::REQUESTS);
        let (client, config) = (self.client.clone(), self.config.clone());
        let heartbeats = self.heartbeats.clone();
        // Do not use `spawn_blocking`: a runtime drop waits for each blocking task.
        thread::Builder::new()
            .name("prosody-loader".to_owned())
            .spawn(move || match client.create_with_context(LogContext) {
                Ok(consumer) => {
                    let heartbeat = heartbeats.register("kafka loader");
                    poll_loop::<C>(request, &queue, &consumer, client, &config, &heartbeat);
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

/// All offset requests use the same assignment, seek and poll code.
/// Kafka fixes isolation at client creation. Only a recovery check needs
/// the committed view. It never supplies a payload to the application.
fn poll_loop<C: Codec>(
    first: Request<C::Payload>,
    requests: &Receiver<Request<C::Payload>>,
    consumer: &BaseConsumer<LogContext>,
    mut client: ClientConfig,
    config: &LoaderConfiguration,
    heartbeat: &Heartbeat,
) {
    let mut active = ActiveRequests::default();
    let mut checks = ActiveRequests::default();
    let mut committed = None;
    let propagator = new_propagator();
    let mut codec = C::default();
    let mut first = Some(first);
    let mut idle = false;
    let mut checked = Instant::now();

    loop {
        heartbeat.beat();
        let mut wait = request_wait(idle, !active.is_empty() || !checks.is_empty(), heartbeat);
        loop {
            let request = match first.take().map_or_else(|| requests.recv_timeout(wait), Ok) {
                Ok(request) => request,
                Err(RecvTimeoutError::Timeout) => break,
                Err(RecvTimeoutError::Disconnected) => return,
            };
            wait = Duration::ZERO;
            if matches!(&request.waiter, Waiter::Inspect(check) if check.visible()) {
                if committed.is_none() {
                    client.set("isolation.level", "read_committed");
                    match client.create_with_context(LogContext) {
                        Ok(view) => committed = Some(view),
                        Err(error) => {
                            request
                                .waiter
                                .fail(KafkaLoaderError::ConsumerCreation(error));
                            continue;
                        }
                    }
                }
                if let Some(view) = &committed {
                    handle_request(request, &mut checks, view);
                }
            } else {
                handle_request(request, &mut active, consumer);
            }
        }

        // Wait only when neither view has data. An open transaction must
        // not add a poll timeout to each ordinary load.
        let both = !active.is_empty() && !checks.is_empty();
        let timeout = if both { Duration::ZERO } else { POLL_TIMEOUT };
        let check_start = checked.elapsed() >= Duration::from_secs(1);
        if check_start {
            checked = Instant::now();
        }
        let mut read = |requests: &mut ActiveRequests<_>, client: &BaseConsumer<_>| {
            poll(
                requests,
                client,
                config,
                &propagator,
                &mut codec,
                timeout,
                check_start,
            )
        };
        let mut busy = read(&mut active, consumer);
        if let Some(view) = &committed {
            busy |= read(&mut checks, view);
        }
        idle = !busy && (both || (active.is_empty() && checks.is_empty()));
    }
}

fn poll<C: Codec>(
    active: &mut ActiveRequests<C::Payload>,
    consumer: &BaseConsumer<LogContext>,
    config: &LoaderConfiguration,
    propagator: &TextMapCompositePropagator,
    codec: &mut C,
    timeout: Duration,
    check_start: bool,
) -> bool {
    let inspecting = prune(active, consumer);
    if active.is_empty() {
        return false;
    }
    // Never infer a gap after a failed seek.
    if let Err(error) = seek_to_first_active_offset(
        active,
        consumer,
        config.discard_threshold,
        config.seek_timeout,
    ) {
        warn!(%error, "The loader will retry the seek");
        return false;
    }

    let received = match consumer.poll(Timeout::After(timeout)) {
        Some(Ok(mut message)) => {
            let key = (Topic::from(message.topic()), message.partition());
            if let Some(state) = active.get_mut(&key) {
                deliver::<C>(
                    state,
                    key,
                    message.offset(),
                    Some(&mut message),
                    propagator,
                    codec,
                );
            }
            true
        }
        Some(Err(error)) => {
            poll_failed(active, &error);
            return false;
        }
        None => false,
    };

    if !inspecting {
        return received;
    }
    // A marker advances the position. If retention also removed the marker,
    // only the log start can prove loss on an idle partition.
    let positions = if check_start {
        let mut query = TopicPartitionList::with_capacity(active.len());
        for (&(topic, partition), state) in active.iter() {
            if state
                .offsets
                .values()
                .flatten()
                .any(|w| matches!(w, Waiter::Inspect(_)))
            {
                query.add_partition(topic.as_ref(), partition);
            }
        }
        if query.count() == 0 {
            return received;
        }
        query
            .set_all_offsets(KafkaOffset::Beginning)
            .and_then(|()| consumer.offsets_for_times(query, config.seek_timeout))
    } else {
        consumer.position()
    };
    if let Ok(positions) = positions.inspect_err(|e| log_error(e, "loader position check failed")) {
        for (&key, state) in active {
            if let Some(KafkaOffset::Offset(position)) = positions
                .find_partition(key.0.as_ref(), key.1)
                .filter(|p| p.error().is_ok())
                .map(|p| p.offset())
            {
                deliver::<C>(state, key, position, None, propagator, codec);
            }
        }
    }
    received
}

/// A poll error has no record coordinates. It cannot reject an ordinary load.
/// Discard incomplete evidence so recovery checks visibility again.
pub(super) fn poll_failed<P>(active: &mut ActiveRequests<P>, error: &KafkaError) {
    log_error(error, "message loader poll failed");
    if !retried(error) {
        for state in active.values_mut() {
            for waiters in state.offsets.values_mut() {
                waiters.retain(|waiter| matches!(waiter, Waiter::Load { .. }));
            }
        }
    }
}

pub(super) fn retried(error: &KafkaError) -> bool {
    is_connection_failure(error)
        || error.rdkafka_error_code() == Some(RDKafkaErrorCode::AllBrokersDown)
}

/// Drain ready records without delay. An empty poll waits at most one
/// poll interval. A loader with no requests wakes only for its heartbeat.
pub(super) fn request_wait(idle: bool, pending: bool, heartbeat: &Heartbeat) -> Duration {
    if !idle {
        Duration::ZERO
    } else if pending {
        POLL_TIMEOUT.min(heartbeat.interval())
    } else {
        heartbeat.interval()
    }
}

/// Drops each load whose caller cancelled it, so its permit returns. Then
/// unassigns and removes each partition for which no load waits.
///
/// Invariant: `active` holds each partition that the consumer holds. So a
/// partition whose unassign fails stays, and the next pass tries again.
pub(super) fn prune<P>(
    active: &mut ActiveRequests<P>,
    consumer: &BaseConsumer<LogContext>,
) -> bool {
    let mut inspecting = false;
    active.retain(|&(topic, partition), state| {
        state.offsets.retain(|_, waiters| {
            waiters.retain(|waiter| {
                inspecting |= matches!(waiter, Waiter::Inspect(_));
                !waiter.is_cancelled()
            });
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
    inspecting
}

/// A seek proves nothing about lower offsets that arrived after it.
/// Give recovery the original bytes before the codec can change them.
fn deliver<C: Codec>(
    state: &mut PartitionState<C::Payload>,
    (topic, partition): (Topic, Partition),
    position: Offset,
    mut message: Option<&mut BorrowedMessage<'_>>,
    propagator: &TextMapCompositePropagator,
    codec: &mut C,
) {
    let start = state.pending_seek.unwrap_or_default();
    if position < start {
        return;
    }
    if message.is_some() {
        state.pending_seek = None;
    }
    let mut loads = Responses::new();
    let mut cursor = start;
    while let Some((&offset, _)) = state.offsets.range(cursor..=position).next() {
        if message.is_none() && offset == position {
            break;
        }
        let Some(waiters) = state.offsets.remove(&offset) else {
            break;
        };
        for waiter in waiters {
            match waiter {
                Waiter::Inspect(check) => {
                    if let Some((next, check)) = check.advance(position, message.as_deref()) {
                        state
                            .offsets
                            .entry(next)
                            .or_default()
                            .push(Waiter::Inspect(check));
                    }
                }
                Waiter::Load { .. } if message.is_none() => {
                    state.offsets.entry(offset).or_default().push(waiter);
                }
                Waiter::Load { .. } if offset == position => loads.push(waiter),
                Waiter::Load { .. } => waiter.fail(KafkaLoaderError::OffsetDeleted {
                    topic,
                    partition,
                    requested_offset: offset,
                    next_offset: position,
                }),
            }
        }
        if offset == position {
            break;
        }
        cursor = offset + 1;
    }

    if !loads.is_empty()
        && let Some(message) = message.as_mut()
    {
        let decoded = decode_record(message, propagator, codec, None);
        for waiter in loads {
            if let Waiter::Load { tx, permit } = waiter {
                let answer = decoded
                    .clone()
                    .map(|record| (record, permit))
                    .ok_or(KafkaLoaderError::DecodeError(topic, partition, position));
                let _ = tx.send(answer);
            }
        }
    }
}
