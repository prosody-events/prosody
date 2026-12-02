//! The poll loop, driven on a thread without a loader: its wait for requests
//! and its end. These tests need no broker.

use super::worker::{poll_loop, request_wait};
use super::*;
use crate::test_util::ModelProperty;
use color_eyre::eyre::Result;
use rdkafka::topic_partition_list::TopicPartitionListElem;
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::mpsc::{channel, sync_channel};
use std::thread;
use tokio::sync::oneshot::error::TryRecvError;

/// An idle poll loop waits for a request for less than the stall threshold, so
/// its heartbeat never stalls. A busy loop does not wait, so it polls Kafka at
/// once.
#[test]
fn an_idle_poll_loop_beats_before_a_stall() {
    fn property(threshold_millis: u32, busy: bool) -> bool {
        let threshold = Duration::from_millis(u64::from(threshold_millis) + 1);
        let heartbeat = Heartbeat::new("kafka loader", threshold);
        let mut active = ActiveRequests::<()>::default();
        if busy {
            active.insert((Topic::from("orders"), 0_i32), PartitionState::default());
        }

        let wait = request_wait(&active, &heartbeat);
        if busy {
            wait.is_zero()
        } else {
            !wait.is_zero() && wait < threshold
        }
    }
    QuickCheck::new().quickcheck(property as fn(u32, bool) -> bool);
}

/// The poll loop ends when the senders of its queue drop, also while loads
/// wait in it. It drops each waiting load without an answer, so each permit
/// returns.
#[test]
fn the_poll_loop_ends_when_its_senders_drop() {
    fn property((first, loads): ((u8, u8), Vec<(u8, u8)>)) -> Result<bool> {
        let count = loads.len() + 1;
        let config = LoaderConfiguration {
            max_permits: count,
            seek_timeout: Duration::from_millis(1),
            ..loader_config()
        };
        let consumer: Arc<BaseConsumer<LogContext>> =
            Arc::new(client_config(&config, "ended").create_with_context(LogContext)?);
        let semaphore = Arc::new(Semaphore::new(count));
        let mut responses = Vec::with_capacity(count);
        let mut partitions = BTreeSet::new();
        let mut request = |(partition, offset): (u8, u8)| -> Result<Request<Value>> {
            let (tx, rx) = oneshot::channel();
            responses.push(rx);
            let partition = i32::from(partition % 3);
            partitions.insert(partition);
            Ok(Request {
                topic: Topic::from("ended"),
                partition,
                offset: i64::from(offset),
                waiter: Waiter {
                    tx,
                    permit: semaphore.clone().try_acquire_owned()?,
                },
            })
        };
        let first = request(first)?;
        let (requests, queue) = sync_channel(count);
        for load in loads {
            requests.try_send(request(load)?)?;
        }

        // A detached thread, so a loop that never ends fails the property
        // instead of a hang.
        let (ended, end) = channel();
        let polling = Arc::clone(&consumer);
        thread::spawn(move || {
            let heartbeat = Heartbeat::new("kafka loader", DEADLINE);
            poll_loop::<JsonCodec>(first, &queue, &polling, &config, &heartbeat);
            ended.send(())
        });
        let admitted = eventually(|| {
            consumer.assignment().is_ok_and(|list| {
                let assigned: BTreeSet<_> = list
                    .elements()
                    .iter()
                    .map(TopicPartitionListElem::partition)
                    .collect();
                assigned == partitions
            })
        });
        drop(requests);

        let unanswered = |response: &mut oneshot::Receiver<_>| {
            matches!(response.try_recv(), Err(TryRecvError::Closed))
        };
        Ok(admitted
            && end.recv_timeout(DEADLINE).is_ok()
            && responses.iter_mut().all(unanswered)
            && semaphore.available_permits() == count)
    }
    QuickCheck::new().quickcheck(ModelProperty(property));
}
