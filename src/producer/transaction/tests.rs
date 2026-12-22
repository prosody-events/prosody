//! Check the decision against the records that a real Kafka reader can see.

use super::*;
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::test_util::kafka::{BOOTSTRAP, with_topic};
use crate::test_util::{TEST_RUNTIME, integration_test_count};
use color_eyre::eyre::{Result, ensure, eyre};
use quickcheck::{Arbitrary, Gen};
use rdkafka::admin::{AdminClient, AdminOptions};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{Header, Headers};
use rdkafka::{Message, Offset, TopicPartitionList};
use std::slice::from_ref;
use tokio::task::block_in_place;
use tokio::time::timeout;

fn pool() -> Arc<Pool> {
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", BOOTSTRAP);
    Pool::new(config, 1, 1024)
}

fn output(topic: Topic, partition: i32, slot: u8, value: Option<Vec<u8>>) -> Output {
    let header = Header {
        key: "slot",
        value: Some(&[slot][..]),
    };
    Output {
        topic,
        partition: Some(partition),
        key: Key::from(format!("key-{}", slot % 3)),
        headers: Some(OwnedHeaders::new().insert(header)),
        value: value.map(Vec::into_boxed_slice),
    }
}

fn reader(pool: &Pool) -> Result<BaseConsumer> {
    Ok(pool
        .config
        .clone()
        .set("group.id", Uuid::new_v4().to_string())
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .create()?)
}

/// Read through the stable end. Extra records and omitted tombstones both fail.
fn verify(pool: &Pool, topic: Topic, start: i64, expected: &[Output]) -> Result<()> {
    let reader = reader(pool)?;
    let mut list = TopicPartitionList::new();
    list.add_partition_offset(&topic, 1, Offset::Offset(start))?;
    reader.assign(&list)?;
    let mut remaining = expected.iter();
    loop {
        match reader
            .poll(WAIT)
            .ok_or_else(|| eyre!("Kafka read timed out"))?
        {
            Err(KafkaError::PartitionEOF(_)) => break,
            Err(e) => return Err(e.into()),
            Ok(m) => {
                let row = remaining
                    .next()
                    .ok_or_else(|| eyre!("duplicate at {}", m.offset()))?;
                ensure!(m.key() == Some(row.key.as_bytes()));
                ensure!(m.payload() == row.value.as_deref());
                let actual = m.headers().and_then(|h| h.try_get(0));
                let saved = row.headers.as_ref().and_then(|h| h.try_get(0));
                ensure!(actual == saved && saved.is_some());
            }
        }
    }
    ensure!(remaining.len() == 0, "{} records missing", remaining.len());
    Ok(())
}

async fn saved(db: &MemoryDeduplicationStore, id: Uuid) -> Result<Decision> {
    let bytes = db
        .pending(id, None)
        .await?
        .ok_or_else(|| eyre!("no decision store"))?;
    Ok(rmp_serde::from_slice(&bytes)?)
}

/// Force an abort through a second handle to the producer that the pool lends
/// out.
async fn controlled(pool: &Pool) -> Result<Sender> {
    let config = pool.config.clone();
    let sender = spawn_blocking(move || {
        let sender: Sender = config
            .clone()
            .set("transactional.id", Uuid::new_v4().to_string())
            .create_with_context(LogContext)?;
        sender.init_transactions(WAIT)?;
        Ok::<_, KafkaError>(sender)
    })
    .await??;
    pool.idle.lock().clear();
    pool.idle.lock().push((Instant::now(), sender.clone()));
    Ok(sender)
}

#[test]
fn prop_transaction_waits_for_every_key() -> Result<()> {
    TEST_RUNTIME.block_on(with_topic(&Uuid::new_v4().to_string(), 2, async |name| {
        let topic = Topic::from(name);
        let pool = pool();
        let db = MemoryDeduplicationStore::new();
        let mut rng = Gen::new(16);
        for _ in 0..integration_test_count(3) {
            let count = 2 + u8::arbitrary(&mut rng) % 7;
            let last = usize::from(u8::arbitrary(&mut rng) % count);
            for abort in [false, true] {
                let id = Uuid::new_v4();
                let producer = controlled(&pool).await?;
                let (queue, rx) = mpsc::channel(64);
                let mut waits = Vec::new();
                let mut expected = Vec::new();
                let mut origins = Vec::new();
                for slot in 0..count {
                    let key = Key::from(format!("source-{slot}"));
                    let origin = (
                        key,
                        None,
                        vec![EventRef::Message {
                            dedup_id: Uuid::new_v4(),
                        }],
                    );
                    let value = Option::<Vec<u8>>::arbitrary(&mut rng);
                    let (reply, wait) = oneshot::channel();
                    origins.push(origin.clone());
                    let record = output(topic, 1, slot, value.clone());
                    queue
                        .try_send((origin, vec![record], Request::Offer(reply)))
                        .map_err(|_| eyre!("queue full"))?;
                    expected.push(output(topic, 1, slot, value));
                    waits.push(wait);
                }
                drop(queue);
                let (_owner, mut shutdown) = watch::channel(ShutdownPhase::default());
                let worker = pool.run(db.clone(), id, rx, &mut shutdown);
                let caller = async {
                    let votes = try_join_all(waits)
                        .await?
                        .into_iter()
                        .collect::<Result<Vec<_>, _>>()?;
                    ensure!(
                        db.pending(id, None).await?.is_none(),
                        "decision before settlement"
                    );
                    let mut receipts = try_join_all(votes.into_iter().map(Vote::decide)).await?;
                    let (members, offsets) = saved(&db, id).await?;
                    ensure!(members == origins && offsets.1.len() == expected.len());
                    let first = offsets.1[0].2;
                    let held = receipts.swap_remove(last);
                    let mut acks = Vec::new();
                    for receipt in receipts {
                        let (ack, wait) = oneshot::channel();
                        receipt
                            .send(ack)
                            .map_err(|_| eyre!("worker exited early"))?;
                        acks.push(wait);
                    }
                    let (_, stable) = block_in_place(|| {
                        reader(&pool)?
                            .fetch_watermarks(name, 1, WAIT)
                            .map_err(color_eyre::Report::from)
                    })?;
                    ensure!(
                        stable <= first,
                        "output visible before the last key promoted"
                    );
                    if abort {
                        block_in_place(|| producer.abort_transaction(WAIT))?;
                    }
                    let (ack, wait) = oneshot::channel();
                    held.send(ack)
                        .map_err(|_| eyre!("worker lost the last key"))?;
                    acks.push(wait);
                    for retired in try_join_all(acks).await? {
                        retired.send(()).map_err(|()| eyre!("retirement lost"))?;
                    }
                    block_in_place(|| verify(&pool, topic, first, &expected))
                };
                let ((), checked) = timeout(WAIT, async { tokio::join!(worker, caller) }).await?;
                checked?;
                ensure!(db.pending(id, None).await? == Some(Vec::new()));
                ensure!(pool.permits.available_permits() == 1 && pool.idle.lock().len() == 1);
                let last = pool.idle.lock()[0].0;
                idle::expire(&pool, last + Duration::from_secs(299));
                ensure!(pool.idle.lock().len() == 1);
                idle::expire(&pool, last + Duration::from_secs(300));
                ensure!(pool.idle.lock().is_empty());
            }
        }
        Ok(())
    }))
}

/// Drop one partition from an aborted transaction. Stop twice more, once
/// after replacement and once after commit, before the decision clears.
#[test]
fn prop_transaction_restart_keeps_only_survivors() -> Result<()> {
    TEST_RUNTIME.block_on(with_topic(&Uuid::new_v4().to_string(), 2, async |name| {
        let topic = Topic::from(name);
        let pool = pool();
        let (_owner, shutdown) = watch::channel(ShutdownPhase::Running);
        let db = MemoryDeduplicationStore::new();
        let admin: AdminClient<DefaultClientContext> = pool.config.create()?;
        let mut rng = Gen::new(12);
        for _ in 0..integration_test_count(3) {
            let id = Uuid::new_v4();
            let mut records = Vec::new();
            for slot in 0..(4 + u8::arbitrary(&mut rng) % 12) {
                let p = if slot < 2 {
                    i32::from(slot)
                } else {
                    i32::from(bool::arbitrary(&mut rng))
                };
                records.push(output(
                    topic,
                    p,
                    slot,
                    Option::<Vec<u8>>::arbitrary(&mut rng),
                ));
            }
            let origins = vec![(
                Key::from("input"),
                None,
                vec![EventRef::Message {
                    dedup_id: Uuid::new_v4(),
                }],
            )];
            let producer = controlled(&pool).await?;
            let publish = pool.prepare(&db, id, &origins, &records, &shutdown).await?;
            let (_, original) = saved(&db, id).await?;
            let start = original.1[1].2;
            block_in_place(|| producer.abort_transaction(WAIT))?;
            drop(publish);
            let mut truncate = TopicPartitionList::new();
            truncate.add_partition_offset(name, 0, Offset::End)?;
            let result = admin
                .delete_records(&truncate, &AdminOptions::new())
                .await?;
            for partition in result.elements() {
                partition.error()?;
            }
            records.retain(|m| m.partition == Some(1_i32));
            let replay = inspect(&pool, original, &shutdown)
                .await?
                .ok_or_else(|| eyre!("aborted batch marked committed"))?;
            ensure!(replay.records.len() == records.len());
            ensure!(
                pool.recoveries.available_permits() == 0,
                "recovery released capacity while it still held records"
            );
            let (revoke, closed) = watch::channel(ShutdownPhase::Running);
            let mut pending = std::pin::pin!(inspect(&pool, Default::default(), &closed));
            ensure!(futures::poll!(&mut pending).is_pending());
            revoke.send_replace(ShutdownPhase::Cancelling);
            ensure!(matches!(pending.await, Err(StateAccessError::Terminated)));
            let second = controlled(&pool).await?;
            let replacement = pool
                .prepare(&db, id, &origins, &replay.records, &shutdown)
                .await?;
            block_in_place(|| second.abort_transaction(WAIT))?;
            drop(replacement);
            drop(replay);
            let (members, updated) = saved(&db, id).await?;
            ensure!(members == origins && updated.1.len() == records.len());
            ensure!(updated.1.iter().all(|(_, p, o)| *p == 1_i32 && *o > start));
            pool.resume(&db, id, &shutdown).await?;
            let committed = saved(&db, id).await?;
            pool.resume(&db, id, &shutdown).await?;
            ensure!(saved(&db, id).await? == committed);
            block_in_place(|| verify(&pool, topic, start, &records))?;
        }
        Ok(())
    }))
}

#[test]
fn transaction_rejects_only_the_oversized_member() -> Result<()> {
    TEST_RUNTIME.block_on(with_topic(&Uuid::new_v4().to_string(), 2, async |name| {
        let topic = Topic::from(name);
        let pool = pool();
        let db = MemoryDeduplicationStore::new();
        let id = Uuid::new_v4();
        let (queue, rx) = mpsc::channel(2);
        let (bad, rejected) = oneshot::channel();
        let (good, accepted) = oneshot::channel();
        for (key, value, reply) in [("bad", Some(vec![0; 2 << 20]), bad), ("good", None, good)] {
            let member = (
                (Key::from(key), None, vec![]),
                vec![output(topic, 1, 0, value)],
                Request::Offer(reply),
            );
            queue.try_send(member).map_err(|_| eyre!("queue full"))?;
        }
        let (_owner, mut shutdown) = watch::channel(ShutdownPhase::default());
        let worker = pool.run(db.clone(), id, rx, &mut shutdown);
        let caller = async {
            ensure!(matches!(rejected.await?,Err(error) if error.classify_error()==ErrorCategory::Permanent));
            let (next, later) = oneshot::channel();
            queue
                .try_send((
                    (Key::from("bad"), None, vec![]),
                    vec![output(topic, 1, 1, None)],
                    Request::Offer(next),
                ))
                .map_err(|_| eyre!("rejection stopped the partition"))?;
            let (withdraw,wait_for_last) = oneshot::channel();
            let mut last=Some(withdraw);
            for (key, ready) in [("good", accepted), ("bad", later)] {
                let receipt = ready.await??.decide().await?;
                let (members, _) = saved(&db, id).await?;
                ensure!(members.len() == 1 && members[0].0 == Key::from(key));
                let (ack, wait) = oneshot::channel();
                receipt.send(ack).map_err(|_| eyre!("worker exited"))?;
                let done=wait.await?;
                if key=="bad" {
                    let last=last.take().ok_or_else(||eyre!("duplicate final request"))?;
                    queue.try_send(((Key::from("last"),None,vec![]),vec![output(topic,1,2,None)],Request::Offer(last))).map_err(|_|eyre!("no capacity"))?;
                }
                done.send(())
                    .map_err(|()| eyre!("retirement lost"))?;
            }
            drop(wait_for_last.await??);
            drop(queue);
            Ok::<_, color_eyre::Report>(())
        };
        let ((), result) = timeout(WAIT, async { tokio::join!(worker, caller) }).await?;
        result?;
        ensure!(db.pending(id,None).await?==Some(Vec::new()),"retired decision survived withdrawal");
        block_in_place(|| {
            verify(
                &pool,
                topic,
                0,
                &[output(topic, 1, 0, None), output(topic, 1, 1, None)],
            )
        })
    }))
}

#[test]
fn transaction_fits_ten_thousand_offsets() -> Result<()> {
    TEST_RUNTIME.block_on(with_topic(&Uuid::new_v4().to_string(), 2, async |name| {
        let topic = Topic::from(name);
        let pool = Pool::new(pool().config.clone(), 1, 10_000);
        let (_owner, shutdown) = watch::channel(ShutdownPhase::Running);
        let db = MemoryDeduplicationStore::new();
        let id = Uuid::new_v4();
        let records: Vec<_> = (0_u16..10_000)
            .map(|i| output(topic, 1, i as u8, None))
            .collect();
        let members = vec![(Key::from("large"), None, vec![])];
        let producer = controlled(&pool).await?;
        let publish = pool.prepare(&db, id, &members, &records, &shutdown).await?;
        block_in_place(|| producer.abort_transaction(WAIT))?;
        drop(publish);
        pool.resume(&db, id, &shutdown).await?;
        block_in_place(|| verify(&pool, topic, 0, &records))
    }))
}

/// An interrupted retirement must leave the only evidence of a clean timer.
#[test]
fn clean_timer_keeps_decision_until_retirement() -> Result<()> {
    TEST_RUNTIME.block_on(with_topic(&Uuid::new_v4().to_string(), 2, async |name| {
        use crate::state::TimerEventRef;
        use crate::timers::{TimerType, datetime::CompactDateTime};
        let pool = pool();
        let db = MemoryDeduplicationStore::new();
        let id = Uuid::new_v4();
        let (_owner, shutdown) = watch::channel(ShutdownPhase::default());
        let (client, worker) = pool.start(db.clone(), id, shutdown);
        let timer = TimerEventRef::new(TimerType::Application, CompactDateTime::now()?, 1);
        let source = (Key::from("timer"), None, vec![EventRef::Timer(timer)]);
        let receipt = client
            .offer(source.clone(), vec![output(Topic::from(name), 1, 1, None)])
            .await?
            .decide()
            .await?;
        let (ack, wait) = oneshot::channel();
        receipt.send(ack).map_err(|_| eyre!("worker exited"))?;
        drop(wait.await?);
        drop(client);
        worker.await?;
        ensure!(saved(&db, id).await?.0 == vec![source]);
        Ok(())
    }))
}

/// Repeated recovery can increase the width of every Kafka offset.
#[test]
fn long_source_key_survives_offset_growth() -> Result<()> {
    TEST_RUNTIME.block_on(with_topic(&Uuid::new_v4().to_string(), 2, async |name| {
        let (_owner, shutdown) = watch::channel(ShutdownPhase::Running);
        let db = MemoryDeduplicationStore::new();
        let pool = pool();
        let id = Uuid::new_v4();
        let source = (
            Key::from("k".repeat(65_591)),
            None,
            vec![EventRef::Message {
                dedup_id: Uuid::new_v4(),
            }],
        );
        let topic = Topic::from(name);
        let records: Vec<_> = (0..128).map(|i| output(topic, 1, i, None)).collect();
        let producer = controlled(&pool).await?;
        let publish = pool
            .prepare(&db, id, from_ref(&source), &records, &shutdown)
            .await?;
        let before = saved(&db, id).await?;
        block_in_place(|| producer.abort_transaction(WAIT))?;
        drop(publish);
        pool.resume(&db, id, &shutdown).await?;
        let after = saved(&db, id).await?;
        ensure!(after.0 == vec![source]);
        ensure!(after.1.1.len() == records.len() && after.1.1[0].2 > before.1.1[127].2);
        block_in_place(|| verify(&pool, topic, 0, &records))
    }))
}

/// A revoked partition must release its worker even if all producers are busy.
#[tokio::test]
async fn transaction_cancels_checkout_on_revoke() -> Result<()> {
    let pool = pool();
    let _busy = pool.permits.acquire().await?;
    let (stop, mut shutdown) = watch::channel(ShutdownPhase::Running);
    let (queue, rx) = mpsc::channel(1);
    let (reply, wait) = oneshot::channel();
    let id = Uuid::new_v4();
    let db = MemoryDeduplicationStore::new();
    queue
        .try_send((
            (Key::from("key"), None, vec![]),
            vec![output(Topic::from("test"), 1, 0, None)],
            Request::Offer(reply),
        ))
        .map_err(|_| eyre!("empty queue refused send"))?;
    let mut worker = std::pin::pin!(pool.run(db.clone(), id, rx, &mut shutdown));
    ensure!(futures::poll!(&mut worker).is_pending());
    ensure!(queue.capacity() == 1);
    stop.send_replace(ShutdownPhase::Cancelling);
    ensure!(
        futures::poll!(&mut worker).is_ready(),
        "worker still waits for a producer"
    );
    ensure!(wait.await.is_err());
    ensure!(db.pending(id, None).await?.is_none());
    Ok(())
}
