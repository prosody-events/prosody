//! An aborted transaction between readable records.
//!
//! The records and the marker of an aborted transaction leave offsets without
//! a readable record. The loader answers each such offset with the next
//! readable offset. The consumer commits past the gap only after it handles
//! every earlier record.

use color_eyre::eyre::{Result, bail, ensure, eyre};
use common::kafka::{BOOTSTRAP, ConsumerEnv};
use common::receive::expect_event;
use prosody::cassandra::CassandraStore;
use prosody::consumer::event_context::EventContext;
use prosody::consumer::message::{ConsumerRecord, UncommittedMessage};
use prosody::consumer::middleware::CloneProvider;
use prosody::consumer::{DemandType, EventHandler, Uncommitted};
use prosody::heartbeat::HeartbeatRegistry;
use prosody::loader::{KafkaLoader, KafkaLoaderError, MessageLoader};
use prosody::timers::UncommittedTimer;
use prosody::tracing::init_test_logging;
use prosody::{JsonCodec, Offset, Topic};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use rdkafka::{ClientConfig, TopicPartitionList};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::sync::mpsc::{Sender, channel};
use tokio::task::spawn_blocking;
use tokio::time::Instant;
use tracing::error;
use uuid::Uuid;

mod common;

/// The partition of the single-partition test topic.
const PARTITION: i32 = 0;

/// The hang-guard for every wait that must end.
const HANG_GUARD: Duration = Duration::from_secs(30);

/// Forwards the offset of each message, then commits it. A message with a
/// `hold` payload waits for the gate before it commits.
#[derive(Clone)]
struct GatedHandler {
    offsets: Sender<Offset>,
    gate: Arc<Notify>,
}

impl EventHandler for GatedHandler {
    type Payload = Value;

    async fn on_message<C>(
        &self,
        _context: C,
        message: UncommittedMessage<Value>,
        _demand_type: DemandType,
    ) where
        C: EventContext<Payload = Self::Payload>,
    {
        let (message, uncommitted) = message.into_inner();
        if self.offsets.send(message.offset()).await.is_err() {
            error!("the test stopped receiving offsets");
        }
        if message.payload()["hold"] == true {
            self.gate.notified().await;
        }
        uncommitted.commit().await;
    }

    async fn on_excise<C>(
        &self,
        _context: C,
        message: UncommittedMessage<()>,
        _demand_type: DemandType,
    ) where
        C: EventContext<Payload = Self::Payload>,
    {
        message.commit().await;
    }

    async fn on_timer<C, U>(&self, _context: C, _timer: U, _demand_type: DemandType)
    where
        C: EventContext<Payload = Self::Payload>,
        U: UncommittedTimer,
    {
    }

    async fn shutdown(self) {}
}

/// Writes a free record and a held record on one key, then an aborted
/// transaction of two records. After the abort marker, it writes a record on
/// another key. The handler holds the second record while the last record
/// finishes. The loader answers each gap offset with the offset of the last
/// record. The committed offset equals the held record while the gate is
/// closed, and passes the gap after it opens. No aborted record reaches the
/// handler.
#[tokio::test]
async fn consumer_and_loader_pass_an_aborted_transaction() -> Result<()> {
    init_test_logging();

    let (offsets_tx, mut offsets) = channel(8);
    let gate = Arc::new(Notify::new());
    let handler = GatedHandler {
        offsets: offsets_tx,
        gate: Arc::clone(&gate),
    };
    let mut built = None;
    let env = ConsumerEnv::new("committed-reads", async |config| {
        let store = CassandraStore::new(&common::test_cassandra_config()).await?;
        let heartbeats =
            HeartbeatRegistry::new("committed-reads".to_owned(), Duration::from_mins(1));
        let loader =
            KafkaLoader::<JsonCodec>::for_consumer(config, None, store, &heartbeats).await?;
        built = Some((loader, config.group_id.clone()));
        Ok(CloneProvider::new(handler))
    })
    .await?;

    let outcome: Result<()> = async {
        let (loader, group_id) = built.take().ok_or_else(|| eyre!("no loader"))?;
        let topic = env.topic();
        let ordinary: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", BOOTSTRAP)
            .create()?;
        let transactional: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", BOOTSTRAP)
            .set(
                "transactional.id",
                format!("committed-reads-{}", Uuid::new_v4()),
            )
            .create()?;
        let committed: Arc<BaseConsumer> = Arc::new(
            ClientConfig::new()
                .set("bootstrap.servers", BOOTSTRAP)
                .set("group.id", &group_id)
                .set("enable.auto.commit", "false")
                .create()?,
        );

        let free = send(&ordinary, topic, "held", json!({})).await?;
        let held = send(&ordinary, topic, "held", json!({ "hold": true })).await?;
        let producer = transactional.clone();
        spawn_blocking(move || {
            producer.init_transactions(HANG_GUARD)?;
            producer.begin_transaction()
        })
        .await??;
        send(&transactional, topic, "aborted", json!({})).await?;
        let aborted = send(&transactional, topic, "aborted", json!({})).await?;
        let producer = transactional.clone();
        spawn_blocking(move || producer.abort_transaction(HANG_GUARD)).await??;
        let marker = aborted + 1;
        await_high_watermark(&committed, topic, marker + 1).await?;
        let last = send(&ordinary, topic, "after", json!({})).await?;
        ensure!(
            last == marker + 1,
            "record {last} is not the offset after the abort marker"
        );

        let readable = BTreeSet::from([free, held, last]);
        let mut seen = BTreeSet::new();
        for _ in &readable {
            seen.insert(expect_event(&mut offsets, HANG_GUARD).await?);
        }
        ensure!(seen == readable, "handled {seen:?}");

        for offset in free..=last {
            let expected = if readable.contains(&offset) {
                Ok(offset)
            } else {
                Err(last)
            };
            let answer = load(&loader, topic, offset).await?;
            ensure!(answer == expected, "offset {offset} loaded {answer:?}");
        }

        await_committed(&committed, topic, held).await?;
        gate.notify_one();
        await_committed(&committed, topic, last + 1).await?;

        // The handler sends each offset before it commits, so every delivered
        // record is in the channel once the commit passes `last`.
        let extra = offsets.try_recv();
        ensure!(extra.is_err(), "the handler got {extra:?}");
        Ok(())
    }
    .await;

    // Release a held handler after a failure, so that shutdown does not wait.
    gate.notify_one();
    env.shutdown().await;
    outcome
}

/// Sends one record and returns its offset.
async fn send(
    producer: &FutureProducer,
    topic: Topic,
    key: &str,
    payload: Value,
) -> Result<Offset> {
    let bytes = serde_json::to_vec(&payload)?;
    let record = FutureRecord::to(topic.as_ref())
        .partition(PARTITION)
        .key(key)
        .payload(&bytes);
    let delivery = producer
        .send(record, HANG_GUARD)
        .await
        .map_err(|(error, _)| error)?;
    Ok(delivery.offset)
}

/// Loads one offset. Answers the loaded offset, or the next readable offset
/// when the offset holds no readable record.
async fn load(
    loader: &KafkaLoader<JsonCodec>,
    topic: Topic,
    offset: Offset,
) -> Result<Result<Offset, Offset>> {
    match loader.load_message(topic, PARTITION, offset).await {
        Ok(ConsumerRecord::Message(message)) => Ok(Ok(message.offset())),
        Ok(ConsumerRecord::Excise(excise)) => bail!("offset {} loaded an excise", excise.offset()),
        Err(KafkaLoaderError::OffsetDeleted { next_offset, .. }) => Ok(Err(next_offset)),
        Err(error) => Err(error.into()),
    }
}

/// Waits until the high watermark of the partition reaches `expected`. The
/// broker can answer an abort before it writes the abort marker, so the test
/// waits for the marker before it writes the next record.
async fn await_high_watermark(
    consumer: &Arc<BaseConsumer>,
    topic: Topic,
    expected: Offset,
) -> Result<()> {
    let deadline = Instant::now() + HANG_GUARD;
    loop {
        let reader = Arc::clone(consumer);
        let (_, high) = spawn_blocking(move || {
            reader.fetch_watermarks(topic.as_ref(), PARTITION, Timeout::After(HANG_GUARD))
        })
        .await??;
        ensure!(
            high <= expected,
            "the high watermark {high} passed {expected}"
        );
        if high == expected {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "the high watermark stayed at {high}, not {expected}"
        );
    }
}

/// Waits until the group's committed offset equals `expected`. A committed
/// offset past `expected` skipped a record that the consumer did not finish.
/// Each pass is one broker round trip, off the runtime.
async fn await_committed(
    consumer: &Arc<BaseConsumer>,
    topic: Topic,
    expected: Offset,
) -> Result<()> {
    let deadline = Instant::now() + HANG_GUARD;
    loop {
        let reader = Arc::clone(consumer);
        let list = spawn_blocking(move || {
            let mut list = TopicPartitionList::new();
            list.add_partition(topic.as_ref(), PARTITION);
            reader.committed_offsets(list, Timeout::After(HANG_GUARD))
        })
        .await??;
        let committed = list
            .find_partition(topic.as_ref(), PARTITION)
            .and_then(|entry| entry.offset().to_raw())
            .filter(|offset| *offset >= 0);
        match committed {
            Some(offset) if offset == expected => return Ok(()),
            Some(offset) if offset > expected => {
                bail!("the committed offset {offset} skipped past {expected}")
            }
            _ if Instant::now() >= deadline => {
                bail!("the committed offset stayed at {committed:?}, not {expected}")
            }
            _ => {}
        }
    }
}
