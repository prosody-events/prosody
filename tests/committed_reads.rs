//! An open transaction blocks later records on its partition.
//! Both read paths resume after Kafka commits or aborts it.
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
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::select;
use tokio::sync::Notify;
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::task::spawn_blocking;
use tokio::time::{Instant, timeout};
use tracing::error;
use uuid::Uuid;

mod common;

/// The partition of the single-partition test topic.
const PARTITION: i32 = 0;

/// The hang-guard for every wait that must end.
const HANG_GUARD: Duration = Duration::from_secs(30);

/// How the producer ends the transaction.
#[derive(Clone, Copy)]
enum End {
    Commit,
    Abort,
}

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

/// Check both outcomes of an open transaction. Then hold one source
/// across an aborted transaction on the same partition.
#[tokio::test]
async fn consumer_and_loader_wait_for_open_transactions_and_cross_gaps() -> Result<()> {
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

        let producer = transactional.clone();
        spawn_blocking(move || producer.init_transactions(HANG_GUARD)).await??;
        check_open_transactions(
            topic,
            &ordinary,
            &transactional,
            &committed,
            &loader,
            &mut offsets,
        )
        .await?;

        let free = send(&ordinary, topic, "held", json!({})).await?;
        let held = send(&ordinary, topic, "held", json!({ "hold": true })).await?;
        transactional.begin_transaction()?;
        send(&transactional, topic, "aborted", json!({})).await?;
        let aborted = send(&transactional, topic, "aborted", json!({})).await?;
        let producer = transactional.clone();
        spawn_blocking(move || producer.abort_transaction(HANG_GUARD)).await??;
        let last = after_marker(&ordinary, &committed, topic, aborted + 1).await?;

        // The last record has a different key. It can finish before the held
        // record.
        let mut seen = [0; 3];
        for offset in &mut seen {
            *offset = expect_event(&mut offsets, HANG_GUARD).await?;
        }
        seen.sort_unstable();
        ensure!(seen == [free, held, last], "handled {seen:?}");
        check_loads(&loader, topic, free, &[free, held, last]).await?;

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

/// Both readers must see the earlier record while the later load waits.
/// The group commit confirms progress. One key keeps the handler calls in
/// partition order.
async fn check_open_transactions(
    topic: Topic,
    ordinary: &FutureProducer,
    transactional: &FutureProducer,
    committed: &Arc<BaseConsumer>,
    loader: &KafkaLoader<JsonCodec>,
    offsets: &mut Receiver<Offset>,
) -> Result<()> {
    for end in [End::Commit, End::Abort] {
        let before = send(ordinary, topic, "mixed", json!({})).await?;
        transactional.begin_transaction()?;
        let inside = send(transactional, topic, "mixed", json!({})).await?;
        let later = send(ordinary, topic, "mixed", json!({})).await?;

        let first = expect_event(offsets, HANG_GUARD).await?;
        ensure!(first == before, "handled {first} instead of {before}");
        let mut waiting = pin!(load(loader, topic, later));
        select! {
            biased;
            answer = &mut waiting => bail!("loaded {answer:?} past the open transaction"),
            early = offsets.recv() => bail!("handled {early:?} past the open transaction"),
            progress = async {
                let answer = load(loader, topic, before).await?;
                ensure!(answer == Ok(before), "the earlier load answered {answer:?}");
                await_committed(committed, topic, inside).await
            } => progress?,
        }

        let producer = transactional.clone();
        spawn_blocking(move || match end {
            End::Commit => producer.commit_transaction(HANG_GUARD),
            End::Abort => producer.abort_transaction(HANG_GUARD),
        })
        .await??;
        let answer = waiting.await?;
        ensure!(answer == Ok(later), "the waiting load answered {answer:?}");

        let last = after_marker(ordinary, committed, topic, later + 1).await?;
        let readable: &[Offset] = match end {
            End::Commit => &[inside, later, last],
            End::Abort => &[later, last],
        };
        for &expected in readable {
            let actual = expect_event(offsets, HANG_GUARD).await?;
            ensure!(actual == expected, "handled {actual} instead of {expected}");
        }
        check_loads(loader, topic, inside, readable).await?;

        await_committed(committed, topic, last + 1).await?;
        let extra = offsets.try_recv();
        ensure!(extra.is_err(), "the handler got {extra:?}");
    }
    Ok(())
}

/// Write an ordinary record immediately after the transaction marker.
async fn after_marker(
    producer: &FutureProducer,
    committed: &Arc<BaseConsumer>,
    topic: Topic,
    marker: Offset,
) -> Result<Offset> {
    await_high_watermark(committed, topic, marker + 1).await?;
    let last = send(producer, topic, "mixed", json!({})).await?;
    ensure!(
        last == marker + 1,
        "record {last} did not follow marker {marker}"
    );
    Ok(last)
}

/// Every gap must point to the next readable record.
async fn check_loads(
    loader: &KafkaLoader<JsonCodec>,
    topic: Topic,
    mut start: Offset,
    readable: &[Offset],
) -> Result<()> {
    for &next in readable {
        for offset in start..=next {
            let expected = if offset == next { Ok(next) } else { Err(next) };
            let answer = load(loader, topic, offset).await?;
            ensure!(
                answer == expected,
                "offset {offset} loaded {answer:?} instead of {expected:?}"
            );
        }
        start = next + 1;
    }
    Ok(())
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
    match timeout(HANG_GUARD, loader.load_message(topic, PARTITION, offset)).await? {
        Ok(ConsumerRecord::Message(message)) => Ok(Ok(message.offset())),
        Ok(ConsumerRecord::Excise(excise)) => bail!("offset {} loaded an excise", excise.offset()),
        Err(KafkaLoaderError::OffsetDeleted { next_offset, .. }) => Ok(Err(next_offset)),
        Err(error) => Err(error.into()),
    }
}

/// Waits until the high watermark of the partition reaches `expected`. The
/// broker can answer before it writes the transaction marker. Wait for
/// the marker before the next ordinary record.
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
