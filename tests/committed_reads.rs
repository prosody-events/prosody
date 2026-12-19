//! Reads of a partition that mixes ordinary and transactional records.
//!
//! The consumer and the Kafka loader read committed records only. Ordinary
//! records and committed transactional records arrive in partition order.
//! Aborted records and transaction markers never arrive. An open transaction
//! holds back every later record of its partition. The consumer's source
//! offset commit stops at the open transaction until the transaction ends.

use color_eyre::eyre::{Result, bail, ensure, eyre};
use common::kafka::{BOOTSTRAP, ConsumerEnv};
use common::receive::{expect_event, expect_no_event};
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
use rdkafka::error::KafkaResult;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use rdkafka::{ClientConfig, TopicPartitionList};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::task::spawn_blocking;
use tokio::time::{Instant, timeout};
use tracing::{error, info};
use uuid::Uuid;

mod common;

/// The partition of the single-partition test topic.
const PARTITION: i32 = 0;

/// The key of every record, so that the consumer handles them in partition
/// order.
const KEY: &str = "mixed";

/// The hang-guard for every wait that must end.
const HANG_GUARD: Duration = Duration::from_secs(30);

/// How long a record behind an open transaction must stay held back.
const HOLD_WINDOW: Duration = Duration::from_secs(2);

/// A record as Kafka acknowledged or delivered it: its offset and payload.
type Record = (Offset, Value);

/// What the loader answers for one offset: the record, or the next readable
/// offset when the offset holds no readable record.
type Loaded = Result<Record, Offset>;

/// Forwards the offset and payload of each message, then commits it.
#[derive(Clone)]
struct RecordHandler {
    records: Sender<Record>,
}

/// How the transaction of one round ends.
#[derive(Clone, Copy, Debug)]
enum Outcome {
    Commit,
    Abort,
}

/// The record counts of one round. Each count is at least one.
#[derive(Debug)]
struct Layout {
    /// Ordinary records before the transaction starts.
    before: usize,
    /// Records inside the transaction.
    inside: usize,
    /// Ordinary records sent while the transaction is open.
    during: usize,
    /// Ordinary records after the transaction ends.
    after: usize,
    outcome: Outcome,
}

/// The clients of the fixture. The consumer under test runs in the
/// [`ConsumerEnv`]. The loader under test, the two producers, and the reader
/// of the group's committed offset live here.
struct Fixture {
    topic: Topic,
    loader: KafkaLoader<JsonCodec>,
    ordinary: FutureProducer,
    transactional: FutureProducer,
    offsets: Arc<BaseConsumer>,
}

impl EventHandler for RecordHandler {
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
        let record = (message.offset(), message.payload().clone());
        if self.records.send(record).await.is_err() {
            error!("the test stopped receiving records");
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

impl Layout {
    /// The layout of round `round`. The counts cycle through one or two
    /// ordinary records and one to three transactional records. The outcome
    /// alternates, so two rounds cover both outcomes.
    fn of(round: u64) -> Self {
        let count = |modulus: u64, divisor: u64| 1 + ((round / divisor) % modulus) as usize;
        Self {
            before: count(2, 1),
            inside: count(3, 1),
            during: count(2, 2),
            after: count(2, 4),
            outcome: if round.is_multiple_of(2) {
                Outcome::Commit
            } else {
                Outcome::Abort
            },
        }
    }
}

impl Fixture {
    /// Builds the producers and the committed offset reader, and initializes
    /// the transactional producer.
    async fn new(topic: Topic, loader: KafkaLoader<JsonCodec>, group_id: &str) -> Result<Self> {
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
        let offsets: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", BOOTSTRAP)
            .set("group.id", group_id)
            .set("enable.auto.commit", "false")
            .create()?;

        let fixture = Self {
            topic,
            loader,
            ordinary,
            transactional,
            offsets: Arc::new(offsets),
        };
        fixture
            .transact(|producer| producer.init_transactions(HANG_GUARD))
            .await?;
        Ok(fixture)
    }

    /// Runs one round. It sends ordinary records, opens a transaction, sends
    /// ordinary records behind it, ends it, and sends ordinary records after
    /// the marker. Both read paths must then agree with the acknowledged
    /// records.
    async fn round(&self, round: u64, records: &mut Receiver<Record>) -> Result<()> {
        let layout = Layout::of(round);
        info!(?layout, round, "round starts");
        let payload =
            |part: &str, index: usize| json!({ "round": round, "part": part, "index": index });

        let before = self
            .send_all(&self.ordinary, layout.before, |i| payload("before", i))
            .await?;
        self.transact(Producer::begin_transaction).await?;
        let inside = self
            .send_all(&self.transactional, layout.inside, |i| payload("inside", i))
            .await?;
        let during = self
            .send_all(&self.ordinary, layout.during, |i| payload("during", i))
            .await?;

        // The earlier records arrive. The open transaction holds back its own
        // records and every later record, and the source commit stops at it.
        for record in &before {
            ensure!(expect_event(records, HANG_GUARD).await? == *record);
            ensure!(self.load(record.0).await? == Ok(record.clone()));
        }
        let waiting = first_offset(&during)?;
        let loader = self.loader.clone();
        let topic = self.topic;
        let mut pending = tokio::spawn(async move { load(&loader, topic, waiting).await });
        let (early, quiet) = tokio::join!(
            timeout(HOLD_WINDOW, &mut pending),
            expect_no_event(records, HOLD_WINDOW)
        );
        if let Ok(answer) = early {
            bail!("the load of offset {waiting} ended behind an open transaction: {answer:?}");
        }
        quiet?;
        self.await_committed(first_offset(&inside)?).await?;

        let end_transaction: fn(&FutureProducer) -> KafkaResult<()> = match layout.outcome {
            Outcome::Commit => |producer| producer.commit_transaction(HANG_GUARD),
            Outcome::Abort => |producer| producer.abort_transaction(HANG_GUARD),
        };
        self.transact(end_transaction).await?;
        let after = self
            .send_all(&self.ordinary, layout.after, |i| payload("after", i))
            .await?;

        // Both read paths see exactly the readable records, in offset order.
        let readable: BTreeMap<Offset, Value> = match layout.outcome {
            Outcome::Commit => inside.into_iter().chain(during).chain(after).collect(),
            Outcome::Abort => during.into_iter().chain(after).collect(),
        };
        let held = readable
            .get(&waiting)
            .cloned()
            .ok_or_else(|| eyre!("no held record"))?;
        ensure!(timeout(HANG_GUARD, pending).await??? == Ok((waiting, held)));
        for (offset, payload) in &readable {
            ensure!(expect_event(records, HANG_GUARD).await? == (*offset, payload.clone()));
        }
        expect_no_event(records, HOLD_WINDOW).await?;

        // The source commit passes the marker and every aborted record.
        let end = readable
            .last_key_value()
            .map(|(offset, _)| offset + 1)
            .ok_or_else(|| eyre!("no record"))?;
        self.await_committed(end).await?;

        // An offset without a readable record answers the next readable
        // offset. These are the marker and every aborted record.
        let start = first_offset(&before)?;
        let before: BTreeMap<Offset, Value> = before.into_iter().collect();
        for offset in start..end {
            let expected = match before.get(&offset).or_else(|| readable.get(&offset)) {
                Some(payload) => Ok((offset, payload.clone())),
                None => Err(*readable
                    .range(offset..)
                    .next()
                    .ok_or_else(|| eyre!("no record"))?
                    .0),
            };
            let answer = self.load(offset).await?;
            ensure!(
                answer == expected,
                "offset {offset} loaded {answer:?}, not {expected:?}"
            );
        }
        Ok(())
    }

    /// Sends `count` records through `producer` and returns them as Kafka
    /// acknowledged them.
    async fn send_all(
        &self,
        producer: &FutureProducer,
        count: usize,
        payload: impl Fn(usize) -> Value,
    ) -> Result<Vec<Record>> {
        let mut records = Vec::with_capacity(count);
        for index in 0..count {
            let payload = payload(index);
            let bytes = serde_json::to_vec(&payload)?;
            let record = FutureRecord::to(self.topic.as_ref())
                .partition(PARTITION)
                .key(KEY)
                .payload(&bytes);
            let delivery = producer
                .send(record, HANG_GUARD)
                .await
                .map_err(|(error, _)| error)?;
            records.push((delivery.offset, payload));
        }
        Ok(records)
    }

    /// Runs a blocking call of the transactional producer off the runtime.
    async fn transact(&self, call: fn(&FutureProducer) -> KafkaResult<()>) -> Result<()> {
        let producer = self.transactional.clone();
        spawn_blocking(move || call(&producer)).await??;
        Ok(())
    }

    /// Loads one offset through the loader under test.
    async fn load(&self, offset: Offset) -> Result<Loaded> {
        load(&self.loader, self.topic, offset).await
    }

    /// Waits until the group's committed offset equals `expected`. A committed
    /// offset past `expected` skipped a record that the consumer did not
    /// handle. Each pass is one broker round trip.
    async fn await_committed(&self, expected: Offset) -> Result<()> {
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            let committed = self.committed().await?;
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

    /// Reads the group's committed offset of the partition from the broker.
    async fn committed(&self) -> Result<Option<Offset>> {
        let offsets = Arc::clone(&self.offsets);
        let topic = self.topic;
        let list = spawn_blocking(move || {
            let mut list = TopicPartitionList::new();
            list.add_partition(topic.as_ref(), PARTITION);
            offsets.committed_offsets(list, Timeout::After(HANG_GUARD))
        })
        .await??;

        let entry = list
            .find_partition(self.topic.as_ref(), PARTITION)
            .ok_or_else(|| eyre!("the committed offsets omit the partition"))?;
        Ok(entry.offset().to_raw().filter(|offset| *offset >= 0))
    }
}

/// Mixes ordinary records with committed and aborted transactions on one
/// partition. Compares what the consumer and the loader read with the
/// records that Kafka acknowledged.
#[tokio::test]
async fn consumer_and_loader_read_committed_records_only() -> Result<()> {
    init_test_logging();

    let (records_tx, mut records) = channel(64);
    let handler = RecordHandler {
        records: records_tx,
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
        let (loader, group_id) = built
            .take()
            .ok_or_else(|| eyre!("the loader was not built"))?;
        let fixture = Fixture::new(env.topic(), loader, &group_id).await?;
        for round in 0..common::integration_test_count_or(2).max(2) {
            fixture.round(round, &mut records).await?;
        }
        Ok(())
    }
    .await;

    env.shutdown().await;
    outcome
}

/// The offset of the first record of a round part. Each part has at least
/// one record.
fn first_offset(records: &[Record]) -> Result<Offset> {
    records
        .first()
        .map(|(offset, _)| *offset)
        .ok_or_else(|| eyre!("a round part has no record"))
}

/// Loads one offset. An unreadable offset answers the next readable offset.
/// Any other failure fails the test.
async fn load(loader: &KafkaLoader<JsonCodec>, topic: Topic, offset: Offset) -> Result<Loaded> {
    match loader.load_message(topic, PARTITION, offset).await {
        Ok(ConsumerRecord::Message(message)) => {
            Ok(Ok((message.offset(), message.payload().clone())))
        }
        Ok(ConsumerRecord::Excise(excise)) => bail!("offset {} loaded an excise", excise.offset()),
        Err(KafkaLoaderError::OffsetDeleted { next_offset, .. }) => Ok(Err(next_offset)),
        Err(error) => Err(error.into()),
    }
}
