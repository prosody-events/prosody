//! The cost baseline of sends: a Cassandra pipeline client under three
//! workloads with the same state change per message.
//!
//! - `Ordinary`: the handler sends one record directly and waits for it.
//! - `Empty`: the handler sends nothing, so its flush has no held send.
//! - `Held`: the handler holds one send, which the end of the attempt flushes.
//!
//! Each run counts the Kafka transactions on the output partition: its offset
//! span minus its data records, which is the count of control markers. None
//! may exist for these workloads. The run also measures throughput and the
//! p99 visibility of the output to a `read_committed` reader.
//!
//! The record count comes from `INTEGRATION_TESTS`. Run the measurement alone
//! on the machine, so that other tests do not change its times.

#![recursion_limit = "512"]

use crate::common::kafka::{BOOTSTRAP, create_topic_with_partitions};
use crate::common::{TEST_RUNTIME, integration_test_count_or, test_cassandra_config};
use color_eyre::eyre::{Result, ensure, eyre};
use futures::{StreamExt, TryStreamExt, stream};
use prosody::JsonCodec;
use prosody::Topic;
use prosody::admin::ProsodyAdminClient;
use prosody::codec::{JsonCodecError, UnitCodec};
use prosody::consumer::event_context::{EventContext, StateAccessError};
use prosody::consumer::message::ConsumerMessage;
use prosody::consumer::middleware::FallibleHandler;
use prosody::consumer::{ConsumerConfiguration, DemandType, Keyed};
use prosody::error::{ClassifyError, ErrorCategory};
use prosody::high_level::mode::Mode;
use prosody::high_level::{CassandraHighLevelClient, ClientHandler, Codecs, ConsumerBuilders};
use prosody::producer::{ProducerConfiguration, ProducerError, ProsodyProducer};
use prosody::state::descriptor::{CellStateError, Registered, ValueDescriptor, value_state};
use prosody::telemetry::Telemetry;
use prosody::timers::Trigger;
use prosody::tracing::init_test_logging;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::{Message, Offset as KafkaOffset, TopicPartitionList};
use serde_json::{Value, json};
use std::future::{Future, ready};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::task::block_in_place;
use tokio::time::timeout;
use tracing::{debug, info};
use uuid::Uuid;

mod common;

/// The default record count of one workload.
const RECORDS: u64 = 200;

/// The keys that the records of one workload spread over.
const KEYS: u64 = 8;

/// The concurrent sends that write the source records.
const SENDS: usize = 32;

/// The hang-guard of each wait. It detects a hang and is never the assertion.
const GUARD: Duration = Duration::from_mins(1);

/// How a handler call sends its output record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Workload {
    Ordinary,
    Empty,
    Held,
}

/// The handler of the baseline: one ledger write and the send of its
/// workload.
#[derive(Clone)]
struct Writer {
    workload: Workload,
    output: Topic,
    direct: ProsodyProducer<JsonCodec>,
    ledger: Registered<ValueDescriptor>,
    settled: Sender<Instant>,
}

/// The measurements of one workload.
#[derive(Debug)]
struct Measurement {
    /// Settled source records per second, from the first settle to the last.
    throughput: f64,
    /// The p99 time from the send call to the `read_committed` reader.
    visibility_p99: Option<Duration>,
    /// The control markers on the output partition.
    transactions: i64,
}

/// The output partition and a reader of it that sees only committed records.
struct Output {
    topic: Topic,
    admin: &'static ProsodyAdminClient,
    reader: StreamConsumer,
}

/// A failure of the baseline handler.
#[derive(Debug, Error)]
enum WriterError {
    #[error(transparent)]
    Access(#[from] StateAccessError),
    #[error(transparent)]
    Ledger(#[from] CellStateError<JsonCodecError>),
    #[error(transparent)]
    Direct(#[from] ProducerError<JsonCodecError>),
    #[error("the held send failed with a {0:?} error")]
    Held(ErrorCategory),
}

impl FallibleHandler for Writer {
    type Error = WriterError;
    type Output = ();
    type Payload = Value;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Value>,
        _demand: DemandType,
    ) -> Result<(), WriterError>
    where
        C: EventContext<Payload = Value>,
    {
        let seq = message.payload()["seq"].clone();
        context
            .state(self.ledger)?
            .set(json!({ "seq": seq }))
            .await?;
        let payload = json!({ "seq": seq, "sent_us": now_micros() });
        let key = message.key();
        match self.workload {
            Workload::Empty => {}
            Workload::Ordinary => self.direct.send([], self.output, key, payload).await?,
            Workload::Held => context
                .send(self.output, key, payload)
                .map_err(|error| WriterError::Held(error.classify_error()))?,
        }
        Ok(())
    }

    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand: DemandType,
    ) -> impl Future<Output = Result<(), WriterError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Ok(()))
    }

    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand: DemandType,
    ) -> impl Future<Output = Result<(), WriterError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Ok(()))
    }

    async fn after_commit<C>(&self, _context: C, _result: Result<(), WriterError>)
    where
        C: EventContext<Payload = Value>,
    {
        if let Err(error) = self.settled.send(Instant::now()).await {
            debug!(%error, "the measurement stopped before this settle");
        }
    }

    async fn shutdown(self) {}
}

impl ClientHandler for Writer {
    type Codecs = Codecs<JsonCodec, UnitCodec>;
}

impl Output {
    /// Creates a one-partition output topic and a `read_committed` reader of
    /// it from the start.
    async fn open() -> Result<Self> {
        let (topic, admin) = create_topic_with_partitions(1).await?;
        let reader: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", BOOTSTRAP)
            .set("group.id", Uuid::new_v4().to_string())
            .set("enable.auto.commit", "false")
            .set("isolation.level", "read_committed")
            .create()?;
        let mut assignment = TopicPartitionList::new();
        assignment.add_partition_offset(&topic, 0, KafkaOffset::Beginning)?;
        reader.assign(&assignment)?;
        Ok(Self {
            topic,
            admin,
            reader,
        })
    }

    /// Reads the payload of the next committed record.
    async fn next(&self) -> Result<Value> {
        let message = timeout(GUARD, self.reader.recv())
            .await
            .map_err(|_| eyre!("no output record arrived"))??;
        let bytes = message
            .payload()
            .ok_or_else(|| eyre!("an output record has no payload"))?;
        Ok(serde_json::from_slice(bytes)?)
    }

    /// The offset span of the partition: its data records plus its control
    /// markers.
    fn span(&self) -> Result<i64> {
        let (low, high) = block_in_place(|| self.reader.fetch_watermarks(&self.topic, 0, GUARD))?;
        Ok(high - low)
    }

    /// Deletes the output topic.
    async fn close(self) -> Result<()> {
        Ok(self.admin.delete_topic(&self.topic).await?)
    }
}

impl ClassifyError for WriterError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Access(error) => error.classify_error(),
            Self::Ledger(error) => error.classify_error(),
            Self::Direct(error) => error.classify_error(),
            Self::Held(category) => *category,
        }
    }
}

/// Measures each workload in turn. Ordinary sends, an empty flush, and a held
/// send add no Kafka transaction.
#[test]
fn baseline_adds_no_transactions() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let records = integration_test_count_or(RECORDS);
        for workload in [Workload::Ordinary, Workload::Empty, Workload::Held] {
            let measurement = Box::pin(measure(workload, records)).await?;
            info!(
                ?workload,
                records,
                throughput = measurement.throughput,
                visibility_p99 = ?measurement.visibility_p99,
                transactions = measurement.transactions,
                "send baseline"
            );
            ensure!(
                measurement.transactions == 0,
                "{workload:?} added Kafka transactions: {measurement:?}"
            );
        }
        Ok(())
    })
}

/// Runs `records` source records through a fresh client for `workload`. The
/// source and output topics are deleted on every path.
async fn measure(workload: Workload, records: u64) -> Result<Measurement> {
    let (source, admin) = create_topic_with_partitions(1).await?;
    let output = Output::open().await?;
    let measured = Box::pin(run(workload, records, source, &output)).await;
    output.close().await?;
    admin.delete_topic(&source).await?;
    measured
}

/// Writes the source records, subscribes a client, and measures the run.
async fn run(
    workload: Workload,
    records: u64,
    source: Topic,
    output: &Output,
) -> Result<Measurement> {
    let client = client(source).await?;
    let ledger = client.register(value_state("tx_ledger")).await?;
    let (settled, mut settles) = channel(usize::try_from(records)?);
    let writer = Writer {
        workload,
        output: output.topic,
        direct: ProsodyProducer::new(
            &ProducerConfiguration::builder()
                .bootstrap_servers(vec![BOOTSTRAP.to_owned()])
                .source_system("tx-baseline-direct")
                .build()?,
            Telemetry::new().sender(),
        )?,
        ledger,
        settled,
    };

    stream::iter(0..records)
        .map(|seq| {
            let payload = json!({ "id": Uuid::new_v4().to_string(), "seq": seq });
            let key = format!("key-{}", seq % KEYS);
            let client = &client;
            async move { client.send(source, &key, payload).await }
        })
        .buffer_unordered(SENDS)
        .try_collect::<()>()
        .await?;

    let measured = async {
        client.subscribe(writer).await?;
        let throughput = throughput(&mut settles, records).await?;
        let visibility_p99 = match workload {
            Workload::Empty => None,
            Workload::Ordinary | Workload::Held => Some(visibility_p99(output, records).await?),
        };
        Ok::<_, color_eyre::Report>((throughput, visibility_p99))
    }
    .await;
    client.unsubscribe().await?;
    client.shutdown().await?;
    let (throughput, visibility_p99) = measured?;

    let sent = if workload == Workload::Empty {
        0
    } else {
        records
    };
    Ok(Measurement {
        throughput,
        visibility_p99,
        transactions: output.span()? - i64::try_from(sent)?,
    })
}

/// A Cassandra pipeline client for `source`, in a fresh consumer group.
async fn client(source: Topic) -> Result<CassandraHighLevelClient<Writer>> {
    let mut producer = ProducerConfiguration::builder();
    producer
        .bootstrap_servers(vec![BOOTSTRAP.to_owned()])
        .source_system("tx-baseline");
    let mut consumer = ConsumerConfiguration::builder();
    consumer
        .bootstrap_servers(vec![BOOTSTRAP.to_owned()])
        .group_id(Uuid::new_v4().to_string())
        .probe_port(None)
        .subscribed_topics(&[source.to_string()]);
    let consumers = ConsumerBuilders {
        consumer,
        peer: common::test_peer_config()?,
        ..ConsumerBuilders::new()?
    };
    Ok(Box::pin(CassandraHighLevelClient::new(
        test_cassandra_config(),
        Mode::Pipeline,
        &mut producer,
        &consumers,
    ))
    .await?)
}

/// Waits for `records` settles. Returns the settles per second from the
/// first settle to the last.
async fn throughput(settles: &mut Receiver<Instant>, records: u64) -> Result<f64> {
    let mut first = None;
    let mut last = Instant::now();
    for _ in 0..records {
        last = timeout(GUARD, settles.recv())
            .await
            .map_err(|_| eyre!("a source record never settled"))?
            .ok_or_else(|| eyre!("the handler stopped"))?;
        first.get_or_insert(last);
    }
    let elapsed = last.duration_since(first.unwrap_or(last)).as_secs_f64();
    let intervals = f64::from(u32::try_from(records.saturating_sub(1))?);
    Ok(intervals / elapsed.max(f64::MIN_POSITIVE))
}

/// Reads `records` output records and returns the p99 time from each send
/// call to the reader.
async fn visibility_p99(output: &Output, records: u64) -> Result<Duration> {
    let mut latencies = Vec::with_capacity(usize::try_from(records)?);
    for _ in 0..records {
        let sent = output.next().await?["sent_us"]
            .as_u64()
            .ok_or_else(|| eyre!("an output record has no send time"))?;
        latencies.push(Duration::from_micros(now_micros().saturating_sub(sent)));
    }
    latencies.sort_unstable();
    let rank = latencies
        .len()
        .saturating_mul(99)
        .div_ceil(100)
        .saturating_sub(1);
    latencies
        .get(rank)
        .copied()
        .ok_or_else(|| eyre!("no output record"))
}

/// Microseconds since the Unix epoch on this machine's clock.
fn now_micros() -> u64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
}
