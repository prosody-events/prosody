//! The cost baseline of sends: a real Cassandra pipeline client under three
//! workloads with the same state change per message.
//!
//! - `Ordinary`: the handler sends one record directly and waits for it.
//! - `Empty`: the handler sends nothing, so its flush has no held send.
//! - `Held`: the handler holds one send, which the end of the attempt flushes.
//!
//! Each run counts operations outside Prosody. The Kafka transactions are the
//! control markers on the output partition: its offset span minus its data
//! records. The extra dedup writes are the dedup rows at the segment id of the
//! source partition, the key that a transaction decision would use. Neither
//! may exist for these workloads. The run also measures throughput and the
//! p99 visibility of the output to a `read_committed` reader.
//!
//! The record count comes from `INTEGRATION_TESTS`. Run the measurement alone
//! on the machine, so that other tests do not change its times.

use super::fixture::{GUARD, LEDGER, Output};
use crate::cassandra::{CassandraStore as CassandraSession, Ttl};
use crate::codec::{JsonCodec, JsonCodecError, UnitCodec};
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::deduplication::queries::DeduplicationQueries;
use crate::consumer::middleware::deduplication::{
    CassandraDeduplicationStoreProvider, DeduplicationStore, DeduplicationStoreProvider,
};
use crate::consumer::{ConsumerConfiguration, DemandType, Keyed};
use crate::error::{ClassifyError, ErrorCategory};
use crate::high_level::{CassandraHighLevelClient, ClientHandler, Codecs, ConsumerBuilders, Mode};
use crate::peer::PeerConfiguration;
use crate::producer::{ProducerConfiguration, ProducerError, ProsodyProducer};
use crate::segment::partition_segment_id;
use crate::state::StateAccessError;
use crate::state::descriptor::{CellStateError, Registered, ValueDescriptor, value_state};
use crate::test_util::kafka::{BOOTSTRAP, create_topic, delete_topic};
use crate::test_util::{TEST_RUNTIME, integration_test_count, test_cassandra_config};
use crate::timers::Trigger;
use crate::tracing::init_test_logging;
use crate::{Offset, Topic};
use color_eyre::eyre::{Result, ensure, eyre};
use futures::{StreamExt, TryStreamExt, stream};
use serde_json::{Value, json};
use std::future::ready;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::time::timeout;
use tracing::{debug, info};
use uuid::Uuid;

/// The default record count of one workload.
const RECORDS: u64 = 200;

/// The keys that the records of one workload spread over.
const KEYS: u64 = 8;

/// The concurrent sends that write the source records.
const SENDS: usize = 32;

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
    workload: Workload,
    records: u64,
    /// Settled source records per second, from the first settle to the last.
    throughput: f64,
    /// The p99 time from the send call to the `read_committed` reader.
    visibility_p99: Option<Duration>,
    /// The control markers on the output partition.
    transactions: Offset,
    /// Whether a dedup row exists at the segment id of the source.
    segment_row: bool,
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
/// send add no Kafka transaction and no dedup row at the segment id.
#[test]
fn baseline_adds_no_transactional_work() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let records = integration_test_count(RECORDS);
        for workload in [Workload::Ordinary, Workload::Empty, Workload::Held] {
            let measurement = Box::pin(measure(workload, records)).await?;
            let Measurement {
                transactions,
                segment_row,
                ..
            } = measurement;
            info!(
                workload = ?measurement.workload,
                records = measurement.records,
                throughput = measurement.throughput,
                visibility_p99 = ?measurement.visibility_p99,
                transactions,
                segment_row,
                "send baseline"
            );
            ensure!(
                transactions == 0 && !segment_row,
                "{workload:?} added transactional work: {measurement:?}"
            );
        }
        Ok(())
    })
}

/// Runs `records` source records through a fresh client for `workload`. The
/// source and output topics are deleted on every path.
async fn measure(workload: Workload, records: u64) -> Result<Measurement> {
    let source = format!("tx-source-{}", Uuid::new_v4());
    create_topic(&source, 1).await?;
    let output = Output::open().await?;
    let measured = Box::pin(run(workload, records, &source, &output)).await;
    output.close().await?;
    delete_topic(&source).await?;
    measured
}

/// Writes the source records, subscribes a client, and measures the run.
async fn run(
    workload: Workload,
    records: u64,
    source: &str,
    output: &Output,
) -> Result<Measurement> {
    let group = Uuid::new_v4().to_string();
    let source_topic = Topic::from(source);
    let client = client(source, &group).await?;
    let ledger = client.register(value_state(LEDGER)).await?;
    let (settled, mut settles) = channel(usize::try_from(records)?);
    let writer = Writer {
        workload,
        output: output.topic(),
        direct: output.producer(),
        ledger,
        settled,
    };

    stream::iter(0..records)
        .map(|seq| {
            let payload = json!({ "id": Uuid::new_v4().to_string(), "seq": seq });
            let key = format!("key-{}", seq % KEYS);
            let client = &client;
            async move { client.send(source_topic, &key, payload).await }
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
        workload,
        records,
        throughput,
        visibility_p99,
        transactions: output.span()? - Offset::try_from(sent)?,
        segment_row: segment_row(source_topic, &group).await?,
    })
}

/// A Cassandra pipeline client for `source` in consumer group `group`.
async fn client(source: &str, group: &str) -> Result<CassandraHighLevelClient<Writer>> {
    let mut producer = ProducerConfiguration::builder();
    producer
        .bootstrap_servers(vec![BOOTSTRAP.to_owned()])
        .source_system("tx-baseline");
    let mut consumer = ConsumerConfiguration::builder();
    consumer
        .bootstrap_servers(vec![BOOTSTRAP.to_owned()])
        .group_id(group)
        .probe_port(None)
        .subscribed_topics(&[source.to_owned()]);
    let consumers = ConsumerBuilders {
        consumer,
        peer: PeerConfiguration::builder()
            .bind_address(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .build()?,
        ..ConsumerBuilders::new()?
    };
    let config = test_cassandra_config();
    Ok(Box::pin(CassandraHighLevelClient::new(
        config,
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
        let (_, _, payload) = output.next().await?;
        let sent = payload
            .as_ref()
            .and_then(|payload| payload["sent_us"].as_u64())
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

/// Whether a dedup row exists at the segment id of partition 0 of `source`
/// for `group`.
async fn segment_row(source: Topic, group: &str) -> Result<bool> {
    let config = test_cassandra_config();
    let session = CassandraSession::new(&config).await?;
    let queries = Arc::new(DeduplicationQueries::new(session.session(), &config.keyspace).await?);
    let provider = CassandraDeduplicationStoreProvider::new(
        session,
        queries,
        Ttl::try_from(Duration::from_hours(1))?,
        NonZeroUsize::MIN,
    );
    let store = provider.create_store(source, 0, group);
    Ok(store.exists(partition_segment_id(source, 0, group)).await?)
}

/// Microseconds since the Unix epoch on this machine's clock.
fn now_micros() -> u64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
}
