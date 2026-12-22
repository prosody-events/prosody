//! The cost baseline of sends: a pipeline client under five workloads with
//! the same state change per message.
//!
//! - `Ordinary`: the handler sends one record directly and waits for it.
//! - `Empty`: the handler sends nothing, so its flush has no held send.
//! - `Held`: the handler holds one send, which the end of the attempt flushes.
//! - `Transactional`: the handler holds one send for a selected input topic.
//! - `Commit`: a context commit publishes the held send before the handler
//!   returns.
//!
//! Only selected inputs must produce Kafka transaction markers. A control
//! run first commits one transaction with a raw producer, which proves that the
//! count sees a marker. Each run also measures throughput and the p99
//! visibility of the output to a `read_committed` reader.
//!
//! The timed window starts at the first settle, so topic creation and the
//! consumer group join stay outside it. A discarded warm-up run first opens
//! the connections and prepares the statements of the process.
//!
//! The record count comes from `INTEGRATION_TESTS`. Run the measurement alone
//! on the machine, so that other tests do not change its times. Set
//! `PROSODY_LOG=transactional=info` to see the numbers.

use crate::common::client::pipeline_with_transactions;
use crate::common::kafka::{BOOTSTRAP, create_topic_with_partitions};
use crate::common::receive::expect_event;
use crate::common::{TEST_RUNTIME, integration_test_count_or};
use crate::output::{GUARD, Output};
use color_eyre::eyre::{Result, bail, ensure, eyre};
use futures::future::try_join;
use futures::{StreamExt, TryStreamExt, stream};
use prosody::batch::FlushError;
use prosody::codec::{JsonCodecError, UnitCodec};
use prosody::consumer::event_context::{EventContext, StateAccessError};
use prosody::consumer::message::ConsumerMessage;
use prosody::consumer::middleware::FallibleHandler;
use prosody::consumer::{DemandType, Keyed};
use prosody::error::{ClassifyError, ErrorCategory};
use prosody::high_level::{CassandraHighLevelClient, ClientHandler, Codecs};
use prosody::producer::{ProducerConfiguration, ProducerError, ProsodyProducer};
use prosody::state::StoreOutcome;
use prosody::state::descriptor::{CellStateError, Registered, ValueDescriptor, value_state};
use prosody::telemetry::Telemetry;
use prosody::timers::Trigger;
use prosody::tracing::init_test_logging;
use prosody::{JsonCodec, Topic};
use rdkafka::config::ClientConfig;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::future::{Future, ready};
use std::slice::from_ref;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::task::block_in_place;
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
    Transactional,
    Commit,
}

/// The handler of the baseline: one ledger write and the send of its
/// workload.
#[derive(Clone)]
struct Writer {
    workload: Workload,
    output: Topic,
    direct: ProsodyProducer<JsonCodec>,
    ledger: Registered<ValueDescriptor>,
    settled: Sender<Settle>,
}

/// The end of one handler call: its settle time, or the category of its
/// error.
type Settle = Result<Instant, ErrorCategory>;

/// The measurements of one workload.
#[derive(Debug)]
struct Measurement {
    /// Settled source records per second, from the first settle to the last.
    throughput: f64,
    /// The p99 time from the send call to the `read_committed` reader.
    visibility_p99: Option<Duration>,
    /// The transaction markers on the output partition.
    markers: i64,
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
        if message.payload()["check"] == true {
            assert!(
                context.state(self.ledger)?.get().await?.is_none(),
                "a rejected send promoted state"
            );
        }
        context
            .state(self.ledger)?
            .set(json!({ "seq": seq }))
            .await?;
        let reject = message.payload()["reject"] == true;
        let payload = if reject {
            json!({"body":"x".repeat(2<<20)})
        } else {
            json!({ "seq": seq, "sent_us": now_micros() })
        };
        let key = message.key();
        match self.workload {
            Workload::Empty => {}
            Workload::Ordinary => self.direct.send([], self.output, key, payload).await?,
            Workload::Held | Workload::Transactional | Workload::Commit => context
                .send(self.output, key, payload)
                .map_err(|error| WriterError::Held(error.classify_error()))?,
        }
        if self.workload == Workload::Commit {
            let ledger = context.state(self.ledger)?;
            assert!(matches!(
                ledger.commit().await,
                Err(CellStateError::Access(StateAccessError::Flush(
                    FlushError::HeldSends
                )))
            ));
            if reject {
                assert!(context.commit().await.is_err());
                return Ok(());
            }
            context.commit().await?;
            assert_eq!(ledger.commit().await?, StoreOutcome::NoOp);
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

    async fn after_commit<C>(&self, _context: C, result: Result<(), WriterError>)
    where
        C: EventContext<Payload = Value>,
    {
        let settle = result
            .map(|()| Instant::now())
            .map_err(|error| error.classify_error());
        if let Err(error) = self.settled.send(settle).await {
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

/// Measures each workload in turn, after a warm-up run that it discards.
/// Ordinary sends, an empty flush, and a held send add no Kafka transaction.
#[test]
fn baseline_adds_no_transactions() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let control = Box::pin(control_markers()).await?;
        ensure!(
            control == 1,
            "the count saw {control} markers of one transaction"
        );

        let records = integration_test_count_or(RECORDS);
        Box::pin(measure(Workload::Held, RECORDS)).await?;
        for workload in [Workload::Ordinary, Workload::Empty, Workload::Held] {
            let measurement = Box::pin(measure(workload, records)).await?;
            info!(
                ?workload,
                records,
                throughput = measurement.throughput,
                visibility_p99 = ?measurement.visibility_p99,
                markers = measurement.markers,
                "send baseline"
            );
            ensure!(
                measurement.markers == 0,
                "{workload:?} added Kafka transactions: {measurement:?}"
            );
        }
        Ok(())
    })
}

/// Each selected message has exactly one output. Kafka commits at least one
/// transaction.
#[test]
fn prop_transaction_pipeline_covers_each_source() -> Result<()> {
    init_test_logging();
    let records = integration_test_count_or(RECORDS);
    for workload in [Workload::Transactional, Workload::Commit] {
        let measured = TEST_RUNTIME.block_on(Box::pin(measure(workload, records)))?;
        ensure!(
            (1..=i64::try_from(records)?).contains(&measured.markers),
            "{measured:?}"
        );
        info!(?workload, ?measured, "transactional sends");
    }
    Ok(())
}

/// Commits one record in one transaction with a raw producer, and counts the
/// markers on its partition.
async fn control_markers() -> Result<i64> {
    let mut output = Output::open().await?;
    let counted = async {
        let topic = output.topic.to_string();
        block_in_place(|| {
            let producer: BaseProducer = ClientConfig::new()
                .set("bootstrap.servers", BOOTSTRAP)
                .set("transactional.id", &topic)
                .create()?;
            producer.init_transactions(GUARD)?;
            producer.begin_transaction()?;
            producer
                .send(
                    BaseRecord::to(&topic)
                        .partition(0)
                        .key("control")
                        .payload("{}"),
                )
                .map_err(|(error, _)| error)?;
            producer.commit_transaction(GUARD)?;
            Ok::<_, color_eyre::Report>(())
        })?;
        output.markers().await
    }
    .await;
    let closed = output.close().await;
    let markers = counted?;
    closed?;
    Ok(markers)
}

/// Runs `records` source records through a fresh client for `workload`. The
/// source and output topics are deleted on every path that creates them.
async fn measure(workload: Workload, records: u64) -> Result<Measurement> {
    let (source, admin) = create_topic_with_partitions(1).await?;
    let measured: Result<Measurement> = async {
        let mut output = Output::open().await?;
        let measured = Box::pin(run(workload, records, source, &mut output)).await;
        let closed = output.close().await;
        let measured = measured?;
        closed?;
        Ok(measured)
    }
    .await;
    let deleted = admin.delete_topic(&source).await;
    let measured = measured?;
    deleted?;
    Ok(measured)
}

/// Writes the source records, runs a client over them, and counts the
/// markers after the client stops.
async fn run(
    workload: Workload,
    records: u64,
    source: Topic,
    output: &mut Output,
) -> Result<Measurement> {
    let selected = if matches!(workload, Workload::Transactional | Workload::Commit) {
        from_ref(&source)
    } else {
        &[]
    };
    let client = pipeline_with_transactions::<Writer>(&[source], selected).await?;
    let timed = Box::pin(timed(&client, workload, records, source, output)).await;
    let stopped = client.shutdown().await;
    let (throughput, visibility_p99) = timed?;
    stopped?;
    let markers = output.markers().await?;
    if matches!(workload, Workload::Transactional | Workload::Commit) {
        ensure!(output.read == i64::try_from(records)? + 1);
    }
    Ok(Measurement {
        throughput,
        visibility_p99,
        markers,
    })
}

/// Writes the source records, subscribes `client`, and returns the
/// throughput and the p99 visibility.
async fn timed(
    client: &CassandraHighLevelClient<Writer>,
    workload: Workload,
    records: u64,
    source: Topic,
    output: &mut Output,
) -> Result<(f64, Option<Duration>)> {
    let (writer, mut settles) = writer(client, workload, records, output.topic).await?;
    stream::iter(0..records)
        .map(|seq| {
            let payload = json!({ "id": Uuid::new_v4().to_string(), "seq": seq });
            let key = format!("key-{}", seq % KEYS);
            async move { client.send(source, &key, payload).await }
        })
        .buffer_unordered(SENDS)
        .try_collect::<()>()
        .await?;

    client.subscribe(writer).await?;
    let visibility = async {
        match workload {
            Workload::Empty => Ok(None),
            Workload::Ordinary | Workload::Held | Workload::Transactional | Workload::Commit => {
                Ok(Some(visibility_p99(output, records).await?))
            }
        }
    };
    try_join(throughput(&mut settles, records), visibility).await
}

/// Waits for `records` settles. Returns the settles per second from the
/// first settle to the last. Fails on a handler call that failed.
async fn throughput(settles: &mut Receiver<Settle>, records: u64) -> Result<f64> {
    let mut first = None;
    let mut last = Instant::now();
    for _ in 0..records {
        last = match expect_event(settles, GUARD).await? {
            Ok(at) => at,
            Err(category) => bail!("a handler call failed with a {category:?} error"),
        };
        first.get_or_insert(last);
    }
    let elapsed = last.duration_since(first.unwrap_or(last)).as_secs_f64();
    let intervals = f64::from(u32::try_from(records.saturating_sub(1))?);
    Ok(intervals / elapsed.max(f64::MIN_POSITIVE))
}

/// Reads `records` output records and returns the p99 time from each send
/// call to the reader. Fails unless each source record has one output.
async fn visibility_p99(output: &mut Output, records: u64) -> Result<Duration> {
    let mut latencies = Vec::with_capacity(usize::try_from(records)?);
    let mut seqs = BTreeSet::new();
    for _ in 0..records {
        let (_, payload) = output.next().await?;
        let sent = payload["sent_us"]
            .as_u64()
            .ok_or_else(|| eyre!("an output record has no send time"))?;
        latencies.push(Duration::from_micros(now_micros().saturating_sub(sent)));
        seqs.insert(payload["seq"].as_u64());
    }
    ensure!(
        seqs.len() == latencies.len(),
        "the reader saw {} distinct records of {records}",
        seqs.len()
    );
    ensure!(seqs.into_iter().eq((0..records).map(Some)));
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

async fn writer(
    client: &CassandraHighLevelClient<Writer>,
    workload: Workload,
    records: u64,
    output: Topic,
) -> Result<(Writer, Receiver<Settle>)> {
    let ledger = client.register(value_state("tx_ledger")).await?;
    let (settled, settles) = channel(usize::try_from(records)?);
    let writer = Writer {
        workload,
        output,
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

    Ok((writer, settles))
}

mod rejection;
