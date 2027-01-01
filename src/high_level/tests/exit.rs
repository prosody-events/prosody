//! A process ends after its client shuts down while Kafka does not answer.

use super::*;
use crate::Topic;
use crate::high_level::backend::MemoryClientBackend;
use crate::high_level::construction::new_with_backend;
use rdkafka::mocking::MockCluster;
use std::env;
use std::future::ready;
use std::io::{BufRead, BufReader, Write, stdout};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::thread;
use std::time::Instant;
use tokio::runtime::Builder;
use tokio::sync::Notify;
use tokio::time::sleep;

/// The name of the test that the child process runs.
const CHILD_TEST: &str = "high_level::tests::exit::the_client_shuts_down_during_an_outage";

/// The line that the child prints when its shutdown starts.
const STARTED: &str = "the shutdown starts";

/// The only broker of the mock cluster.
const BROKER: i32 = 1;

/// The topic of the input and of the sends.
const TOPIC: &str = "exit";

/// The delay of each answer after the outage starts. No test waits for it.
const OUTAGE: Duration = Duration::from_hours(1);

/// The hang guard of the group join and of the first handler call.
const GUARD: Duration = Duration::from_mins(1);

/// The shutdown timeout of the partitions in the child.
const PARTITIONS: Duration = Duration::from_secs(2);

/// The bound on the exit: [`PARTITIONS`], 5 seconds for the consumer, 10
/// seconds for the peer router, a second for a transaction call, and a margin.
const BOUND: Duration = Duration::from_secs(25);

/// Holds one send, reports its call, and waits for the outage. So the
/// transaction of the call starts in the outage.
#[derive(Clone, Default)]
struct Sender {
    called: Arc<Notify>,
    outage: Arc<Notify>,
}

impl FallibleHandler for Sender {
    type Error = Infallible;
    type Output = ();
    type Payload = Value;

    fn on_message<C>(
        &self,
        context: C,
        _message: ConsumerMessage<Value>,
        _demand: DemandType,
    ) -> impl Future<Output = Result<(), Infallible>>
    where
        C: EventContext<Payload = Value>,
    {
        let held = context.send(Topic::from(TOPIC), "output", json!({}));
        async move {
            if held.is_ok() {
                self.called.notify_one();
            }
            self.outage.notified().await;
            Ok(())
        }
    }

    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand: DemandType,
    ) -> impl Future<Output = Result<(), Infallible>>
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
    ) -> impl Future<Output = Result<(), Infallible>>
    where
        C: EventContext<Payload = Value>,
    {
        ready(Ok(()))
    }

    async fn shutdown(self) {}
}

impl ClientHandler for Sender {
    type Codecs = Codecs<JsonCodec, UnitCodec>;

    fn on_query(
        &self,
        _: QueryContext<JsonCodec>,
        _: Query<Self::Payload>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        ready(Ok(()))
    }
}

/// A child process stops its client while a transactional batch waits for
/// Kafka, and Kafka never answers. The process must end within the sum of the
/// shutdown limits. The child must report one passed test, so a wrong test
/// name cannot pass.
///
/// Falsify: let a transaction call wait for the transaction timeout.
#[test]
fn a_process_ends_within_the_shutdown_limits_during_an_outage() -> Result<()> {
    let mut child = Command::new(env::current_exe()?)
        .args([
            CHILD_TEST,
            "--exact",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .stdout(Stdio::piped())
        .spawn()?;
    let output = child
        .stdout
        .take()
        .ok_or_else(|| eyre!("the child has no output"))?;
    let (sender, lines) = channel();
    thread::spawn(move || {
        BufReader::new(output)
            .lines()
            .map_while(Result::ok)
            .try_for_each(|line| sender.send(line))
    });

    // The output closes when the process ends.
    let mut deadline = Instant::now() + GUARD * 2;
    let (mut started, mut passed) = (false, false);
    let ended = loop {
        match lines.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(line) => {
                if line.contains(STARTED) {
                    started = true;
                    deadline = Instant::now() + BOUND;
                }
                passed |= line.contains("1 passed");
            }
            Err(error) => break error == RecvTimeoutError::Disconnected,
        }
    };
    if !ended {
        child.kill()?;
    }
    let status = child.wait()?;
    ensure!(started, "the child did not start its shutdown: {status}");
    ensure!(
        ended,
        "the process was alive {BOUND:?} after its shutdown started"
    );
    ensure!(status.success() && passed, "the child failed: {status}");
    Ok(())
}

/// The child of [`a_process_ends_within_the_shutdown_limits_during_an_outage`].
/// `only_selected_inputs_send_in_transactions` in `tests/transactional` proves
/// that the selected topic sends in a transaction.
#[test]
#[ignore = "a_process_ends_within_the_shutdown_limits_during_an_outage runs it"]
fn the_client_shuts_down_during_an_outage() -> Result<()> {
    // The program owns its runtime, as `tokio::main` does. The runtime waits
    // for each blocking thread when it drops.
    Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let cluster = MockCluster::new(BROKER)?;
            cluster.create_topic(TOPIC, 1, 1)?;
            let kafka = KafkaCluster::new(vec![cluster.bootstrap_servers()])?;
            let mut producer = ProducerConfiguration::builder();
            producer.source_system("exit-tests");
            let mut builders = ConsumerBuilders::new()?;
            builders
                .consumer
                .group_id("exit")
                .subscribed_topics(vec![TOPIC.to_owned()])
                .transactional_sends_from_topics(vec![TOPIC.to_owned()])
                .shutdown_timeout(PARTITIONS);
            let client = Box::pin(new_with_backend::<Sender, _>(
                MemoryClientBackend::new(),
                &kafka,
                Mode::Pipeline,
                &mut producer,
                &builders,
            ))
            .await?;
            let handler = Sender::default();
            Box::pin(client.subscribe(handler.clone())).await?;
            client
                .send(Topic::from(TOPIC), "key", json!({ "id": "1" }))
                .await?;
            timeout(GUARD, handler.called.notified()).await?;
            cluster.broker_round_trip_time(BROKER, OUTAGE)?;
            handler.outage.notify_one();
            // Let the transaction call start and wait for the broker. The
            // client has no signal for that start. If the call starts later,
            // the test proves less, but it does not fail.
            sleep(Duration::from_secs(2)).await;

            writeln!(stdout(), "{STARTED}")?;
            client.shutdown().await?;
            Ok(())
        })
}
