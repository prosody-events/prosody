//! A client that stops while Kafka is unavailable releases its threads.
//!
//! The tests use the mock cluster of librdkafka, so the real producer makes
//! each call.

use super::{Owner, record};
use crate::codec::JsonCodec;
use crate::decision::limits::CLIENT;
use crate::producer::ProducerConfiguration;
use crate::producer::transaction::{KafkaFactory, TransactionConfiguration, Transactions};
use crate::telemetry::Telemetry;
use crate::{KafkaCluster, Topic};
use color_eyre::Result;
use color_eyre::eyre::ensure;
use rdkafka::mocking::MockCluster;
use rdkafka::producer::DefaultProducerContext;
use std::num::NonZeroU16;
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::thread;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::spawn;
use tokio::time::timeout;

/// The broker of the mock cluster.
const BROKER: i32 = 1;

/// The bound on the end of a runtime: one librdkafka wait of a second, and
/// the close of the producer. It is far below the transaction timeout.
const BOUND: Duration = Duration::from_secs(15);

/// The step that waits for the broker when the client stops.
#[derive(Clone, Copy, Debug)]
enum Step {
    Create,
    Commit,
    Abort,
}

/// A Tokio runtime waits for each blocking thread when it drops. The broker
/// is down, so the transaction call of the thread cannot finish.
///
/// Falsify: let one call wait for the transaction timeout, or ignore the
/// stop of the client.
#[test]
fn a_stopped_client_releases_its_thread_during_an_outage() -> Result<()> {
    for step in [Step::Create, Step::Commit, Step::Abort] {
        let (ended, end) = channel::<()>();
        let runtime = Builder::new_multi_thread().enable_all().build()?;
        let cluster = runtime.block_on(strand(step))?;
        thread::spawn(move || {
            drop(runtime);
            drop(ended);
        });
        ensure!(
            end.recv_timeout(BOUND) == Err(RecvTimeoutError::Disconnected),
            "{step:?} held the runtime after the client stopped"
        );
        drop(cluster);
    }
    Ok(())
}

/// Starts `step` on a blocking thread with the broker down, and stops the
/// client. The caller keeps the returned cluster alive.
async fn strand(step: Step) -> Result<MockCluster<'static, DefaultProducerContext>> {
    let cluster = MockCluster::new(BROKER)?;
    let kafka = KafkaCluster::new(vec![cluster.bootstrap_servers()])?;
    let config = ProducerConfiguration::builder()
        .source_system("outage-tests")
        .build(&kafka)?;
    let transactions = TransactionConfiguration {
        max_concurrent_transactions: NonZeroU16::MIN,
        timeout: Duration::from_mins(5),
        capacity: CLIENT,
    };
    let factory =
        KafkaFactory::<JsonCodec>::new(&config, &transactions, Telemetry::new().sender())?;
    let pool = Transactions::new(factory, transactions)?;
    let requester = pool.requester(Owner::default());
    let records = [record(Topic::from("outage"), "key", Some(1))];
    let reservation = pool.reserve(&records).await?;
    let ending = if matches!(step, Step::Create) {
        cluster.broker_down(BROKER)?;
        spawn(async move { drop(requester.begin(reservation).await) })
    } else {
        let lease = requester.begin(reservation).await?;
        let lease = lease
            .send(&records, drop)
            .await
            .map_err(|failed| failed.error)?;
        cluster.broker_down(BROKER)?;
        spawn(async move {
            drop(match step {
                Step::Commit => lease.commit().await,
                _ => lease.abort().await,
            });
        })
    };
    // Let the blocking call start and wait for the broker.
    drop(timeout(Duration::from_secs(2), ending).await);
    Ok(cluster)
}
