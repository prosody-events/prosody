//! The capacity of a client. The partitions of a client share it, and a
//! member reserves its share before its batch requests a producer, so no
//! lease waits for queue space. A cancelled batch returns its capacity
//! even when it still waits for a producer.

use super::broker::Broker;
use super::dispatch::{Dispatch, EVENT, Setup, sent};
use super::fixture::GUARD;
use super::oracle::Op;
use super::workload::REQUIRED;
use crate::decision::limits::{Limits, TRANSACTION};
use crate::decision::store::Pending;
use crate::producer::transaction::{TransactionConfiguration, Transactions};
use crate::state::session::sealed::StateLifecycle;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, ensure, eyre};
use serde_json::json;
use std::fmt::{self, Display, Formatter};
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::timeout;

/// Partitions of one consumer group share these limits and producers.
struct Client {
    broker: Broker,
    limits: Limits,
    transactions: Arc<Transactions<Broker>>,
}

/// Where a test cancels a member of a batch.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Point {
    /// While the batch waits for its producer.
    Checkout,
    /// While the member stages, after every record of the batch arrived.
    Decide,
}

impl Client {
    fn new(producers: NonZeroU16) -> Result<Self> {
        let broker = Broker::default();
        let limits = Limits::new(REQUIRED)?;
        let config = TransactionConfiguration {
            max_concurrent_transactions: producers,
            timeout: Duration::from_secs(10),
            capacity: limits.queue(),
        };
        let transactions = Arc::new(Transactions::new(broker.clone(), config)?);
        Ok(Self {
            broker,
            limits,
            transactions,
        })
    }

    fn setup(&self, partition: i32, sends: usize) -> Setup<'static> {
        let mut setup = Setup::new("tx_capacity", self.broker.clone());
        setup.partition = partition;
        setup.client = Some(self.transactions.clone());
        setup.limits = self.limits;
        setup.sends = sends;
        setup
    }

    /// Hold the first delivery on partition 0. Start a second batch on that
    /// partition and wait for its first member to reserve all its records.
    async fn waiting(&self, sends: usize) -> Result<(Dispatch, JoinHandle<()>)> {
        let broker = &self.broker;
        broker.deliveries().arm(1);
        let mut setup = self.setup(0, 1);
        setup.key = "first".to_owned();
        let mut first = Dispatch::start(setup).await?;
        timeout(GUARD, broker.deliveries().entered()).await?;

        first.writer.sends = sends;
        let (waiting, _) = first.other("test-key-1", EVENT + 1, None).await?;
        first.placed(2).await?;
        Ok((first, waiting))
    }

    /// Partition 1 must acquire every available slot before the first
    /// delivery on partition 0 completes.
    async fn cancel(&self, waiting: JoinHandle<()>, remaining: usize) -> Result<()> {
        let broker = &self.broker;
        let mut other = Dispatch::start(self.setup(1, remaining)).await?;
        ensure!(timeout(GUARD, self.transactions.waited(1)).await?);
        ensure!(
            broker.begins() == 1,
            "the next batch acquired a producer before the first delivery"
        );

        waiting.abort();
        ensure!(
            timeout(GUARD, waiting)
                .await?
                .is_err_and(|error| error.is_cancelled())
        );
        timeout(GUARD, &mut other.handle)
            .await
            .map_err(|_| eyre!("the second partition never acquired the cancelled capacity"))??;
        ensure!(
            broker.commits() == 1
                && broker.committed().len() == remaining
                && other.fixture.recorded(EVENT).await?,
            "the second partition did not commit all {remaining} records before the first delivery"
        );

        broker.deliveries().release();
        Ok(())
    }
}

impl Display for Point {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Checkout => "checkout",
            Self::Decide => "decide",
        })
    }
}

/// Two partitions fill the client queue. A third partition needs all
/// 10,000 slots. It must wait without a lease and publish in one transaction
/// when both earlier transactions release their reservations.
#[test]
fn the_partitions_of_a_client_share_its_capacity() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let client = Client::new(NonZeroU16::MIN.saturating_add(2))?;
        let broker = &client.broker;
        let commits = broker.hold_commits().await;
        let mut first = Dispatch::start(client.setup(0, REQUIRED.records / 2)).await?;
        timeout(GUARD, broker.committing()).await?;
        let mut second = Dispatch::start(client.setup(1, REQUIRED.records / 2)).await?;
        timeout(GUARD, broker.committing()).await?;

        let mut large = Dispatch::start(client.setup(2, REQUIRED.records)).await?;
        ensure!(
            timeout(GUARD, client.transactions.waited(1)).await?,
            "the large call never waited for capacity"
        );
        ensure!(
            broker.begins() == 2 && large.seen.prepares() == 1,
            "the large call began a transaction while it waited for queue space"
        );
        drop(commits);

        first.finished().await?;
        second.finished().await?;
        large.finished().await?;
        ensure!(
            broker.begins() == 3
                && broker.commits() == 3
                && client.transactions.reservations() == 3,
            "each partition must reserve once and commit one transaction"
        );
        ensure!(
            broker.visible() == vec![sent(); 2 * REQUIRED.records],
            "a reader did not see both prefixes and the complete large call"
        );
        ensure!(
            timeout(GUARD, client.transactions.idle()).await?,
            "a reservation remains"
        );
        Ok(())
    })
}

/// Batch A holds one producer. Batch B waits for A on the same partition.
/// If B loses its only member, the other partition can use all of B's slots
/// with the second producer before A finishes.
#[test]
fn a_cancelled_batch_releases_capacity_before_checkout() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let client = Client::new(NonZeroU16::MIN.saturating_add(1))?;
        let broker = &client.broker;
        let remaining = REQUIRED.records - 1;
        let (mut first, waiting) = client.waiting(remaining).await?;
        client.cancel(waiting, remaining).await?;

        first.finished().await?;
        ensure!(broker.begins() == 2 && broker.commits() == 2);
        ensure!(timeout(GUARD, client.transactions.idle()).await?);
        Ok(())
    })
}

/// The first member of a batch leaves before checkout. The second member
/// keeps its own slot and publishes once after the first delivery.
#[test]
fn a_cancelled_first_member_releases_capacity_before_checkout() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let client = Client::new(NonZeroU16::MIN.saturating_add(1))?;
        let (mut first, waiting) = client.waiting(TRANSACTION.records - 1).await?;
        first.writer.sends = 1;
        let (survivor, calls) = first.other("survivor", EVENT + 2, None).await?;
        first.placed(3).await?;
        client.cancel(waiting, REQUIRED.records - 2).await?;

        first.finished().await?;
        timeout(GUARD, survivor).await??;
        ensure!(*calls.borrow() == 1);
        ensure!(first.fixture.recorded(EVENT + 2).await?);
        ensure!(!first.fixture.recorded(EVENT + 1).await?);
        let records = client.broker.visible();
        let keys = records
            .iter()
            .skip(REQUIRED.records - 2)
            .map(|record| record.1.as_ref());
        ensure!(
            keys.eq(["first", "survivor"]),
            "the wrong records committed on partition 0"
        );
        ensure!(client.broker.begins() == 3 && client.broker.commits() == 3);
        ensure!(client.transactions.reservations() == 4);
        ensure!(timeout(GUARD, client.transactions.idle()).await?);
        Ok(())
    })
}

/// A member cancelled at checkout or at decide leaves its batch. The other
/// member publishes once with no second handler call. After the batch, the
/// client holds no reservation, and the cancelled member recorded nothing.
#[test]
fn a_cancelled_member_returns_its_reservation() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for point in [Point::Checkout, Point::Decide] {
            cancelled(point)
                .await
                .map_err(|error| eyre!("cancelled at {point}: {error:#}"))?;
        }
        Ok(())
    })
}

/// Cancels member B of a batch with member A at `point`.
async fn cancelled(point: Point) -> Result<()> {
    let name = format!("tx_capacity_cancelled_{point}");
    let broker = Broker::default();
    let begins = broker.hold_begins().await;
    let mut setup = Setup::new(&name, broker.clone());
    // Member A has a clean stage, so the stage hold parks only member B.
    setup.ops = Vec::new();
    let mut dispatch = Dispatch::start(setup).await?;
    let holds = dispatch.fixture.holds.clone();
    if point == Point::Decide {
        holds.stage().arm(1);
    }
    dispatch.placed(1).await?;
    let ops = [
        Op::Ledger(json!(1_i32)),
        Op::Index("event".to_owned(), json!(1_i32)),
    ];
    let (member, _) = dispatch
        .member("test-key-1", Arc::from(ops), EVENT + 1, None)
        .await?;
    dispatch.placed(2).await?;
    // At checkout, member B leaves before the batch takes its producer.
    let begins = match point {
        Point::Checkout => Some(begins),
        // At decide, member B leaves after every record of the batch
        // arrived. The stage runs beside the send, so the test waits for both.
        Point::Decide => {
            drop(begins);
            dispatch.prepared(1).await?;
            timeout(GUARD, holds.stage().entered())
                .await
                .map_err(|_| eyre!("member B never staged"))?;
            None
        }
    };
    let sends = dispatch.coordinator.inner().last_sends();
    ensure!(
        sends.strong_count() > 0,
        "the member lost its sends before cancellation"
    );
    member.abort();
    ensure!(
        member.await.is_err_and(|error| error.is_cancelled()),
        "member B finished before its cancel"
    );
    ensure!(
        sends.strong_count() == 0,
        "the batch kept the cancelled sends"
    );
    drop(begins);

    timeout(GUARD, &mut dispatch.handle)
        .await
        .map_err(|_| eyre!("member A never finished after member B was cancelled"))??;
    let calls = *dispatch.calls.borrow();
    ensure!(calls == 1, "member A ran its handler {calls} times");
    ensure!(
        broker.visible() == [sent()],
        "a reader sees {:?}, not the record of member A",
        broker.visible()
    );
    let (begun, aborted) = match point {
        Point::Checkout => (1, 0),
        Point::Decide => (2, 1),
    };
    ensure!(
        broker.begins() == begun && broker.aborts() == aborted && broker.commits() == 1,
        "{} transactions made {} aborts and {} commits, not {begun}, {aborted} and 1",
        broker.begins(),
        broker.aborts(),
        broker.commits()
    );
    let idle = timeout(GUARD, dispatch.coordinator.inner().transactions().idle()).await;
    ensure!(
        idle.is_ok_and(|idle| idle),
        "the reservation of member B never returned"
    );
    ensure!(
        !dispatch.fixture.recorded(EVENT + 1).await?,
        "member B recorded its dedup id"
    );
    ensure!(
        dispatch.pending().await? == Pending::Idle,
        "the batch did not clear the row"
    );
    Ok(())
}

/// A state handle can outlive the cancelled dispatch. It must release
/// the prepared transaction even when the stage never finishes.
#[tokio::test]
async fn a_retained_session_releases_the_cancelled_transaction() -> Result<()> {
    init_test_logging();
    let broker = Broker::default();
    let mut setup = Setup::new("tx_capacity_retained", broker.clone());
    setup.parked_stages = 1;
    let dispatch = Dispatch::start(setup).await?;
    timeout(GUARD, dispatch.fixture.holds.stage().entered()).await?;
    dispatch.prepared(1).await?;
    ensure!(
        dispatch.session.publishing(),
        "the session never took the transaction"
    );

    dispatch.handle.abort();
    ensure!(
        dispatch
            .handle
            .await
            .is_err_and(|error| error.is_cancelled()),
        "the dispatch ended before cancellation"
    );
    ensure!(
        !dispatch.session.publishing(),
        "the retained session kept the prepared transaction"
    );
    let client = dispatch.coordinator.inner().transactions();
    ensure!(
        timeout(GUARD, client.idle()).await?,
        "the reservation remains"
    );
    ensure!(
        broker.aborts() == 1 && broker.commits() == 0,
        "the batch did not abort once"
    );
    ensure!(
        !dispatch.fixture.recorded(EVENT).await?,
        "the cancelled event recorded its ID"
    );
    Ok(())
}
