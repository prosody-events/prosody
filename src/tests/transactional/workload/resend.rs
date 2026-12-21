//! A broker abort after the decision, then a new owner that resends.
//!
//! The first owner decides one call and publishes it in one transaction. The
//! broker aborts that transaction after the decision, so the row keeps the
//! batch and the source stays uncommitted. A new owner then takes the
//! partition. Its recovery proves the abort on Kafka, sends the decided
//! records again in one transaction without a handler call, and retires the
//! row.
//!
//! The proof of the new owner reads Kafka through the outcome reader of the
//! client.

use super::super::broker::Owner;
use super::super::fixture::{Fixture, GUARD};
use super::counted::Counted;
use super::dispatch::{Factory, Writer, coordinator, finished, pool, settings, start};
use super::member::{End, Probe, Timed};
use super::reader::{ORDINARY, Ordinary, Reader, WARM, joined};
use super::{Case, REQUIRED, TRANSACTION, emit};
use crate::Topic;
use crate::decision::SegmentKey;
use crate::decision::limits::Limits;
use crate::decision::store::MemoryDecisionStore;
use crate::decision::store::{DecisionStore, DecisionWriter, Pending};
use crate::loader::{LoaderConfiguration, OutcomeReader};
use crate::otel::SpanRelation;
use crate::recovery::{Prove, Recovering, Sending};
use crate::state::manager::Recover;
use crate::test_util::TEST_RUNTIME;
use crate::test_util::kafka::BOOTSTRAP;
use crate::test_util::kafka::{create_topic, delete_topic};
use crate::timers::test_support::setup_timer_manager;
use crate::tracing::init_test_logging;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use std::collections::BTreeMap;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::task::spawn;
use tokio::time::timeout;
use uuid::Uuid;

/// The bytes of 10,000 workload outputs without padding, as CI measured them
/// with the client factory. The exact case checks that its call reserves
/// exactly the call limit, so a change of this value fails that check.
const BASE: usize = 1_748_890;

/// The transaction timeout of both owners.
const TIMEOUT: Duration = Duration::from_secs(60);

/// The event of the source partition.
const EVENT: u128 = 1;

/// 10,000 outputs whose bytes fill the 8 MiB call limit exactly.
pub(super) const EXACT: Case = Case {
    records: REQUIRED.records,
    pad: (TRANSACTION.bytes - BASE) / REQUIRED.records,
    rest: (TRANSACTION.bytes - BASE) % REQUIRED.records,
    call: REQUIRED,
};

/// What the resend run observed.
pub(super) struct Resent {
    /// The transaction of the first owner, which the broker aborted.
    pub(super) aborted: Vec<End>,
    /// The bytes that the first owner reserved for its call.
    pub(super) reserved: usize,
    /// The transactions of the recovering owner.
    pub(super) replayed: Vec<(End, usize)>,
    /// The copies of each output key that a committed reader sees.
    pub(super) copies: BTreeMap<String, usize>,
    /// Whether the dedup store records the event.
    pub(super) recorded: bool,
    /// Whether the segment row ends idle.
    pub(super) idle: bool,
    /// The handler calls of both owners.
    pub(super) calls: usize,
    /// The time from the start of the recovery to its end.
    pub(super) recovery: Duration,
}

/// Runs `case` under a broker abort after the decision, then recovers the
/// partition as a new owner that proves the abort with `prover`. The row
/// lives in `store`. The run deletes its topic on every path.
pub(super) async fn resend<P, S>(case: Case, store: S, prover: P) -> Result<Resent>
where
    P: Prove + 'static,
    S: DecisionStore + Clone,
{
    let destination = format!("tx-workload-resend-{}", Uuid::new_v4());
    create_topic(&destination, 1).await?;
    let resent = Box::pin(resend_on(case, store, prover, &destination)).await;
    delete_topic(&destination).await?;
    resent
}

/// The run of [`resend`] on `destination`.
async fn resend_on<P, S>(case: Case, store: S, prover: P, destination: &str) -> Result<Resent>
where
    P: Prove + 'static,
    S: DecisionStore + Clone,
{
    let topic = Topic::from(destination);
    let reader = Reader::open(destination)?;
    let ordinary = Ordinary::new()?;
    ordinary.send(destination, WARM).await?;
    reader.until(WARM, 1).await?;
    let read = spawn(async move { reader.until(ORDINARY, case.records + 1).await });

    let limits = case.limits()?;
    let leases = NonZeroU16::MIN;
    let fixture = Fixture::new(&format!("tx_resend_{}", Uuid::new_v4().simple()))?;
    let decisions = Counted::new(store.clone());
    let segment = SegmentKey::new("test-topic".into(), 0, &Uuid::new_v4().to_string());
    decisions.write(segment, Bytes::new()).await?;
    let calls = Arc::new(AtomicUsize::new(0));

    // The first owner: the broker aborts its transaction after the decision.
    let first = Arc::new(Probe::default());
    first.abort_next();
    let transactions = pool(limits, TIMEOUT, leases, &first)?;
    let coordinator = coordinator(limits, transactions, topic, &decisions, segment).await?;
    let writer = Writer {
        destination: topic,
        case,
        lane: 0,
        calls: calls.clone(),
    };
    let started = start(&fixture, coordinator, writer, "source-0", EVENT).await?;
    finished(started.handle).await?;
    let aborted = first.ended();
    ensure!(
        matches!(
            DecisionWriter::open(store.clone(), segment, limits)
                .await?
                .1,
            Pending::Decided(_)
        ),
        "the row lost its decision after the broker abort"
    );

    // The new owner: recovery proves the abort and resends the batch.
    let second = Arc::new(Probe::default());
    let transactions = pool(limits, TIMEOUT, leases, &second)?;
    let restarted = fixture.restarted(&format!("tx_resend_{}", Uuid::new_v4().simple()))?;
    let (_timers, timers, _shutdown) = setup_timer_manager().await?;
    let recovering: Recovering<Timed<Factory>, Owner, P, S> = Recovering::new(
        Sending::Selected(transactions),
        Owner::default(),
        prover,
        store.clone(),
        segment,
        settings(limits, topic),
        restarted.registry.clone(),
    );
    let begun = Instant::now();
    let recovered =
        recovering.recover(&restarted.cell, restarted.segment, restarted.dedup, &timers);
    timeout(GUARD, recovered)
        .await
        .map_err(|_| eyre!("the recovery never finished"))?
        .map_err(|error| eyre!("the recovery failed: {error}"))?;
    let recovery = begun.elapsed();

    ordinary.send(destination, ORDINARY).await?;
    let mut copies = BTreeMap::<String, usize>::new();
    for seen in joined(read).await? {
        if seen.key != ORDINARY {
            *copies.entry(seen.key).or_default() += 1;
        }
    }
    let idle = DecisionWriter::open(store, segment, limits).await?.1 == Pending::Idle;
    Ok(Resent {
        aborted: aborted.iter().map(|transaction| transaction.end).collect(),
        reserved: aborted.first().map_or(0, |transaction| transaction.bytes),
        replayed: (second.ended().iter())
            .map(|transaction| (transaction.end, transaction.records))
            .collect(),
        copies,
        recorded: fixture.recorded(EVENT).await?,
        idle,
        calls: calls.load(Ordering::SeqCst),
        recovery,
    })
}

/// Checks that the new owner published each output of `case` exactly once,
/// in one transaction, without a handler call, and retired the row.
pub(super) fn exactly_once(case: Case, resent: &Resent) -> Result<()> {
    ensure!(
        resent.aborted == [End::Injected],
        "the first owner ended {:?}, not one broker abort",
        resent.aborted
    );
    ensure!(
        resent.replayed == [(End::Committed, case.records)],
        "the new owner ended {:?}, not one committed transaction of {} records",
        resent.replayed,
        case.records
    );
    let extra = resent
        .copies
        .values()
        .filter(|&&copies| copies != 1)
        .count();
    if resent.copies.len() != case.records || extra > 0 {
        bail!(
            "a reader sees {} keys, {extra} of them not exactly once, not {} keys once each",
            resent.copies.len(),
            case.records
        );
    }
    ensure!(resent.recorded, "the event has no dedup record");
    ensure!(resent.idle, "the row did not retire");
    ensure!(
        resent.calls == 1,
        "the handler ran {} times, not once",
        resent.calls
    );
    emit(&[
        ("outcome", "resent".to_owned()),
        ("records", case.records.to_string()),
        ("reserved_bytes", resent.reserved.to_string()),
        ("limit_bytes", case.call.bytes.to_string()),
        ("recovery_us", resent.recovery.as_micros().to_string()),
    ])
}

/// A broker abort after the decision of 10,000 outputs, then a new owner.
/// The new owner resends the batch in one transaction, so a committed
/// reader sees each output key exactly once.
///
/// Falsify: treat a proven abort as a commit.
#[test]
fn ten_thousand_outputs_resend_once_after_a_broker_abort() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let case = Case::REQUIRED;
        let resent = resend(
            case,
            MemoryDecisionStore::default(),
            prover(case.limits()?)?,
        )
        .await?;
        exactly_once(case, &resent)
    })
}

/// The same resend for 10,000 outputs whose bytes fill the call limit
/// exactly. The call reserves exactly the limit, and the new owner resends
/// it whole.
///
/// Falsify: refuse a call at exactly its byte limit.
#[test]
fn a_call_at_its_byte_limit_resends_once_after_a_broker_abort() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let resent = resend(
            EXACT,
            MemoryDecisionStore::default(),
            prover(EXACT.limits()?)?,
        )
        .await?;
        ensure!(
            resent.reserved == EXACT.call.bytes,
            "the call reserved {} bytes, not the {} bytes of its limit",
            resent.reserved,
            EXACT.call.bytes
        );
        exactly_once(EXACT, &resent)
    })
}

/// The outcome reader of a client under `limits` on the local broker.
fn prover(limits: Limits) -> Result<OutcomeReader> {
    let config = LoaderConfiguration {
        bootstrap_servers: vec![BOOTSTRAP.to_owned()],
        group_id: "prosody-test".to_owned(),
        rack: None,
        connections_max_idle: None,
        max_permits: 1,
        cache_size: 1,
        cassandra_ttl: Duration::from_hours(1),
        seek_timeout: Duration::from_secs(5),
        discard_threshold: 0,
        message_spans: SpanRelation::default(),
        responder: None,
    };
    Ok(OutcomeReader::new(&config, limits)?)
}
