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
//! client. A probe holds the commit of the resend open, so the run measures
//! the delay of an ordinary record behind it and on a control topic.
//!
//! After recovery, the source message comes again to the new owner. Its dedup
//! filter skips the message, and the source commits only then.

use super::super::broker::Owner;
use super::super::fixture::{Fixture, GUARD};
use super::super::oracle::{State, expect};
use super::counted::Counted;
use super::dispatch::{
    EVENT, Factory, KEY, Writer, call, coordinator, finished, pool, rss, settings, start,
};
use super::member::{End, Probe, Timed, Transaction};
use super::reader::{ORDINARY, Ordinary, Reader, Seen, WARM, delay, joined};
use super::tests::outputs;
use super::{Case, REQUIRED, TRANSACTION, emit};
use crate::Topic;
use crate::decision::limits::Limits;
use crate::decision::store::{
    CassandraDecisionStore, DecisionStore, DecisionWriter, MemoryDecisionStore, Pending,
};
use crate::decision::{Decision, RecordFingerprint, SegmentKey};
use crate::loader::{LoaderConfiguration, OutcomeReader};
use crate::otel::SpanRelation;
use crate::recovery::{Prove, Recovering, Sending};
use crate::state::manager::Recover;
use crate::test_util::kafka::{BOOTSTRAP, create_topic, delete_topic};
use crate::test_util::{TEST_KEYSPACE, TEST_RUNTIME, test_cassandra_store};
use crate::timers::test_support::setup_timer_manager;
use crate::tracing::init_test_logging;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use std::fmt::Display;
use std::future::Future;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::SyncSender;
use std::time::{Duration, Instant};
use tokio::task::{JoinHandle, spawn};
use tokio::time::timeout;
use tokio::{pin, select};
use uuid::Uuid;

/// The bytes of 10,000 workload outputs without padding, as CI measured them
/// with the client factory. The exact case checks that its call reserves
/// exactly the call limit, so a change of this value fails that check.
const BASE: usize = 1_748_890;

/// The transaction timeout of both owners.
const TIMEOUT: Duration = Duration::from_secs(60);

/// 10,000 outputs whose bytes fill the 8 MiB call limit exactly.
const EXACT: Case = Case {
    records: REQUIRED.records,
    pad: (TRANSACTION.bytes - BASE) / REQUIRED.records,
    rest: (TRANSACTION.bytes - BASE) % REQUIRED.records,
    call: REQUIRED,
};

/// What the resend run observed.
struct Resent {
    /// The transactions of the first owner. The broker aborted the first.
    aborted: Vec<Transaction>,
    /// The transactions of the recovering owner.
    replayed: Vec<Transaction>,
    /// The outputs that a committed reader saw, in offset order.
    read: Vec<Seen>,
    /// The committed state of both collections.
    state: State,
    /// The state that the call leaves when it commits.
    expected: State,
    /// Whether the dedup store records the event before the source message
    /// comes again.
    recorded: bool,
    /// The committed source offset of the first owner after the abort, and
    /// of the new owner after the source message came again.
    source: [Option<i64>; 2],
    /// Whether the segment row ends idle.
    idle: bool,
    /// The handler calls of both owners.
    calls: usize,
    /// The original decision.
    decision: Bytes,
    /// Each decision that recovery saved.
    replacements: Vec<Bytes>,
    /// From the start of recovery to the begin of the resend: the proof of
    /// the abort and the reservation.
    proved: Duration,
    /// From the start to the end of recovery.
    recovery: Duration,
    /// The delay of an ordinary record behind the resend.
    ordinary: Duration,
    /// The delay of an ordinary record on the control topic.
    control: Duration,
    /// Resident memory in KiB: before the call, after the abort, while the
    /// resend is open, and after recovery.
    rss: [u64; 4],
}

/// A broker abort after the decision of 10,000 outputs, then a new owner.
/// The new owner resends the batch in one transaction, so a committed
/// reader sees each output key exactly once, in call order. Both
/// collections hold the state of the call.
///
/// Falsify: treat a proven abort as a commit, keep the aborted offsets in
/// the replacement decision, or let the dedup filter miss the source message.
#[test]
fn ten_thousand_outputs_resend_once_after_a_broker_abort() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let case = Case::REQUIRED;
        let store = MemoryDecisionStore::default();
        let resent = Box::pin(resend(case, store, prover(case.limits()?)?)).await?;
        exactly_once(case, &resent)
    })
}

/// The same resend with the segment row in Cassandra. The row keeps the
/// decision across the owners, and the new owner retires it there.
///
/// Falsify: treat a proven abort as a commit.
#[test]
fn ten_thousand_outputs_resend_once_through_cassandra() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let case = Case::REQUIRED;
        let shared = test_cassandra_store().await?.clone();
        let store = CassandraDecisionStore::new(shared, TEST_KEYSPACE).await?;
        let resent = Box::pin(resend(case, store, prover(case.limits()?)?)).await?;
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
        let store = MemoryDecisionStore::default();
        let resent = Box::pin(resend(EXACT, store, prover(EXACT.limits()?)?)).await?;
        let reserved = resent.aborted.first().map_or(0, |aborted| aborted.bytes);
        ensure!(
            reserved == EXACT.call.bytes,
            "the call reserved {reserved} bytes, not the {} bytes of its limit",
            EXACT.call.bytes
        );
        exactly_once(EXACT, &resent)
    })
}

/// Runs `case` under a broker abort after the decision, then recovers the
/// partition as a new owner that proves the abort with `prover`. The row
/// lives in `store`. The run deletes its topics on every path.
async fn resend<P, S>(case: Case, store: S, prover: P) -> Result<Resent>
where
    P: Prove + 'static,
    S: DecisionStore + Clone,
{
    let destination = format!("tx-workload-resend-{}", Uuid::new_v4());
    let control = format!("tx-workload-resend-control-{}", Uuid::new_v4());
    create_topic(&destination, 1).await?;
    create_topic(&control, 1).await?;
    let resent = Box::pin(resend_on(case, store, prover, &destination, &control)).await;
    delete_topic(&destination).await?;
    delete_topic(&control).await?;
    resent
}

/// The run of [`resend`] on `destination`, with `control` as the control
/// topic.
async fn resend_on<P, S>(
    case: Case,
    store: S,
    prover: P,
    destination: &str,
    control: &str,
) -> Result<Resent>
where
    P: Prove + 'static,
    S: DecisionStore + Clone,
{
    let topic = Topic::from(destination);
    let ordinary = Ordinary::new()?;
    let (outputs, control_read) = (Reader::open(destination)?, Reader::open(control)?);
    for (topic, reader) in [(destination, &outputs), (control, &control_read)] {
        ordinary.send(topic, WARM).await?;
        reader.until(WARM, 1).await?;
    }

    let limits = case.limits()?;
    let leases = NonZeroU16::MIN;
    let fixture = Fixture::new(&format!("tx_resend_{}", Uuid::new_v4().simple()))?;
    let segment = SegmentKey::new("test-topic".into(), 0, &Uuid::new_v4().to_string());
    let calls = Arc::new(AtomicUsize::new(0));
    let before = rss()?;
    let writer = Writer {
        destination: topic,
        case,
        lane: 0,
        calls: calls.clone(),
    };
    let (first, decision, aborted_source) = abort_first(
        &fixture,
        writer.clone(),
        Counted::new(store.clone()),
        segment,
    )
    .await?;
    let aborted = rss()?;

    // The new owner: recovery proves the abort and resends the batch. The
    // commit of the resend waits while the ordinary records go out.
    let second = Arc::new(Probe::default());
    let release = second.hold_commit();
    let transactions = pool(limits, TIMEOUT, leases, &second)?;
    let restarted = fixture.restarted(&format!("tx_resend_{}", Uuid::new_v4().simple()))?;
    let (_timers, timers, _shutdown) = setup_timer_manager().await?;
    let recovered_store = Counted::new(store.clone());
    let recovering: Recovering<Timed<Factory>, Owner, P, Counted<S>> = Recovering::new(
        Sending::Selected(transactions.clone()),
        Owner::default(),
        prover,
        recovered_store.clone(),
        segment,
        settings(limits),
        restarted.registry.clone(),
    );
    let read = spawn(async move { outputs.until(ORDINARY, case.records + 1).await });
    let control_read = spawn(async move { control_read.until(ORDINARY, 1).await });

    let begun = Instant::now();
    let recover = recovering.recover(&restarted.cell, restarted.segment, restarted.dedup, &timers);
    let topics = [destination, control];
    let behind = behind(recover, &second, release, &ordinary, topics, control_read);
    let (open, sent, control) = timeout(GUARD, behind)
        .await
        .map_err(|_| eyre!("the recovery never finished"))??;
    let recovery = begun.elapsed();

    let mut read = joined(read).await?;
    let ordinary = delay(&read, sent)?;
    read.retain(|seen| seen.key != ORDINARY);
    let replayed = second.ended();
    let to_resend = replayed.first().map_or(Duration::ZERO, |transaction| {
        transaction.begun.saturating_duration_since(begun)
    });
    let expected = expect([&call(case)]);
    let recorded = fixture.recorded(EVENT).await?;
    let idle = DecisionWriter::open(store, segment, limits).await?.1 == Pending::Idle;
    let replacements = recovered_store.log().decisions().cloned().collect();

    // The source message comes again to the new owner, after the resend
    // committed and the dedup store recorded the event.
    let coordinator = coordinator(limits, transactions, &recovered_store, segment).await?;
    let again = start(&fixture, coordinator, writer, KEY, EVENT).await?;
    finished(again.handle).await?;
    Ok(Resent {
        aborted: first.ended(),
        replayed,
        read,
        state: fixture.committed(expected.keys()).await?,
        expected,
        recorded,
        source: [aborted_source, again.tracker.shutdown().await],
        idle,
        calls: calls.load(Ordering::SeqCst),
        decision,
        replacements,
        proved: to_resend,
        recovery,
        ordinary,
        control,
        rss: [before, aborted, open, rss()?],
    })
}

/// Runs the call of `writer` as the first owner of the idle row `segment`
/// in `decisions`. The broker aborts its transaction after the decision.
/// Returns the probe of its producers, the encoded decision, and the
/// committed source offset.
async fn abort_first<S: DecisionStore + Clone>(
    fixture: &Fixture,
    writer: Writer,
    decisions: Counted<S>,
    segment: SegmentKey,
) -> Result<(Arc<Probe>, Bytes, Option<i64>)> {
    let limits = writer.case.limits()?;
    decisions.write(segment, Bytes::new()).await?;
    let first = Arc::new(Probe::default());
    first.abort_next();
    let transactions = pool(limits, TIMEOUT, NonZeroU16::MIN, &first)?;
    let coordinator = coordinator(limits, transactions, &decisions, segment).await?;
    let started = start(fixture, coordinator, writer, KEY, EVENT).await?;
    finished(started.handle).await?;
    let (_, pending) = DecisionWriter::open(decisions.clone(), segment, limits).await?;
    ensure!(
        matches!(pending, Pending::Decided(_)),
        "the row lost its decision after the broker abort"
    );
    let decision = decisions
        .log()
        .decisions()
        .next()
        .cloned()
        .unwrap_or_default();
    Ok((first, decision, started.tracker.shutdown().await))
}

/// Runs `recover` until the held commit of `probe` waits. Meanwhile it sends
/// one ordinary record to each of `topics`, the destination and then the
/// control topic, and reads the control record. It then releases the
/// commit and finishes `recover`.
///
/// Returns the resident memory while the commit waits, the send time of the
/// destination record, and the control delay.
async fn behind<E: Display>(
    recover: impl Future<Output = Result<(), E>>,
    probe: &Probe,
    release: SyncSender<()>,
    ordinary: &Ordinary,
    [destination, control]: [&str; 2],
    control_read: JoinHandle<Result<Vec<Seen>>>,
) -> Result<(u64, Instant, Duration)> {
    pin!(recover);
    select! {
        recovered = &mut recover => {
            recovered.map_err(|error| eyre!("the recovery failed: {error}"))?;
            bail!("the recovery ended without a held commit");
        }
        () = probe.committing() => {}
    }
    let open = rss()?;
    let sent = ordinary.send(destination, ORDINARY).await?;
    let control_sent = ordinary.send(control, ORDINARY).await?;
    let control = delay(&joined(control_read).await?, control_sent)?;
    drop(release);
    recover
        .await
        .map_err(|error| eyre!("the recovery failed: {error}"))?;
    Ok((open, sent, control))
}

/// Checks that the new owner published each output of `case` exactly once,
/// in call order and in one transaction, without a handler call. The
/// outputs keep the fingerprints of the decision, at the offsets of the
/// replacement decision. Both collections hold the state of the call, and
/// the row is idle. The source commits as in an uninterrupted run, and only
/// after the resend and the dedup record.
fn exactly_once(case: Case, resent: &Resent) -> Result<()> {
    report(case, resent)?;
    let ends = |transactions: &[Transaction]| {
        (transactions.iter())
            .map(|transaction| (transaction.end, transaction.records))
            .collect::<Vec<_>>()
    };
    ensure!(
        ends(&resent.aborted) == [(End::Injected, case.records)],
        "the first owner ended {:?}, not one broker abort",
        ends(&resent.aborted)
    );
    ensure!(
        ends(&resent.replayed) == [(End::Committed, case.records)],
        "the new owner ended {:?}, not one committed transaction of {} records",
        ends(&resent.replayed),
        case.records
    );
    let limits = case.limits()?;
    let decision = Decision::decode(resent.decision.clone(), limits)?;
    let [replacement] = resent.replacements.as_slice() else {
        bail!(
            "recovery saved {} decisions, not one",
            resent.replacements.len()
        );
    };
    let replacement = Decision::decode(replacement.clone(), limits)?;
    ensure!(
        fingerprints(&replacement) == fingerprints(&decision),
        "the replacement decision names other records than the decision"
    );
    outputs(case, &replacement, &resent.read)?;
    ensure!(
        resent.state == resent.expected,
        "the committed state is {:?}, not {:?}",
        resent.state,
        resent.expected
    );
    ensure!(resent.recorded, "the event has no dedup record");
    ensure!(
        resent.source == [None, Some(0)],
        "the source committed {:?}, not nothing before recovery and offset 0 after it",
        resent.source
    );
    ensure!(resent.idle, "the row did not retire");
    ensure!(
        resent.calls == 1,
        "the handler ran {} times, not once",
        resent.calls
    );
    Ok(())
}

/// The record fingerprints of `decision`, in call order.
fn fingerprints(decision: &Decision) -> Vec<RecordFingerprint> {
    (decision.runs().iter())
        .flat_map(|run| &run.outputs)
        .map(|output| output.record)
        .collect()
}

/// Writes the measurements of one resend.
fn report(case: Case, resent: &Resent) -> Result<()> {
    let first = |transactions: &[Transaction]| transactions.first().copied();
    let (aborted, replayed) = (first(&resent.aborted), first(&resent.replayed));
    let bytes = |transaction: Option<Transaction>| transaction.map_or(0, |t| t.bytes).to_string();
    let micros = |duration: Duration| duration.as_micros().to_string();
    let took = |transaction: Option<Transaction>| {
        micros(transaction.map_or(Duration::ZERO, |t| t.duration))
    };
    let replacements = (resent.replacements.iter())
        .map(|replacement| replacement.len().to_string())
        .collect::<Vec<_>>()
        .join(",");
    emit(&[
        ("outcome", "resent".to_owned()),
        ("records", case.records.to_string()),
        ("limit_bytes", case.call.bytes.to_string()),
        ("reserved_bytes", bytes(aborted)),
        ("resent_bytes", bytes(replayed)),
        ("decision_bytes", resent.decision.len().to_string()),
        ("replacement_bytes", replacements),
        ("transaction_us", took(aborted)),
        ("resend_us", took(replayed)),
        ("prove_us", micros(resent.proved)),
        ("recovery_us", micros(resent.recovery)),
        ("ordinary_delay_us", micros(resent.ordinary)),
        ("control_delay_us", micros(resent.control)),
        ("rss_before_kib", resent.rss[0].to_string()),
        ("rss_aborted_kib", resent.rss[1].to_string()),
        ("rss_open_kib", resent.rss[2].to_string()),
        ("rss_after_kib", resent.rss[3].to_string()),
    ])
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
