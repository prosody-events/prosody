//! Messages and timers can share a batch and retire at different times.

use super::broker::{Broker, Seen};
use super::dispatch::{Dispatch, EVENT, Setup, TAG, TOPIC, sent};
use super::fixture::GUARD;
use crate::consumer::middleware::LeafHandler;
use crate::consumer::middleware::defer::timer::store::{Next, cassandra::tests::build_test_store};
use crate::consumer::middleware::defer::timer::{FinalTimer, TimerDeferStore};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, RecordingTimer, create_test_trigger_with,
};
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::startup::FlushBudget;
use crate::consumer::{DemandType, EventHandler, decision_limits};
use crate::decision::Source;
use crate::decision::store::{DecisionWriter, Pending};
use crate::state::manager::EventStateScope;
use crate::state::session::sealed::{MarkerIdentity, Reload};
use crate::state::{EventRef, TimerEventRef};
use crate::telemetry::Telemetry;
use crate::test_util::kafka::consumer;
use crate::test_util::{TEST_KEYSPACE, TEST_RUNTIME, test_cassandra_store};
use crate::timers::retry::Authority;
use crate::timers::store::cassandra::CassandraTriggerStoreProvider;
use crate::timers::store::{SegmentVersion, TriggerStore, TriggerStoreProvider};
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{CompactDateTime, TimerType, Trigger, UncommittedTimer};
use crate::{KafkaCluster, Key};
use color_eyre::eyre::{OptionExt, Report, Result, bail, ensure};
use futures::{StreamExt, poll};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::time::timeout;
use tokio::{select, spawn};

/// Both sources prepare while checkout waits. A limit of one separates
/// their runs. A limit of two lets them share a decision. A later owner
/// with a limit of one must still read that decision.
#[test]
fn messages_and_timers_share_the_ready_run_limit() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        let kafka = KafkaCluster::mock();
        for (limit, transactions) in [(1_usize, 2), (2, 1)] {
            let name = format!("tx_mixed_{limit}");
            let config = consumer()
                .max_uncommitted(limit)
                .subscribed_topics(vec![TOPIC.to_owned()])
                .transactional_sends_from_topics(vec![TOPIC.to_owned()])
                .build(&kafka)?;
            ensure!(config.transactional_send_limits()?.ready_runs == limit);
            let broker = Broker::default();
            let begins = broker.hold_begins().await;
            let commits = broker.hold_commits().await;
            let mut setup = Setup::new(&name, broker.clone());
            setup.limits = decision_limits(&config)?;
            let mut dispatch = Dispatch::start(setup).await?;
            timeout(GUARD, broker.beginning()).await?;

            let trigger = create_test_trigger_with("timer", 1_000, TimerType::Application);
            let fired = TimerEventRef::new(trigger.timer_type, trigger.time, trigger.tag);
            let (timer, committed) = timer_member(&dispatch, trigger, None)?;
            let member = spawn(timer);
            dispatch.placed(2).await?;
            drop(begins);

            timeout(GUARD, broker.committing()).await?;
            let next = consumer().max_uncommitted(1_usize).build(&kafka)?;
            let (_, pending) = DecisionWriter::open(
                dispatch.decisions.clone(),
                dispatch.segment,
                decision_limits(&next)?,
            )
            .await?;
            let Pending::Decided(decision) = pending else {
                bail!("the first commit has no decision");
            };
            let runs = decision.runs();
            ensure!(
                runs.len() == limit,
                "limit {limit} admitted {} runs",
                runs.len()
            );
            ensure!(matches!(runs[0].source, Source::Messages(_)));
            if limit == 2 {
                ensure!(
                    matches!(runs[1].source, Source::Timer { fired: tag, reload: None } if tag == fired),
                    "the decision changed the application timer identity"
                );
            }
            drop(commits);

            dispatch.finished().await?;
            timeout(GUARD, member).await??;
            ensure!(committed.load(Ordering::SeqCst) == 1);
            ensure!(broker.commits() == transactions);
            let timer: Seen = (TOPIC.into(), "timer".into(), Some(Box::new([TAG])));
            ensure!(broker.visible() == [sent(), timer]);
            ensure!(dispatch.source().await == Some(0));
        }
        Ok(())
    })
}

/// A deferred timer can release its key only after the segment row no
/// longer names the delivery. A later batch replaces the decision on
/// success. If that batch aborts, the final clear releases the key.
#[test]
fn a_deferred_timer_waits_for_its_decision_to_leave_the_row() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        for abort in [false, true] {
            timeout(GUARD, retained(abort)).await??;
        }
        Ok(())
    })
}

async fn retained(abort: bool) -> Result<()> {
    let name = format!("tx_retained_timer_{abort}");
    let broker = Broker::default();
    let begins = broker.hold_begins().await;
    let commits = broker.hold_commits().await;
    let mut dispatch = Dispatch::start(Setup::new(&name, broker.clone())).await?;
    dispatch.placed(1).await?;

    let retry = create_test_trigger_with("timer", 1_100, TimerType::DeferredTimer);
    let original = TimerEventRef::new(TimerType::Application, 1_000_u32.into(), -1);
    let reload = Reload::Timer(original);
    let source = Source::Timer {
        fired: TimerEventRef::new(retry.timer_type, retry.time, retry.tag),
        reload: Some(reload),
    };
    let (timer, committed) = timer_member(&dispatch, retry, Some(reload))?;
    let mut timer = Box::pin(timer);

    // The first message shares the timer's batch. Start another batch
    // before Kafka returns and hold its stage until the message returns.
    let overlap = async {
        dispatch.placed(2).await?;
        drop(begins);
        broker.committing().await;
        dispatch.fixture.holds.stage().arm(1);
        let (later, _) = dispatch.other("later", EVENT + 1, None).await?;
        dispatch.placed(3).await?;
        drop(commits);
        dispatch.finished().await?;
        dispatch.prepared(3).await?;
        dispatch.fixture.holds.stage().entered().await;
        Ok::<_, Report>(later)
    };
    let later = select! {
        () = &mut timer => bail!("the deferred timer returned with its decision in the row"),
        result = overlap => result?,
    };
    let retained = dispatch.pending().await?;
    let Pending::Decided(decision) = &retained else {
        bail!("the first batch cleared its decision while another batch ran");
    };
    ensure!(decision.runs().iter().any(|run| run.source == source));
    ensure!(broker.commits() == 1 && broker.visible().len() == 2);

    // Keep the second commit out of the proof. Only its decision can
    // release the timer when the second batch succeeds.
    let commits = broker.hold_commits().await;
    let gate = if abort {
        dispatch.decisions.clearing()
    } else {
        &dispatch.decisions.deciding
    };
    gate.arm(1);
    if abort {
        later.abort();
    } else {
        dispatch.fixture.holds.stage().release();
    }
    gate.entered().await;
    let waiting = poll!(timer.as_mut()).is_pending() && committed.load(Ordering::SeqCst) == 0;
    let before = dispatch.pending().await?;
    gate.release();
    ensure!(
        waiting,
        "the deferred timer returned with its decision in the row"
    );
    ensure!(before == retained, "the row changed before the write");

    timer.await;
    ensure!(
        committed.load(Ordering::SeqCst) == 1,
        "the timer did not commit"
    );
    let after = dispatch.pending().await?;
    drop(commits);
    ensure!(after != retained, "the timer returned before the write");
    if abort {
        ensure!(later.await.is_err_and(|error| error.is_cancelled()));
    } else {
        later.await?;
    }
    let batches = if abort { 1_usize } else { 2 };
    ensure!(broker.commits() == batches && broker.aborts() == usize::from(abort));
    ensure!(dispatch.pending().await? == Pending::Idle);
    // Exclude the setup write. Each batch decides once, and the last clears
    // once.
    ensure!(
        dispatch.decisions.writes() == 1 + batches + 1,
        "the coordinator did not write one decision per batch and one final clear"
    );
    Ok(())
}

/// Start the timer at the leaf with the identity that the reload selected.
fn timer_member(
    dispatch: &Dispatch,
    trigger: Trigger,
    reload: Option<Reload>,
) -> Result<(impl Future<Output = ()> + Send + use<>, Arc<AtomicUsize>)> {
    let fired = TimerEventRef::new(trigger.timer_type, trigger.time, trigger.tag);
    let (timer, committed, _) = RecordingTimer::new(trigger);
    let member = run_timer(dispatch, fired, timer, reload, None)?;
    Ok((member, committed))
}

fn run_timer<T: UncommittedTimer + 'static>(
    dispatch: &Dispatch,
    fired: TimerEventRef,
    timer: T,
    reload: Option<Reload>,
    completion: Option<FinalTimer>,
) -> Result<impl Future<Output = ()> + Send + use<T>> {
    let mut writer = dispatch.writer.clone();
    writer.key = timer.key().clone();
    let session = dispatch.fixture.event_session(
        &writer.key,
        EventRef::Timer(fired),
        dispatch.coordinator.clone(),
    );
    if let Some(reload) = reload {
        session.set_reload(reload);
    }
    if let Some(completion) = completion {
        session.set_completion(completion);
    }
    let handler = retry(LeafHandler::with_tables(
        writer,
        (),
        dispatch.outbox.clone(),
        FlushBudget::DEFAULT,
    ))?;
    Ok(
        EventStateScope::new(session).run(move |session| async move {
            let context = MockEventContext::new().with_session(session);
            EventHandler::on_timer(&handler, context, timer, DemandType::Normal).await;
        }),
    )
}

/// A new retry can outlive the original Cassandra row. The rejoin must
/// leave time to recover the successor while that row still exists.
#[test]
fn a_rejoin_keeps_the_original_timer_coverage() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        // The window lasts 600 seconds. The clock margin adds 300 seconds.
        // At 300 seconds only the margin fails. At 600 the row expires first.
        for (delay, covered) in [(60_u32, true), (300, false), (600, false)] {
            timeout(GUARD, rejoin_timer(delay, covered)).await??;
        }
        Ok(())
    })
}

async fn rejoin_timer(delay: u32, covered: bool) -> Result<()> {
    let key = Key::from("timer");
    let queue = build_test_store().await?;
    let db = test_cassandra_store().await?;
    let provider = CassandraTriggerStoreProvider::with_store(db.clone(), TEST_KEYSPACE).await?;
    let mut segment = test_segment("tx-rejoin-timer", 60_u32);
    segment.version = SegmentVersion::V6;
    let store = provider.create_store(segment).with_queue(queue.clone());
    let time = own_past_slabs(&store).await?;
    queue
        .seed_timer(&key, time, Some(17_i32), 1_080_i32)
        .await?;
    let selected = queue
        .get_next_deferred_timer(&key)
        .await?
        .ok_or_eyre("missing original timer")?;
    let original = TimerEventRef::new(TimerType::Application, time, selected.trigger.tag);
    let next = Next {
        tag: 18,
        context: selected.trigger.context(),
    };
    let completion = FinalTimer {
        selected,
        next: Some(next),
        retry_time: time,
    };

    let (stream, manager, _shutdown) =
        setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new()).await?;
    let slot = manager.replace_retry(&key, None, time, None).await?;
    let mut stream = pin!(stream);
    let pending = stream.next().await.ok_or_eyre("missing retry")?;
    let mut timer = pending.fire().await.ok_or_eyre("retry did not fire")?;
    let trigger = timer.trigger();
    let fired = TimerEventRef::new(trigger.timer_type, trigger.time, trigger.tag);
    ensure!(slot.matches(fired), "a different retry fired");
    timer.set_retry(slot);

    rejoin(timer, fired, original, completion, delay, covered).await?;
    let row = queue
        .get_next_deferred_timer(&key)
        .await?
        .ok_or_eyre("timer vanished")?;
    let expected = if covered { 18_i32 } else { 17_i32 };
    ensure!(row.trigger.tag == expected, "wrong delivery at {delay}s");
    let retry = manager
        .retry_slot(&key)
        .await?
        .ok_or_eyre("retry vanished")?;
    ensure!(
        retry.expires > CompactDateTime::now()?.add_duration(1_200_u32.into())?,
        "the new retry also expired"
    );
    let work = retry
        .completion
        .ok_or_eyre("the retry lost its instruction")?;
    ensure!(
        work.retry == fired
            && work.original == original
            && work.authority == Authority::Kafka
            && work.successor.is_some_and(|next| next.tag == 18_i32),
        "the retry did not carry the successor"
    );
    Ok(())
}

/// Hold a message in the same batch until the timer has sent its record.
/// Cancel the message to force the timer into another batch.
async fn rejoin<T: UncommittedTimer + 'static>(
    timer: T,
    fired: TimerEventRef,
    original: TimerEventRef,
    completion: FinalTimer,
    delay: u32,
    covered: bool,
) -> Result<()> {
    let name = format!("tx_rejoin_timer_{delay}");
    let broker = Broker::default();
    let begins = broker.hold_begins().await;
    let mut setup = Setup::new(&name, broker.clone());
    setup.ops.clear();
    setup.parked_joins = 1;
    let dispatch = Dispatch::start(setup).await?;
    let coordinator = dispatch.coordinator.inner();
    coordinator.parked().entered().await;
    let member = spawn(run_timer(
        &dispatch,
        fired,
        timer,
        Some(Reload::Timer(original)),
        Some(completion),
    )?);
    dispatch.placed(2).await?;
    drop(begins);
    dispatch.prepared(1).await?;

    coordinator.set_time(CompactDateTime::now()?.add_duration(delay.into())?);
    dispatch.handle.abort();
    let ended = dispatch.handle.await;
    ensure!(
        ended.is_err_and(|error| error.is_cancelled()),
        "the other member did not leave"
    );
    member.await?;

    ensure!(broker.begins() == 2, "the timer did not rejoin");
    ensure!(
        coordinator.stopped() != covered,
        "wrong rejoin outcome at {delay}s"
    );
    ensure!(
        broker.commits() == usize::from(covered),
        "wrong commit count at {delay}s"
    );
    // The fixture writes the idle row once. A commit adds the decision and
    // clear.
    let writes = if covered { 3 } else { 1 };
    ensure!(
        dispatch.decisions.writes() == writes,
        "unexpected decision at {delay}s"
    );
    Ok(())
}
