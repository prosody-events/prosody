//! Limits on the work of one coordinator and on groups across coordinators.

use super::broker::{Broker, client, coordinator};
use super::dispatch::{Setup, TOPIC};
use super::fixture::{Fixture, GUARD};
use super::probes::Decisions;
use crate::batch::Weight;
use crate::batch::tests::held::model::Model;
use crate::batch::tests::probe::{Call, Fault, Log, Make, PLAIN, Script};
use crate::batch::{BatchAccessError, BatchSettings, attempt, batch, register};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::consumer::partition::Assignment;
use crate::coordinator::{Completes, Coordinator, Transactional};
use crate::decision::SegmentKey;
use crate::decision::limits::{Budget, Limits, TRANSACTION};
use crate::decision::store::DecisionStore;
use crate::error::RetryAlert;
use crate::producer::transaction::Transactions;
use crate::recovery::Keyed;
use crate::state::STATE_FANOUT_CONCURRENCY;
use crate::state::resume::Intent;
use crate::state::session::StageResult;
use crate::state::session::sealed::{StateLifecycle, restore};
use crate::state::tests::support::{Hold, HoldingCellStore, promote_fully};
use crate::test_util::TEST_RUNTIME;
use crate::timers::test_support::setup_timer_manager;
use bytes::Bytes;
use color_eyre::eyre::{OptionExt, Report, Result, ensure};
use futures::future::{join, try_join_all};
use futures::poll;
use std::convert::Infallible;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::yield_now;
use tokio::time::timeout;

/// The coordinator reports the call limit of its client. The held work of
/// each call checks this limit, so a smaller report refuses calls that the
/// client allows.
#[test]
fn the_call_limit_is_the_client_limit() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        let limits = Limits::new(Budget {
            records: 2 * TRANSACTION.records,
            bytes: 2 * TRANSACTION.bytes,
        })?;
        let coordinator = build(client(&Broker::default(), limits)?, 0, limits).await?;
        let reported = coordinator.call_limit();
        let expected = Weight::from(limits.call());
        ensure!(
            reported == Some(expected),
            "the call limit is {reported:?}, not the client limit {expected:?}"
        );
        Ok(())
    })
}

/// A coordinator with `limits` whose decisions go to a new idle row.
async fn build(
    pool: Arc<Transactions<Broker>>,
    partition: i32,
    limits: Limits,
) -> Result<Coordinator<Broker, Assignment, Decisions>> {
    let owner = Assignment::default();
    let decisions = Decisions::new(owner.clone());
    let segment = SegmentKey::new(TOPIC.into(), partition, "test");
    decisions.write(segment, Bytes::new()).await?;
    coordinator(pool, owner, decisions, segment, limits).await
}

/// Two source partitions share one producer and one group definition.
/// Only attempts without a transaction may flush their objects together.
#[tokio::test(start_paused = true)]
async fn a_group_never_crosses_transactions() -> Result<()> {
    let broker = Broker::default();
    let limits = Limits::DEFAULT;
    let pool = client(&broker, limits)?;
    let first = build(pool.clone(), 0, limits).await?;
    let second = build(pool, 1, limits).await?;
    let fixture = Fixture::new("tx_groups")?;
    let settings = BatchSettings {
        capacity: 2,
        ..BatchSettings::without_groups(2)
    };
    for (left, right) in [(false, false), (true, false), (true, true)] {
        let log = Log::default();
        let script = Script {
            pre_flushes: true,
            ..PLAIN
        };
        let definition = batch(Make::new(0, script, &log)).max_wait(Duration::from_millis(10));
        let (handle, tables, mergers) = register(definition, settings)?;
        let run =
            async |record: usize,
                   key: &str,
                   sends: bool,
                   coordinator: &Coordinator<Broker, Assignment, Decisions>| {
                let session = fixture.session(key, 1, coordinator.clone());
                let context = MockEventContext::new().with_session(session.clone());
                let outbox = Model::default();
                let handle = &handle;
                let result = attempt(
                    &tables,
                    &outbox,
                    GUARD,
                    true,
                    context,
                    |holding| async move {
                        holding.batch(handle, |probe| probe.hold(record, Fault::default()))?;
                        if sends {
                            holding.excise(TOPIC.into(), key)?;
                        }
                        Ok::<_, BatchAccessError>(())
                    },
                )
                .await;
                let permit = session.close_state().await;
                let prepared = session.take_prepared(&permit);
                let opened = prepared.is_some();
                coordinator.abort_open(prepared).await;
                ensure!(
                    result.is_ok() && opened == sends,
                    "the attempt of {key} failed"
                );
                Ok::<_, Report>(())
            };
        let ended = timeout(
            GUARD,
            join(
                run(1, "left", left, &first),
                run(2, "right", right, &second),
            ),
        )
        .await;
        mergers.close().await;
        let (a, b) = ended?;
        a?;
        b?;
        let entries = log.entries();
        let grouped = !left && !right;
        let flushes: Vec<_> = entries.iter().filter(|entry| entry.ok_flush()).collect();
        let mut records: Vec<_> = flushes
            .iter()
            .flat_map(|entry| entry.records.iter().copied())
            .collect();
        records.sort_unstable();
        ensure!(records == [1, 2], "the group flushed records {records:?}");
        // The probe's stage oracle applies only to stub sessions. Compare
        // the actual pre-flush and flush of each object on these real sessions.
        let mut prepared = entries.iter().filter(|entry| entry.call == Call::PreFlush);
        ensure!(
            prepared.clone().count() == flushes.len()
                && prepared.all(|pre| {
                    pre.ok == Some(true)
                        && flushes.iter().any(|flush| {
                            flush.object == pre.object
                                && flush.records == pre.records
                                && flush.members == pre.members
                        })
                }),
            "the group changed between the pre-flush and the flush"
        );
        let merged = log.count(Call::Merged);
        ensure!(
            if grouped {
                flushes.len() == 1 && merged == 2 && flushes[0].members == [1, 2]
            } else {
                flushes.len() == 2
                    && merged == 0
                    && flushes.iter().all(|entry| entry.members.is_empty())
            },
            "attempts with sends {left} and {right} merged {merged} objects and flushed \
             {flushes:?}"
        );
    }
    Ok(())
}

/// Each key promotes two collections. Park all the promotions. Exactly one
/// partition budget may reach the store before the first permit returns.
#[tokio::test]
async fn keys_share_one_collection_budget() -> Result<()> {
    let broker = Broker::default();
    let limits = Limits::DEFAULT;
    let coordinator = build(client(&broker, limits)?, 0, limits).await?;
    let fixture = Fixture::new("tx_budget")?;
    let calls = STATE_FANOUT_CONCURRENCY / 2 + 1;
    let mut staged = Vec::with_capacity(calls);
    for n in 0..calls {
        let mut call = Setup::new("tx_budget", broker.clone()).call();
        call.key = format!("key-{n}");
        staged.push(
            fixture
                .stage(&call, u128::try_from(n)?, coordinator.clone())
                .await?,
        );
    }
    let mut extra = Setup::new("tx_budget", broker).call();
    extra.key = "restore".into();
    let rollback = fixture.stage(&extra, 100, coordinator.clone()).await?;
    extra.key = "later".into();
    let alert = RetryAlert::default();
    let mut stage = pin!(fixture.stage(&extra, 101, coordinator));
    let mut abort = pin!(restore(Some(StageResult::Staged(rollback)), &alert, || {
        false
    }));
    let work = try_join_all(staged.into_iter().map(promote_fully));
    let gate = fixture.holds.commit_provisional();
    let release = at_capacity(gate, work, async || {
        ensure!(
            poll!(stage.as_mut()).is_pending(),
            "a stage bypassed the budget"
        );
        ensure!(
            poll!(abort.as_mut()).is_pending(),
            "a restore bypassed the budget"
        );
        Ok(())
    });
    release.await??;
    ensure!(gate.landed() == 2 * calls);
    ensure!(
        timeout(GUARD, abort).await?.is_some(),
        "the restore stopped"
    );
    promote_fully(timeout(GUARD, stage).await??).await
}

/// A cold owner must share the same limit across all runs of the decision.
#[tokio::test]
async fn recovery_shares_one_collection_budget() -> Result<()> {
    let fixture = Fixture::new("tx_cold_budget")?;
    let calls = STATE_FANOUT_CONCURRENCY / 2 + 1;
    let mut runs = Vec::with_capacity(calls);
    let mut call = Setup::new("tx_cold_budget", Broker::default()).call();
    for n in 0..calls {
        let event = u128::try_from(n)?;
        call.key = format!("key-{n}");
        let staged = StageResult::Staged(fixture.stage(&call, event, ()).await?);
        let session = fixture.session(&call.key, event, ());
        let run = session
            .decision_run(&staged, Completes::Attempt)
            .ok_or_eyre("missing stage")?;
        runs.push(run.0);
    }
    let restarted = fixture.restarted("tx_cold_owner")?;
    let store = HoldingCellStore::new(restarted.cell);
    let holds = store.holds();
    let (_stream, timers, _shutdown) = setup_timer_manager().await?;
    let keyed = Keyed {
        cell: &store,
        registry: &restarted.registry,
        segment: restarted.segment,
        dedup: restarted.dedup,
        timers: &timers,
    };
    let alert = RetryAlert::default();
    let work = keyed.finish::<Infallible>(&runs, Intent::Resend, &alert, || false);
    at_capacity(holds.commit_provisional(), work, async || Ok(())).await??;
    ensure!(holds.commit_provisional().landed() == 2 * calls);
    Ok(())
}

/// Park one full set of promotions. Poll each other operation before the
/// first permit returns. Then release the gates and require progress.
async fn at_capacity<T>(
    gate: &Hold,
    work: impl Future<Output = T>,
    other: impl AsyncFnOnce() -> Result<()>,
) -> Result<T> {
    gate.arm(STATE_FANOUT_CONCURRENCY);
    let mut work = pin!(work);
    let full = async {
        while gate.landed() < STATE_FANOUT_CONCURRENCY {
            ensure!(
                poll!(work.as_mut()).is_pending(),
                "the promotions never parked"
            );
            yield_now().await;
        }
        Ok::<_, Report>(())
    };
    timeout(GUARD, full).await??;
    ensure!(poll!(work.as_mut()).is_pending());
    ensure!(
        gate.landed() == STATE_FANOUT_CONCURRENCY,
        "{} collections entered the store",
        gate.landed()
    );
    other().await?;
    for _ in 0..STATE_FANOUT_CONCURRENCY {
        gate.release();
        yield_now().await;
    }
    Ok(timeout(GUARD, work).await?)
}
