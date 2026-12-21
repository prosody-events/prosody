//! A failed attempt aborts its transaction and waits for the abort before
//! the next step. A batch that fails after its decision write stops the
//! partition, and no handler call runs for its event again.
//!
//! The coordinator signals each awaited abort. A path that drops the open
//! transaction in place of the abort never sends that signal, so each test
//! waits for the signal or for the step that must not come first.

use super::broker::{Broker, Owner};
use super::dispatch::{Dispatch, EVENT, KEY, Setup, sent};
use super::fixture::{GUARD, INDEX, LEDGER};
use super::oracle::{Op, State, expect};
use crate::decision::store::Pending;
use crate::error::ErrorCategory;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio::{join, select};

/// A failed attempt with an open transaction aborts it before retry runs
/// the handler again. The broker holds the abort. The handler runs again
/// only after the awaited abort ends, and the second attempt publishes its
/// record once.
#[test]
fn a_retry_waits_for_the_abort_of_its_transaction() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let held = broker.hold_aborts().await;
        let mut setup = Setup::new("tx_failure_retry", broker.clone());
        setup.timer = Some(ErrorCategory::Transient);
        let after = expect([&setup.call()]);
        let dispatch = Dispatch::start(setup).await?;
        let mut called = dispatch.calls.clone();
        let first = async {
            select! {
                biased;
                () = dispatch.seen.aborting() => Ok(()),
                _ = called.wait_for(|calls| *calls > 1) => {
                    bail!("the handler ran again before the abort of its transaction")
                }
            }
        };
        timeout(GUARD, first)
            .await
            .map_err(|_| eyre!("the failed attempt never aborted its transaction"))??;

        let before: State = after.keys().map(|field| (field.clone(), None)).collect();
        let hidden = dispatch.hidden(&before, "while the abort waits").await;
        let calls = *dispatch.calls.borrow();
        drop(held);
        hidden?;
        ensure!(
            calls == 1,
            "the handler ran {calls} times while the abort waited"
        );

        let seen = dispatch.seen.clone();
        let called = dispatch.calls.clone();
        dispatch.published(&[sent()], &after).await?;
        let calls = *called.borrow();
        ensure!(
            calls == 2 && broker.aborts() == 1 && seen.aborts() == 1,
            "the handler ran {calls} times, and the broker aborted {} times",
            broker.aborts()
        );
        Ok(())
    })
}

/// A final failure and a terminal failure each wait for the abort of the
/// open transaction before their sources resolve. A final `Permanent`
/// failure commits its source. A terminal failure abandons it.
#[test]
fn a_failed_attempt_settles_after_its_abort() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for category in [ErrorCategory::Permanent, ErrorCategory::Terminal] {
            let name = format!("tx_failure_{category:?}");
            let broker = Broker::default();
            let held = broker.hold_aborts().await;
            let mut setup = Setup::new(&name, broker.clone());
            setup.timer = Some(category);
            let mut dispatch = Dispatch::start(setup).await?;
            let aborted = async {
                select! {
                    biased;
                    () = dispatch.seen.aborting() => Ok(()),
                    _ = &mut dispatch.handle => bail!("{category:?}: settled before its abort"),
                }
            };
            timeout(GUARD, aborted)
                .await
                .map_err(|_| eyre!("{category:?}: the attempt never aborted"))??;
            let committed = dispatch.tracker.watermark().is_some();
            drop(held);
            ensure!(
                !committed,
                "{category:?}: the source committed before its abort"
            );

            dispatch.finished().await?;
            let (calls, broker) = (*dispatch.calls.borrow(), &dispatch.broker);
            ensure!(
                calls == 1 && broker.commits() == 0 && broker.visible().is_empty(),
                "{category:?}: {calls} calls, {} commit requests",
                broker.commits()
            );
            ensure!(
                broker.aborts() == 1 && dispatch.seen.aborts() == 1,
                "{category:?}: the abort did not end once"
            );
            let source = dispatch.source().await.is_some();
            ensure!(
                source == (category == ErrorCategory::Permanent),
                "{category:?}: the source committed is {source}"
            );
        }
        Ok(())
    })
}

/// A rejected stage fails an attempt with one held send as `Permanent`. The
/// transaction aborts, no record becomes visible, and the source commits.
#[test]
fn a_rejected_stage_fails_a_transactional_attempt() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut setup = Setup::new("tx_failure_rejected", broker.clone());
        setup.rejects = Some(LEDGER);
        let mut dispatch = Dispatch::start(setup).await?;
        dispatch.finished().await?;
        let hooks = dispatch.writer.hooks();
        ensure!(
            hooks == [false],
            "the apply hooks were {hooks:?}, not one failure"
        );
        ensure!(
            broker.commits() == 0 && broker.visible().is_empty() && dispatch.seen.aborts() == 1,
            "the transaction did not abort"
        );
        ensure!(
            dispatch.source().await.is_some(),
            "the source of a permanent failure did not commit"
        );
        Ok(())
    })
}

/// A Kafka commit that fails after the decision leaves the batch to
/// recovery. The handler does not run again, the source stays uncommitted,
/// the row keeps the decision, and every collection promoted. The partition
/// then stops: the next event begins no transaction.
#[test]
fn a_failed_kafka_commit_stops_the_partition() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        broker.fail_commits();
        let setup = Setup::new("tx_failure_commit", broker.clone());
        let after = expect([&setup.call()]);
        let mut dispatch = Dispatch::start(setup).await?;
        dispatch.abandoned().await?;
        let committed = dispatch.fixture.committed(after.keys()).await?;
        ensure!(
            committed == after,
            "the state is {committed:?} and not {after:?}"
        );
        stops(&dispatch).await
    })
}

/// A refill of the writer slot restarts a partition that a failed Kafka
/// commit stopped. Recovery runs once, and a refill of a full slot runs no
/// recovery. The next event then begins a transaction and decides again.
#[test]
fn a_refill_restarts_a_stopped_partition() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        broker.fail_commits();
        let mut dispatch = Dispatch::start(Setup::new("tx_failure_refill", broker.clone())).await?;
        dispatch.abandoned().await?;

        let runs = AtomicUsize::new(0);
        let recover = || {
            runs.fetch_add(1, Ordering::SeqCst);
            dispatch.recover()
        };
        let coordinator = dispatch.coordinator.inner();
        coordinator.refill(recover).await?;
        coordinator.refill(recover).await?;
        let runs = runs.load(Ordering::SeqCst);
        ensure!(runs == 1, "recovery ran {runs} times, not once");

        let begins = broker.begins();
        let next = dispatch.again(EVENT + 1).await?;
        timeout(GUARD, next)
            .await
            .map_err(|_| eyre!("the next event never finished"))??;
        ensure!(
            broker.begins() == begins + 1,
            "the refilled partition began no transaction"
        );
        let Pending::Decided(_) = dispatch.pending().await? else {
            bail!("the refilled partition wrote no decision");
        };
        Ok(())
    })
}

/// A refill does not wait for a batch that waits for the refill. The client
/// has one producer. Batch B of another key holds it, and the decide of B
/// waits for the writer slot after batch A lost the writer. The resend of
/// the refill needs the producer, so the refill must not hold the slot lock
/// while it waits. B then finds the slot empty, aborts, and frees the
/// producer, and the refill fills the slot.
#[test]
fn a_refill_never_waits_for_a_batch_that_waits_for_the_slot() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut setup = Setup::new("tx_failure_refill_order", broker.clone());
        setup.gated = &[LEDGER];
        let mut dispatch = Dispatch::start(setup).await?;
        let gate = dispatch.gate(LEDGER)?;
        timeout(GUARD, gate.entered())
            .await
            .map_err(|_| eyre!("batch A never reached its promotion"))?;

        // B joins the next batch, and the stage of its member waits. B begins
        // on the only producer after the commit of A fails.
        let holds = dispatch.fixture.holds.clone();
        holds.stage().arm(1);
        let (later, _) = dispatch.other("later", EVENT + 1, None).await?;
        dispatch.placed(2).await?;
        let enqueued = broker.enqueued();
        broker.fail_commits();
        gate.release();
        dispatch.abandoned().await?;
        timeout(GUARD, enqueued)
            .await
            .map_err(|_| eyre!("batch B never sent"))?;

        // The resend of the refill waits for the producer that B holds. Then
        // the member of B decides.
        let recovering = Notify::new();
        let transactions = dispatch.coordinator.inner().transactions();
        let recover = || async {
            recovering.notify_one();
            let reservation = transactions.reserve(&[]).await?;
            let requester = transactions.requester(Owner::default());
            requester.begin(reservation).await?.abort().await?;
            dispatch.recover().await
        };
        let refill = dispatch.coordinator.inner().refill(recover);
        let decide = async {
            recovering.notified().await;
            holds.stage().release();
        };
        let (refilled, ()) = timeout(GUARD, async { join!(refill, decide) })
            .await
            .map_err(|_| eyre!("the refill and the decide of batch B wait for each other"))?;
        refilled?;
        timeout(GUARD, later)
            .await
            .map_err(|_| eyre!("the member of batch B never finished"))??;
        Ok(())
    })
}

/// A decision write whose outcome is unknown leaves the batch to recovery.
/// The write landed, and the client lost the partition at it. No commit
/// request reaches Kafka, the handler does not run again, and the source
/// stays uncommitted. The staged cells of both collections stay for
/// recovery, and no collection promoted. The partition then stops.
#[test]
fn an_unresolved_decision_write_stops_dispatch() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut setup = Setup::new("tx_failure_decision", broker.clone());
        setup.loses = true;
        let before: State = (expect([&setup.call()]).keys())
            .map(|field| (field.clone(), None))
            .collect();
        let mut dispatch = Dispatch::start(setup).await?;
        dispatch.abandoned().await?;
        ensure!(
            broker.commits() == 0,
            "a commit request followed the lost decision"
        );
        for name in [LEDGER, INDEX] {
            let staged = dispatch.fixture.provisional(KEY, name).await?;
            ensure!(staged > 0, "the staged cells of {name} are gone");
        }
        let committed = dispatch.fixture.committed(before.keys()).await?;
        ensure!(
            committed == before,
            "the state is {committed:?} and not {before:?}"
        );
        stops(&dispatch).await
    })
}

/// An event that a handler call gives to recovery never runs again: retry
/// abandons it after the failed call.
#[test]
fn an_event_of_recovery_never_runs_again() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let mut setup = Setup::new("tx_failure_recovery", Broker::default());
        setup.gives_up = true;
        let mut dispatch = Dispatch::start(setup).await?;
        let mut called = dispatch.calls.clone();
        let ended = async {
            select! {
                biased;
                _ = called.wait_for(|calls| *calls > 1) => bail!("retry ran the handler again"),
                ended = &mut dispatch.handle => Ok(ended?),
            }
        };
        timeout(GUARD, ended)
            .await
            .map_err(|_| eyre!("the dispatch never finished"))??;
        ensure!(
            dispatch.tracker.watermark().is_none(),
            "the source committed"
        );
        Ok(())
    })
}

/// A member that another member's failure released after the send joins a
/// later batch. When that join fails, only a `Transient` failure retries:
/// member A then publishes with no second handler call. A `Terminal` or a
/// `Permanent` failure abandons the event, and no record of A is visible.
///
/// Member B of another key fails at its stage after the first batch sent, so
/// member A rejoins at its decide. The next enqueue, which is the send of
/// the rejoin, fails once with the error of each category.
#[test]
fn a_rejoin_retries_only_a_transient_failure() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let failures = [
            (ErrorCategory::Transient, RDKafkaErrorCode::QueueFull),
            (ErrorCategory::Terminal, RDKafkaErrorCode::Fatal),
            (
                ErrorCategory::Permanent,
                RDKafkaErrorCode::MessageSizeTooLarge,
            ),
        ];
        for (category, code) in failures {
            rejoined(category, code)
                .await
                .map_err(|error| eyre!("{category:?}: {error:#}"))?;
        }
        Ok(())
    })
}

/// Fails the rejoin of member A once with `code`, of `category`.
async fn rejoined(category: ErrorCategory, code: RDKafkaErrorCode) -> Result<()> {
    let name = format!("tx_failure_rejoin_{category:?}");
    let broker = Broker::default();
    let begins = broker.hold_begins().await;
    let mut setup = Setup::new(&name, broker.clone());
    // Member A has a clean stage, so the stage gate parks only member B.
    setup.ops = Vec::new();
    let mut dispatch = Dispatch::start(setup).await?;
    let holds = dispatch.fixture.holds.clone();
    holds.stage().arm(1);
    dispatch.placed(1).await?;
    let ops = Arc::from([Op::Index("event".to_owned(), json!(1_i32))]);
    let (member, _) = dispatch.member("test-key-1", ops, EVENT + 1, None).await?;
    dispatch.placed(2).await?;
    drop(begins);
    timeout(GUARD, dispatch.seen.prepared())
        .await
        .map_err(|_| eyre!("the first batch never sent"))?;
    timeout(GUARD, holds.stage().entered())
        .await
        .map_err(|_| eyre!("member B never staged"))?;

    broker.fail_next_send(KafkaError::MessageProduction(code));
    dispatch.fixture.reject_stages(INDEX)?;
    holds.stage().release();
    dispatch.finished().await?;
    timeout(GUARD, member)
        .await
        .map_err(|_| eyre!("member B never finished"))??;

    let calls = *dispatch.calls.borrow();
    ensure!(calls == 1, "member A ran its handler {calls} times");
    let published = broker.visible() == [sent()];
    let transient = category == ErrorCategory::Transient;
    ensure!(
        published == transient,
        "the failed rejoin of member A published is {published}, not {transient}"
    );
    // The first batch, the failed rejoin and, after a retry, the next one.
    let batches = if transient { 3 } else { 2 };
    ensure!(
        broker.begins() == batches,
        "{} transactions began, not {batches}",
        broker.begins()
    );
    Ok(())
}

/// Checks that the partition of `dispatch` stopped: the next event begins
/// no transaction and leaves its source uncommitted.
async fn stops(dispatch: &Dispatch) -> Result<()> {
    let begins = dispatch.broker.begins();
    let next = dispatch.again(EVENT + 1).await?;
    timeout(GUARD, next)
        .await
        .map_err(|_| eyre!("the next event never finished"))??;
    ensure!(
        dispatch.broker.begins() == begins,
        "the next event began a transaction on a stopped partition"
    );
    ensure!(
        dispatch.tracker.watermark().is_none(),
        "a source committed on a stopped partition"
    );
    Ok(())
}
