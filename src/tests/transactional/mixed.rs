//! A message and an application timer share one batch limit.

use super::broker::{Broker, Seen};
use super::dispatch::{Dispatch, Setup, TAG, TOPIC, sent};
use super::fixture::GUARD;
use crate::KafkaCluster;
use crate::consumer::middleware::LeafHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, RecordingTimer, create_test_trigger_with,
};
use crate::consumer::startup::FlushBudget;
use crate::consumer::{DemandType, EventHandler, decision_limits};
use crate::decision::Source;
use crate::decision::store::{DecisionWriter, Pending};
use crate::state::manager::EventStateScope;
use crate::state::{EventRef, TimerEventRef};
use crate::test_util::TEST_RUNTIME;
use crate::test_util::kafka::consumer;
use crate::timers::TimerType;
use color_eyre::eyre::{Result, bail, ensure};
use std::sync::atomic::Ordering;
use tokio::spawn;
use tokio::time::timeout;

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
            let mut writer = dispatch.writer.clone();
            writer.key = trigger.key.clone();
            let session = dispatch.fixture.event_session(
                &writer.key,
                EventRef::Timer(fired),
                dispatch.coordinator.clone(),
            );
            let handler = retry(LeafHandler::with_tables(
                writer,
                (),
                dispatch.outbox.clone(),
                FlushBudget::DEFAULT,
            ))?;
            let (timer, committed, _) = RecordingTimer::new(trigger);
            let member = spawn(
                EventStateScope::new(session).run(move |session| async move {
                    let context = MockEventContext::new().with_session(session);
                    EventHandler::on_timer(&handler, context, timer, DemandType::Normal).await;
                }),
            );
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
                ensure!(matches!(runs[1].source, Source::Timer { fired: tag, .. } if tag == fired));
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
