//! What the logs say when an owner of a partition ends with work in progress.
//!
//! A rebalance and a shutdown are routine. They must log one warning for the
//! whole assignment, and must not alarm an operator. A real failure must log
//! its cause at error, also after a routine end.

use std::collections::VecDeque;
use std::pin::pin;
use std::sync::Arc;

use color_eyre::eyre::{OptionExt, Result, bail, ensure};
use futures::future::join_all;
use futures::{StreamExt, join};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use serde_json::Value;
use tokio::time::timeout;
use tracing::{Level, Span};
use uuid::Uuid;

use super::super::leaf::{Script, Step};
use super::super::queue::assigned_tracker;
use super::super::{Adapter, Event, drain, events};
use super::selected::{self, Cells, Decisions};
use super::{Commit, GUARD, Plan, Publisher, Shared, Tally, filter};
use crate::Key;
use crate::consumer::EventHandler;
use crate::consumer::message::UncommittedEvent;
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::middleware::run::RunHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::keyed::Runs;
use crate::error::Release;
use crate::producer::transaction::Ownership;
use crate::state::manager::PartitionStateManager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::telemetry::Telemetry;
use crate::tests::test_util::{CapturedEvents, capture_events};
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerType, Trigger};

/// The messages of a script: two for each of two keys.
const MESSAGES: [(u8, Step); 4] = [
    (0, Step::Count),
    (1, Step::Count),
    (0, Step::Count),
    (1, Step::Count),
];

/// The keys whose events are in progress at the same time.
const KEYS: [&str; 2] = ["k0", "k1"];

/// The start of the line that tells an operator to act.
const ALARM: &str = "Prosody cannot process";

/// The events of the partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Input {
    /// Messages that dispatch one at a time for each key.
    Messages,
    /// The same messages. The call of the first one commits, and then returns
    /// an error of its own type in its first attempt.
    Commits,
    /// The same messages, as one run for each key.
    Runs,
    /// The runs, with the commit of `Commits`.
    CommitRuns,
    /// One timer for each key.
    Timers,
}

/// How an owner ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// The consumer gives up the partition while transactions are open.
    Released(Release),
    /// Kafka refuses a record for good while the consumer owns the partition.
    Failed,
    /// Every event settles.
    Settled,
}

/// The stores of a partition, which outlive each owner.
struct Partition {
    input: Input,
    timers: Adapter,
    decisions: Decisions,
    dedup: MemoryDeduplicationStore,
    segment: Uuid,
    tally: Tally,
}

/// A release logs exactly one warning, which names the partition and says that
/// nobody must act. It logs no error, commits no offset, and loses no event.
#[test]
fn a_release_logs_one_calm_warning() -> Result<()> {
    for input in [
        Input::Messages,
        Input::Commits,
        Input::Runs,
        Input::CommitRuns,
        Input::Timers,
    ] {
        for (release, text) in [
            (Release::Rebalance, "Kafka moved this partition"),
            (Release::Shutdown, "This consumer shut down"),
        ] {
            let ends = [End::Released(release), End::Settled];
            let logs = paused(owners(input, &ends))?;
            let [released, settled] = logs.as_slice() else {
                bail!("{} owners ran, expected 2", logs.len());
            };
            let (errors, warnings) = (released.at(Level::ERROR), released.at(Level::WARN));
            ensure!(errors.is_empty(), "{input:?}, {release:?}: {errors:#?}");
            let [warning] = warnings.as_slice() else {
                bail!("{input:?}, {release:?}: expected one warning: {warnings:#?}");
            };
            let parts = [text, "No action is needed.", "topic=", "partition=0;"];
            ensure!(
                parts.iter().all(|part| warning.contains(part)),
                "{input:?}, {release:?}: {warning}"
            );
            let details = released.at(Level::DEBUG);
            ensure!(
                (details.iter())
                    .any(|event| event.contains("because") && event.contains(&release.to_string())),
                "{input:?}, {release:?}: no detail names the release: {details:#?}"
            );
            let errors = settled.at(Level::ERROR);
            ensure!(
                errors.is_empty() && !settled.contains("No action is needed"),
                "{input:?}, {release:?}: the next owner logged a release or {errors:#?}"
            );
            // The scripted error of a commit input warns.
            let warnings = settled.at(Level::WARN);
            let scripted = matches!(input, Input::Commits | Input::CommitRuns);
            ensure!(
                scripted || warnings.is_empty(),
                "{input:?}, {release:?}: the next owner logged {warnings:#?}"
            );
        }
    }
    Ok(())
}

/// A real failure logs one error with its root cause and the advice to
/// restart. The events of the other key fail because the partition stopped, and
/// they name the same cause. An earlier release does not use up the error.
#[test]
fn a_failure_logs_its_root_cause_at_error() -> Result<()> {
    let released = End::Released(Release::Rebalance);
    for input in [Input::Messages, Input::Runs, Input::Timers] {
        for ends in [
            &[End::Failed, End::Settled][..],
            &[released, End::Failed, End::Settled],
        ] {
            let logs = paused(owners(input, ends))?;
            let failed = &logs[ends.len() - 2];
            let alarms = |level| {
                let mut events = failed.at(level);
                events.retain(|event| event.contains(ALARM));
                events
            };
            let (errors, warnings) = (alarms(Level::ERROR), alarms(Level::WARN));
            ensure!(errors.len() == 1, "{input:?}, {ends:?}: {errors:#?}");
            for event in errors.iter().chain(&warnings) {
                ensure!(
                    event.contains("Fatal")
                        && event.contains("restart the consumer")
                        && !event.contains("handler error"),
                    "{input:?}, {ends:?}: {event}"
                );
            }
            ensure!(
                !failed.contains("No action is needed"),
                "{input:?}, {ends:?}: a calm line hides the failure"
            );
        }
    }
    Ok(())
}

impl Partition {
    /// Runs an owner of the partition until it handled each event, and checks
    /// what it committed. It ends as `end` says.
    async fn own<T>(&self, handler: &T, end: End) -> Result<()>
    where
        T: RunHandler<Payload = Value> + EventHandler<Payload = Value>,
    {
        let store = self.timers.clone();
        let (stream, timers, assignment) =
            setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new())
                .await?;
        let mut stream = pin!(stream);
        let tracker = assigned_tracker(MESSAGES.len(), assignment.clone());
        let queues: Vec<VecDeque<Event>> = if self.input == Input::Timers {
            let mut queues = Vec::with_capacity(KEYS.len());
            for _ in KEYS {
                let timer = stream.next().await.ok_or_eyre("a timer never fired")?;
                queues.push(VecDeque::from([UncommittedEvent::Timer(timer)]));
            }
            queues
        } else {
            let mut script = Script::one_key(&[], MESSAGES.len());
            script.messages = MESSAGES.to_vec();
            events(&script, &tracker).await?.0.into()
        };
        let runs = match self.input {
            Input::Runs | Input::CommitRuns => Runs::new(MESSAGES.len()),
            Input::Messages | Input::Commits | Input::Timers => None,
        };

        let broker = self.tally.broker.restarted();
        broker.expire();
        let shared = Shared { timers, assignment };
        let manager = self.decisions.owner(
            self.dedup.clone(),
            self.segment,
            &broker,
            &shared.assignment,
        )?;
        manager.recover(&shared.timers).await?;
        if end == End::Failed {
            broker.fail_next_delivery(KafkaError::MessageProduction(RDKafkaErrorCode::Fatal));
        }
        let held = match end {
            End::Released(_) => Some(broker.hold_begins().await),
            End::Failed | End::Settled => None,
        };
        let process = join_all(
            queues
                .into_iter()
                .map(|queue| drain(queue, runs, handler, shared.services(&manager))),
        );
        let stop = async {
            match end {
                End::Released(release) => {
                    broker.beginning().await;
                    shared.assignment.release(release);
                    drop(held);
                }
                // A later rebalance must not hide the failure.
                End::Failed => {
                    shared.assignment.revoked().await;
                    shared.assignment.release(Release::Rebalance);
                }
                End::Settled => {}
            }
        };
        join!(process, stop);

        let expected = (end == End::Settled && self.input != Input::Timers)
            .then(|| i64::try_from(MESSAGES.len() - 1))
            .transpose()?;
        let watermark = tracker.shutdown().await;
        ensure!(
            watermark == expected,
            "{:?}, {end:?}: committed {watermark:?}, expected {expected:?}",
            self.input
        );
        let cause = shared.assignment.released();
        let release = match end {
            End::Released(release) => Some(release),
            End::Failed | End::Settled => None,
        };
        ensure!(cause == release, "{end:?}: the owner ended with {cause:?}");
        // The next owner of the timers must not share a store actor.
        shared.assignment.advance(ShutdownPhase::Cancelling);
        Ok(())
    }
}

/// Runs one owner of a partition for each of `ends`, and returns the logs of
/// each owner. The handler and its alerts stay the same for all owners. Only an
/// owner that settles every event commits an offset and publishes records.
async fn owners(input: Input, ends: &[End]) -> Result<Vec<CapturedEvents>> {
    let cells: Cells = selected::cells(&MemoryCellStore::new(MemoryCells::new()), false)?;
    let timers = memory_store(test_segment("release", 300_u32));
    let past = own_past_slabs(&timers).await?;
    let tally = Tally::default();
    let partition = Partition {
        input,
        timers,
        decisions: Decisions::new(&cells, tally.decisions.clone()).await?,
        dedup: MemoryDeduplicationStore::new(),
        segment: Uuid::new_v4(),
        tally: tally.clone(),
    };
    if input == Input::Timers {
        let store = partition.timers.clone();
        let (_stream, manager, assignment) =
            setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new())
                .await?;
        for key in KEYS {
            let timer = Trigger::new(Key::from(key), past, TimerType::Application, Span::none());
            manager.schedule_trigger(timer).await?;
        }
        assignment.advance(ShutdownPhase::Cancelling);
    }

    // Without a commit, every record publishes at the end of an attempt.
    let commits = matches!(input, Input::Commits | Input::CommitRuns);
    let publisher = Publisher {
        plan: Plan {
            at: if commits { 0 } else { MESSAGES.len() },
            commit: Commit::Whole,
            heals: 1 + usize::from(commits),
            crash: false,
            overflows: false,
        },
        writes: true,
        reschedule: false,
        ids: Arc::from([]),
        shapes: Arc::from([]),
        dedup: partition.dedup.clone(),
        tally: tally.clone(),
    };
    let handler = retry(filter(publisher, partition.dedup.clone()))?;

    let mut logs = Vec::with_capacity(ends.len());
    for &end in ends {
        // Each owner counts the attempts of a call from the start.
        tally.calls.lock().clear();
        let (captured, _guard) = capture_events(Level::DEBUG);
        timeout(GUARD, partition.own(&handler, end)).await??;
        logs.push(captured);
    }
    let records = tally.broker.published().len();
    let expected = match input {
        Input::Messages | Input::Runs => MESSAGES.len(),
        // The commit of the failed first attempt published one more copy.
        Input::Commits | Input::CommitRuns => MESSAGES.len() + 1,
        Input::Timers => KEYS.len(),
    };
    ensure!(
        records == expected,
        "{input:?}, {ends:?}: {records} records, expected {expected}"
    );
    Ok(logs)
}
