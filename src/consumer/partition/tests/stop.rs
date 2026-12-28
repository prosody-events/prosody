//! A partition that stops ends every event in flight within the shutdown
//! timeout, so the poll loop can replace it.

use super::recover::{GUARD, start_gated};
use super::*;
use crate::consumer::Managers;
use crate::consumer::sweep::drain_managers;
use crate::producer::transaction::Ownership;
use crate::test_util::capture_events;
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use color_eyre::eyre::{Result, WrapErr, ensure};
use std::future::pending;
use std::panic::resume_unwind;
use std::sync::OnceLock;
use std::sync::atomic::Ordering;
use tokio::sync::mpsc::Receiver;
use tokio::sync::oneshot;
use tokio::time::timeout;
use tracing::Level;

/// A handler whose events do not end by themselves. The key selects what the
/// event waits for.
#[derive(Clone)]
struct Busy {
    /// Receives each key whose event started.
    started: Sender<Key>,
    /// The timer calls that failed before the cancel signal.
    refused: Arc<AtomicUsize>,
    /// When the flush got the cancel signal.
    cancelled: Arc<OnceLock<Instant>>,
}

impl Busy {
    /// The handler, and the receiver of its started events.
    fn new() -> (Self, Receiver<Key>) {
        let (started, events) = channel(RECORD_CAPACITY);
        let handler = Self {
            started,
            refused: Arc::default(),
            cancelled: Arc::default(),
        };
        (handler, events)
    }
}

impl EventHandler for Busy {
    type Payload = serde_json::Value;

    async fn on_message<C>(
        &self,
        context: C,
        message: UncommittedMessage<serde_json::Value>,
        _demand_type: DemandType,
    ) where
        C: EventContext<Payload = Self::Payload>,
    {
        let key = message.key().clone();
        let _ = self.started.send(key.clone()).await;
        match key.as_ref() {
            // A retry of a store that stays down.
            "store" => {
                while !context.should_cancel() {
                    sleep(Duration::from_secs(1)).await;
                }
            }
            // A deferred event that schedules its next attempt. Only the
            // cancel signal ends it.
            "timer" => loop {
                let due = CompactDateTime::now()
                    .and_then(|now| now.add_duration(CompactDuration::new(1)));
                let Ok(due) = due else { break };
                match context.schedule(due, TimerType::DeferredMessage).await {
                    Ok(()) => {}
                    Err(_) if context.should_cancel() => break,
                    Err(_) => {
                        self.refused.fetch_add(1, Ordering::Relaxed);
                    }
                }
                sleep(Duration::from_secs(1)).await;
            },
            "panic" => resume_unwind(Box::new("the test handler panicked")),
            // A batch flush that ignores its cancel signal.
            _ => {
                context.on_cancel().await;
                let _ = self.cancelled.set(Instant::now());
                pending::<()>().await;
            }
        }
        message.abort().await;
    }

    async fn on_excise<C>(&self, _: C, message: UncommittedMessage<()>, _: DemandType)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        message.abort().await;
    }

    async fn on_timer<C, U>(&self, _context: C, timer: U, _demand_type: DemandType)
    where
        C: EventContext<Payload = Self::Payload>,
        U: UncommittedTimer,
    {
        timer.abort().await;
    }

    async fn shutdown(self) {}
}

/// What ends the assignment.
#[derive(Clone, Copy, Debug)]
enum Cause {
    /// A transactional batch that cannot finish.
    Batch,
    /// The client revokes the partition or shuts down.
    Shutdown,
}

/// The assignment ends while events wait on a store, a timer and a flush. The
/// handlers get the cancel signal at four fifths of the shutdown timeout, and
/// the partition ends at the timeout. Until the cancel signal, the timer
/// scheduler still serves the event that schedules timers.
///
/// Falsify: end only the event stream at a stop, change either time, or end
/// the scheduler when the timer stream drops.
#[tokio::test(start_paused = true)]
async fn an_ended_assignment_stops_within_the_shutdown_timeout() -> Result<()> {
    init_test_logging();
    for cause in [Cause::Batch, Cause::Shutdown] {
        end(cause).await.wrap_err_with(|| format!("{cause:?}"))?;
    }
    Ok(())
}

async fn end(cause: Cause) -> Result<()> {
    let (handler, mut events) = Busy::new();
    let limit = Duration::from_secs(20);
    let (mut partition, records, gate) = start_gated(handler.clone(), limit);
    gate.outcome.send_replace(Some(Ok(())));

    for (offset, key) in ["store", "timer", "flush"].into_iter().enumerate() {
        let message = create_test_message(offset as Offset, key)?;
        records.send(ConsumerRecord::Message(message)).await?;
        timeout(GUARD, events.recv()).await?;
    }
    let stopped = Instant::now();
    let watermark = match cause {
        Cause::Batch => {
            partition.assignment.relinquish();
            timeout(limit * 3, &mut partition.handle).await??;
            partition.watermark()
        }
        Cause::Shutdown => timeout(limit * 3, partition.shutdown()).await?,
    };
    ensure!(watermark.is_none(), "unfinished work committed");
    let cancelled = (handler.cancelled.get()).map(|at| at.duration_since(stopped).as_secs());
    ensure!(
        cancelled == Some(16),
        "the cancel signal came at {cancelled:?}"
    );
    let elapsed = stopped.elapsed();
    ensure!(
        elapsed.as_secs() == 20,
        "the partition ended at {elapsed:?}"
    );
    let refused = handler.refused.load(Ordering::Relaxed);
    ensure!(
        refused == 0,
        "the scheduler refused {refused} timer calls before the cancel signal"
    );
    Ok(())
}

/// The sweep of a closing consumer logs one warning for the events that a
/// partition drops, and no error.
///
/// Falsify: sweep a partition without its release.
#[tokio::test(start_paused = true)]
async fn a_sweep_logs_one_calm_warning() -> Result<()> {
    let (logs, _guard) = capture_events(Level::WARN);
    let (handler, mut events) = Busy::new();
    // The limit ends before the stall threshold, which logs an error of its own.
    let limit = Duration::from_millis(500);
    let (partition, records, gate) = start_gated(handler, limit);
    gate.outcome.send_replace(Some(Ok(())));
    for (offset, key) in ["store", "flush"].into_iter().enumerate() {
        let message = create_test_message(offset as Offset, key)?;
        records.send(ConsumerRecord::Message(message)).await?;
        timeout(GUARD, events.recv()).await?;
    }

    let managers = Managers::default();
    let topic = "test-topic".into();
    managers
        .write()
        .insert((topic, partition.partition), partition);
    timeout(GUARD, drain_managers(&managers)).await?;

    let errors = logs.at(Level::ERROR);
    ensure!(errors.is_empty(), "the sweep logged {errors:#?}");
    let warnings = logs.at(Level::WARN);
    ensure!(
        matches!(warnings.as_slice(), [one] if one.contains("This consumer shut down")),
        "the sweep logged {warnings:#?}"
    );
    Ok(())
}

/// A handler panics while a write of the assignment runs. The shutdown still
/// waits for the write, so the next assignment cannot start before it.
///
/// Falsify: return from the shutdown when the partition task panicked.
#[tokio::test(start_paused = true)]
async fn a_panic_keeps_the_wait_for_a_write() -> Result<()> {
    init_test_logging();
    let (handler, mut events) = Busy::new();
    let (mut partition, records, gate) = start_gated(handler, GUARD);
    gate.outcome.send_replace(Some(Ok(())));
    let (written, write) = oneshot::channel::<()>();
    let write = partition.assignment.track(write);
    let message = create_test_message(0, "panic")?;
    records.send(ConsumerRecord::Message(message)).await?;
    timeout(GUARD, events.recv()).await?;
    ensure!(timeout(GUARD, &mut partition.handle).await?.is_err());

    // The join of a finished task cannot repeat, so the shutdown gets a task
    // that ended in the same way.
    partition.handle = spawn(async { resume_unwind(Box::new("the test task panicked")) });
    let mut shutdown = Box::pin(partition.shutdown());
    let early = timeout(GUARD, &mut shutdown).await;
    ensure!(early.is_err(), "the shutdown did not wait for the write");
    drop(written);
    drop(write.await);
    timeout(GUARD, shutdown).await?;
    Ok(())
}
