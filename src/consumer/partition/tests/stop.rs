//! A partition that stops ends every event in flight within the shutdown
//! timeout, so the poll loop can replace it.

use super::recover::{GUARD, start_gated};
use super::*;
use crate::producer::transaction::Ownership;
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use color_eyre::eyre::{Result, WrapErr, ensure};
use std::future::pending;
use std::sync::atomic::Ordering;
use tokio::time::timeout;

/// A handler whose events do not end by themselves. The key selects what the
/// event waits for.
#[derive(Clone)]
struct Busy {
    /// Receives each key whose event started.
    started: Sender<Key>,
    /// The timer calls that failed before the cancel signal.
    refused: Arc<AtomicUsize>,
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
            // A batch flush that ignores its cancel signal.
            _ => pending().await,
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
    /// The recovery before an event fails.
    Recovery,
    /// The client revokes the partition or shuts down.
    Shutdown,
}

/// The assignment ends while events wait on a store, a timer and a flush. The
/// partition ends within the shutdown timeout. Until the cancel signal, the
/// timer scheduler still serves the event that schedules timers.
///
/// Falsify: end only the event stream at a stop, or end the scheduler when
/// the timer stream drops.
#[tokio::test(start_paused = true)]
async fn an_ended_assignment_stops_within_the_shutdown_timeout() -> Result<()> {
    init_test_logging();
    for cause in [Cause::Recovery, Cause::Shutdown] {
        end(cause).await.wrap_err_with(|| format!("{cause:?}"))?;
    }
    Ok(())
}

async fn end(cause: Cause) -> Result<()> {
    let (started, mut events) = channel(RECORD_CAPACITY);
    let refused = Arc::<AtomicUsize>::default();
    let handler = Busy {
        started,
        refused: refused.clone(),
    };
    let limit = Duration::from_secs(20);
    let (mut partition, records, gate) = start_gated(handler, limit);
    gate.outcome.send_replace(Some(Ok(())));

    for (offset, key) in ["store", "timer", "flush"].into_iter().enumerate() {
        let message = create_test_message(offset as Offset, key)?;
        records.send(ConsumerRecord::Message(message)).await?;
        timeout(GUARD, events.recv()).await?;
    }
    let stopped = Instant::now();
    match cause {
        Cause::Recovery => {
            gate.failing.store(5, Ordering::Release);
            gate.fail.notify_one();
            let failing = create_test_message(3, "failing")?;
            records.send(ConsumerRecord::Message(failing)).await?;
        }
        Cause::Shutdown => {
            partition.assignment.relinquish();
        }
    }
    let ended = timeout(limit * 3, &mut partition.handle).await;
    ensure!(ended.is_ok(), "the stopped partition never ended");
    let elapsed = stopped.elapsed();
    ensure!(
        elapsed <= limit + Duration::from_secs(1),
        "the stopped partition ended after {elapsed:?}"
    );
    let refused = refused.load(Ordering::Relaxed);
    ensure!(
        refused == 0,
        "the scheduler refused {refused} timer calls before the cancel signal"
    );
    ensure!(partition.watermark().is_none(), "unfinished work committed");
    Ok(())
}
