//! The fires of one owner, and the checks of that owner after each fire.

use std::sync::atomic::Ordering;

use color_eyre::eyre::{OptionExt, Result, bail, ensure};
use futures::{Stream, StreamExt, pin_mut, stream};
use serde_json::Value;
use std::time::Duration;
use tokio::sync::broadcast::Receiver;

use super::owner::Stop;
use super::{Entry, KEY};
use crate::consumer::EventHandler;
use crate::consumer::message::UncommittedEvent;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::defer::message::store::memory::MemoryMessageDeferStore;
use crate::consumer::middleware::run::{FireHandler, RunHandler};
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::run::tests::{Adapter, IDENTITY, Leaf};
use crate::consumer::partition::{Reloads, Runs, ShutdownPhase, Strategy};
use crate::heartbeat::Heartbeat;
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::state::manager::PartitionStateManager;
use crate::state::session::EventSession;
use crate::telemetry::event::{Data, TelemetryEvent, TimerEventType};
use crate::timers::{PendingTimer, TimerManager, TimerType};
use crate::{Key, Offset};

/// What an owner checks after each fire: its defer queue, its timer events,
/// its leaf, and the deferred messages of the trace. The checks stop once the
/// owner reaches its requested fault. A stalled fire never completes, and a
/// shutdown leaves the work of its fire unfinished.
pub(super) struct Watch<'a> {
    pub(super) queue: &'a MemoryMessageDeferStore,
    pub(super) events: Receiver<TelemetryEvent>,
    pub(super) leaf: &'a Leaf,
    pub(super) entries: &'a [Entry],
    pub(super) stop: &'a Stop<'a>,
}

/// The queue head of the key before a fire, and what the leaf did before it.
struct Before {
    head: Option<(Offset, u32)>,
    calls: usize,
    reads: usize,
}

impl Watch<'_> {
    /// The state before a fire.
    async fn before(&self) -> Result<Before> {
        Ok(Before {
            head: self
                .queue
                .get_next_deferred_message(&Key::from(KEY))
                .await?,
            calls: self.leaf.calls.load(Ordering::SeqCst),
            reads: self.leaf.reads.lock().len(),
        })
    }

    /// Checks fire `fire`, which started at `before`.
    ///
    /// The head keeps the retry count of a single reload: each transient
    /// failure of the head's message adds 1, and a new head has the count of
    /// the transient failures of its message in this fire. Each fire after
    /// the first completes the head or raises its retry count. The first fire
    /// is exempt, because the first admission of an owner can retire its
    /// trigger. A fire emits at most one timer dispatch event and one result
    /// event, and a fire that called the handler emits both.
    async fn check(&mut self, fire: usize, before: Before) -> Result<()> {
        if self.stop.reached() {
            return Ok(());
        }
        let after = self
            .queue
            .get_next_deferred_message(&Key::from(KEY))
            .await?;
        if let (Some(head), Some(after)) = (before.head, after) {
            let failed = self.failed(before.reads, after.0)?;
            let expected = if after.0 == head.0 {
                head.1 + failed
            } else {
                failed
            };
            ensure!(
                after.1 == expected,
                "fire {fire} left the head at {after:?}, from {head:?}, with {failed} failed calls"
            );
        }
        if let (Some(head), true) = (before.head, fire > 0) {
            ensure!(
                after.is_none_or(|after| after > head),
                "a fire left the head at {after:?}, from {head:?}"
            );
        }

        let (dispatched, resolved) = self.timer_events();
        let called = self.leaf.calls.load(Ordering::SeqCst) > before.calls;
        ensure!(
            dispatched == resolved && dispatched <= 1 && (dispatched == 1 || !called),
            "fire {fire} emitted {dispatched} dispatch events and {resolved} result events, and \
             it called the handler: {called}"
        );
        Ok(())
    }

    /// The transient failures of the calls of the message at `offset`, after
    /// the first `reads` counting calls of the leaf.
    fn failed(&self, reads: usize, offset: Offset) -> Result<u32> {
        let index = usize::try_from(offset)?;
        if self.entries.get(index) != Some(&Entry::Heals) {
            return Ok(0);
        }
        let failed = self.leaf.reads.lock()[reads..]
            .iter()
            .filter(|&&(call, attempt, _)| call == index && attempt < Entry::HEALS_AT)
            .count();
        Ok(u32::try_from(failed)?)
    }

    /// The timer dispatch events and the timer result events since the last
    /// call.
    fn timer_events(&mut self) -> (usize, usize) {
        let (mut dispatched, mut resolved) = (0, 0);
        while let Ok(event) = self.events.try_recv() {
            if let Data::Timer(timer) = &*event.data {
                match timer.event_type {
                    TimerEventType::Dispatched { .. } => dispatched += 1,
                    TimerEventType::Succeeded { .. } | TimerEventType::Failed { .. } => {
                        resolved += 1;
                    }
                    TimerEventType::Scheduled | TimerEventType::Cancelled => {}
                }
            }
        }
        (dispatched, resolved)
    }
}

/// Fires the retry timers of the key through the strategy of the partition
/// until none remains or the partition shuts down, and returns the count of
/// fires. A `limit` of 1 dispatches each fire as a single reload, and a larger
/// one as reload runs. Checks each fire when a watch is present. Fails after
/// `bound` fires.
pub(super) async fn serve<T, M>(
    stream: impl Stream<Item = PendingTimer<Adapter>>,
    handler: &T,
    services: Services<'_, Adapter, M>,
    timers: &TimerManager<Adapter>,
    (bound, limit): (usize, usize),
    mut watch: Option<Watch<'_>>,
) -> Result<usize>
where
    T: RunHandler + FireHandler + EventHandler<Payload = <T as FallibleHandler>::Payload> + Sync,
    T: FallibleHandler<Payload = Value>,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
{
    pin_mut!(stream);
    let key = Key::from(KEY);
    let strategy = Runs::new(limit).map(Reloads);
    for fire in 0..bound {
        if *services.shutdown_rx.borrow() != ShutdownPhase::Running {
            return Ok(fire);
        }
        let scheduled = timers
            .scheduled_times(&key, TimerType::DeferredMessage)
            .await?;
        if scheduled.is_empty() {
            return Ok(fire);
        }
        let timer = stream.next().await.ok_or_eyre("the timer stream ended")?;
        let before = match &mut watch {
            Some(watch) => {
                let before = watch.before().await?;
                Some((watch, before))
            }
            None => None,
        };

        let events = stream::iter([UncommittedEvent::Timer(timer)]);
        let heartbeat = Heartbeat::new("reload", Duration::from_hours(1));
        let spans = SpanRelation::default();
        Box::pin(strategy.process(handler, services, IDENTITY, spans, events, heartbeat)).await;

        if let Some((watch, before)) = before {
            watch.check(fire, before).await?;
        }
    }
    bail!("the retry timers fired {bound} times and did not stop")
}
