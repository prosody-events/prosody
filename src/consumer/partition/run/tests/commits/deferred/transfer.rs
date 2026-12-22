//! A retry can overtake the manager copy of a timer after a crash.

use super::super::super::registry;
use super::super::terminal;
use super::*;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::tests::test_support::TestError;
use crate::consumer::middleware::{FallibleHandler, LeafHandler};
use crate::consumer::{DemandType, EventContext};
use crate::state::manager::test_manager;
use crate::state::session::MarkerAccessExt;
use parking_lot::Mutex;
use std::future::ready;

/// Schedule the successor only on the first call for the original tag.
#[derive(Clone)]
struct RescheduleOnce {
    original: TimerEventRef,
    segment: Uuid,
    calls: Arc<Mutex<Vec<TimerEventRef>>>,
}

impl FallibleHandler for RescheduleOnce {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    async fn on_timer<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        trigger: Trigger,
        _: DemandType,
    ) -> Result<(), TestError> {
        let event = identity(&trigger);
        assert_eq!(
            context.marker_identity().map_err(terminal)?.send_source(),
            timer_source(self.segment, KEY, event),
            "the send source differs from the delivered timer"
        );
        let first = {
            let mut calls = self.calls.lock();
            let first = !calls.contains(&event);
            calls.push(event);
            first
        };
        if first && event == self.original {
            context
                .schedule(trigger.time, TimerType::Application)
                .await
                .map_err(terminal)?;
            context.commit().await.map_err(terminal)?;
        }
        Ok(())
    }

    fn on_message<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: ConsumerMessage<Value>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> {
        ready(Err(terminal(())))
    }

    fn on_excise<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: ConsumerMessage<()>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> {
        ready(Err(terminal(())))
    }

    async fn shutdown(self) {}
}

#[test]
fn a_stale_manager_copy_cannot_erase_a_committed_successor() -> Result<()> {
    // The first owner queued the delivery and armed the retry. It stopped
    // before settlement removed the application timer from the manager.
    let mut fixture = paused(Fixture::new(TimerType::DeferredTimer))?;
    fixture.wakeup.time = fixture
        .original
        .time
        .add_duration(fixture.store.slab_size())?;
    paused(async {
        let (_stream, shared, _shutdown) = fixture.start().await?;
        shared
            .timers
            .schedule_trigger(fixture.original.clone())
            .await?;
        shared
            .timers
            .schedule_trigger(fixture.wakeup.clone())
            .await?;
        Ok(())
    })?;

    paused(async {
        let (stream, shared, _shutdown) = fixture.start().await?;
        let mut stream = pin!(stream);
        let mut pending = [
            timeout(GUARD, stream.next())
                .await?
                .ok_or_eyre("missing first timer")?,
            timeout(GUARD, stream.next())
                .await?
                .ok_or_eyre("missing second timer")?,
        ];
        if pending[0].timer_type() == TimerType::Application {
            pending.swap(0, 1);
        }
        let [reload, stale] = pending;
        let original = identity(&fixture.original);
        ensure!(
            identity(reload.trigger()) == identity(&fixture.wakeup)
                && identity(stale.trigger()) == original,
            "the new owner did not recover both triggers"
        );

        let segment = fixture.store.segment_id();
        let owner = test_manager(
            fixture.raw.clone(),
            fixture.dedup.clone(),
            registry()?,
            segment,
            (),
            MemoryLoader::<Value>::new(),
        );
        let calls = Arc::new(Mutex::new(Vec::with_capacity(3)));
        let leaf = RescheduleOnce {
            original,
            segment,
            calls: Arc::clone(&calls),
        };
        let handler = retry(timer_handler(&shared, LeafHandler::new(leaf))?)?;
        let run = async |event| -> Result<()> {
            let crashed = dispatch(
                UncommittedEvent::Timer(event),
                &handler,
                &shared,
                &owner,
                &fixture.tally,
            )
            .await?;
            ensure!(
                !crashed && !shared.stop.is_set(),
                "the timer stopped before settlement"
            );
            Ok(())
        };
        run(reload).await?;
        let key = &fixture.original.key;
        let row = fixture
            .queue
            .get_next_deferred_timer(key)
            .await?
            .ok_or_eyre("missing committed successor")?;
        let successor = identity(&row.trigger);
        ensure!(
            successor.time == original.time && successor.tag != original.tag,
            "the retry did not install a distinct successor"
        );
        run(stale).await?;
        run(fixture.fired(stream.as_mut()).await?).await?;

        {
            let delivered = calls.lock();
            ensure!(
                delivered.contains(&original) && delivered.contains(&successor),
                "the handler received {delivered:?} and needed {successor:?}"
            );
        }
        ensure!(
            fixture.queue.deferred_times(key).await?.is_empty()
                && fixture.store.retry_slot(key).await?.is_none(),
            "the retry did not drain the queue"
        );
        Ok(())
    })
}
