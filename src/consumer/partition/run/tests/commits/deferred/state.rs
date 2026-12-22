//! A state-only commit can name a timer behind another queue head.
//! Admission must resolve it before a message uses the same key.

use super::super::super::{COUNT, Script, Step, events, registry, tracker};
use super::super::terminal;
use super::*;
use crate::codec::JsonCodec;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::tests::test_support::{TestError, committed_json_value};
use crate::consumer::middleware::{FallibleHandler, LeafHandler};
use crate::consumer::startup::CLOCK_MARGIN;
use crate::consumer::{DemandType, EventContext};
use crate::state::descriptor::{Registered, value_state};
use crate::state::manager::{Admission, test_manager};
use crate::state::session::MarkerAccessExt;
use crate::state::store::CellStore;
use crate::state::tests::cell_suite::{Cut, FailingCellStore, Poison};
use crate::state::tests::support::HoldingCellStore;
use crate::state::{CollectionId, EventRef, StateKey, StateName, StateType};
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::retry::{Authority, RetryWrite};
use color_eyre::eyre::bail;
use parking_lot::Mutex;
use std::collections::BTreeMap;

/// Simulate a remaining queue lifetime longer than the test manager's dedup TTL.
const REMAINING: CompactDuration = CompactDuration::new(3600);

#[derive(Clone)]
struct Earlier {
    queue: MemoryTimerDeferStore,
    original: TimerEventRef,
    observed: Arc<Mutex<Option<bool>>>,
}

impl FallibleHandler for Earlier {
    type Payload = Value;
    type Output = ();
    type Error = TestError;

    async fn on_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        _: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        context
            .marker_identity()
            .map_err(terminal)?
            .set_remaining(REMAINING);
        let earlier = CompactDateTime::from(trigger.time.epoch_seconds() - 1);
        for time in [earlier, trigger.time] {
            context
                .schedule(time, TimerType::Application)
                .await
                .map_err(terminal)?;
        }
        context
            .state(Registered::new(value_state::<JsonCodec>(COUNT)))
            .map_err(terminal)?
            .set(json!(1))
            .await
            .map_err(terminal)?;
        Ok(())
    }

    async fn on_message<C>(
        &self,
        _: C,
        _: ConsumerMessage<Value>,
        _: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        let probe = self
            .queue
            .recover(
                &Key::from(KEY),
                self.original.time,
                self.original.tag,
                None,
                None,
            )
            .await
            .map_err(terminal)?;
        *self.observed.lock() = Some(probe.matches());
        Ok(())
    }

    async fn on_excise<C>(
        &self,
        _: C,
        _: ConsumerMessage<()>,
        _: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        Err(terminal(()))
    }

    async fn shutdown(self) {}
}

#[test]
fn a_message_resolves_the_committed_timer_behind_an_earlier_head() -> Result<()> {
    for cut in [
        Cut::Start,
        Cut::Middle {
            promoted: 0,
            erased: 0,
        },
    ] {
        let fixture = paused(Fixture::new(TimerType::DeferredTimer))?;
        let (head, next, retry) = paused(fixture.interrupt_promotion(cut))?;
        let committed = matches!(cut, Cut::Middle { .. });
        paused(fixture.message_first(head, next, retry, committed))?;
        if committed {
            paused(fixture.reuse(retry))?;
        }
    }
    Ok(())
}

impl Fixture {
    fn earlier(&self) -> Earlier {
        Earlier {
            queue: self.queue.clone(),
            original: identity(&self.original),
            observed: Arc::default(),
        }
    }

    async fn interrupt_promotion(&self, cut: Cut) -> Result<(TimerEventRef, i32, TimerEventRef)> {
        let name = StateName::try_new(COUNT)?;
        let poison = Poison::Cuts(BTreeMap::from([(name.clone(), cut)]));
        let cells = HoldingCellStore::new(FailingCellStore::with_handle(
            self.raw.clone(),
            Arc::new(Mutex::new(Some(poison))),
        ));
        let holds = cells.holds();
        holds.commit_provisional().arm(1);
        let segment = self.store.segment_id();
        let manager = test_manager(
            cells,
            self.dedup.clone(),
            registry()?,
            segment,
            (),
            MemoryLoader::<Value>::new(),
        );
        let (stream, shared, _shutdown) = self.start().await?;
        let mut stream = pin!(stream);
        shared.timers.schedule_trigger(self.wakeup.clone()).await?;
        let event = UncommittedEvent::Timer(self.fired(stream.as_mut()).await?);
        let handler = retry(timer_handler(&shared, LeafHandler::new(self.earlier()))?)?;
        select! {
            entered = timeout(GUARD, holds.commit_provisional().entered()) => entered?,
            ended = dispatch(event, &handler, &shared, &manager, &self.tally) =>
                bail!("dispatch ended before the promotion stopped: {ended:?}"),
        }

        let key = &self.original.key;
        let id = CollectionId::new(
            StateKey::new(segment, key.clone()),
            StateType::Application,
            name,
        );
        let markers = self.raw.marker_state(&id).await?;
        let staged = markers
            .staged
            .ok_or_eyre("the cut lost the pending stage")?;
        let slot = self
            .store
            .retry_slot(key)
            .await?
            .ok_or_eyre("missing retry")?;
        let work = slot.completion.ok_or_eyre("missing state instruction")?;
        ensure!(
            work.authority == Authority::State(staged.stage())
                && work.retry == identity(&self.wakeup)
                && work.original == identity(&self.original)
                && staged.event() == EventRef::Timer(work.retry)
                && staged.dedup().is_none()
                && staged.evidence_ttl()
                    == REMAINING.checked_add(CompactDuration::try_from(CLOCK_MARGIN)?)?,
            "the stage lost its identity or expiry"
        );
        ensure!(
            markers
                .committed
                .is_some_and(|marker| marker.certifies(&staged))
                == matches!(cut, Cut::Middle { .. }),
            "the promote stopped on the wrong side of the commit"
        );
        let head = self
            .queue
            .get_next_deferred_timer(key)
            .await?
            .ok_or_eyre("missing earlier timer")?;
        ensure!(
            head.trigger.time < self.original.time
                && self
                    .queue
                    .recover(key, self.original.time, self.original.tag, None, None)
                    .await?
                    .matches(),
            "the earlier timer did not precede the pending delivery"
        );
        let next = work.successor.ok_or_eyre("lost the final schedule")?;
        Ok((identity(&head.trigger), next.tag, identity(&slot.trigger)))
    }

    async fn message_first(
        &self,
        head: TimerEventRef,
        next: i32,
        retry_id: TimerEventRef,
        committed: bool,
    ) -> Result<()> {
        let segment = self.store.segment_id();
        let manager = test_manager(
            self.raw.clone(),
            self.dedup.clone(),
            registry()?,
            segment,
            (),
            MemoryLoader::<Value>::new(),
        );
        let (_stream, shared, _shutdown) = self.start().await?;
        let leaf = self.earlier();
        let handler = retry(timer_handler(&shared, LeafHandler::new(leaf.clone()))?)?;
        let script = Script::one_key(&[Step::Count], 1);
        let ([mut messages, ..], _) = events(&script, &tracker(1)).await?;
        let event = messages.pop_front().ok_or_eyre("missing message")?;
        let crashed = dispatch(event, &handler, &shared, &manager, &self.tally).await?;
        ensure!(
            !crashed && !shared.stop.is_set() && *leaf.observed.lock() == Some(!committed),
            "the message saw the wrong delivery"
        );
        let key = &self.original.key;
        let first = self
            .queue
            .get_next_deferred_timer(key)
            .await?
            .ok_or_eyre("lost the earlier head")?;
        let tag = if committed { next } else { self.original.tag };
        let state =
            committed_json_value(&self.raw, StateKey::new(segment, key.clone()), COUNT).await?;
        ensure!(
            identity(&first.trigger) == head
                && self.queue.deferred_times(key).await? == [head.time, self.original.time]
                && self
                    .queue
                    .recover(key, self.original.time, tag, None, None)
                    .await?
                    .matches()
                && self
                    .store
                    .retry_slot(key)
                    .await?
                    .is_some_and(|slot| slot.matches(retry_id))
                && state == committed.then(|| json!(1)),
            "admission lost the earlier head, delivery, retry or count"
        );
        Ok(())
    }

    async fn admit_again(&self) -> Result<Admission> {
        let manager = test_manager(
            self.raw.clone(),
            self.dedup.clone(),
            registry()?,
            self.store.segment_id(),
            (),
            MemoryLoader::<Value>::new(),
        );
        let (_stream, shared, _shutdown) = self.start().await?;
        Ok(timeout(
            GUARD,
            manager.admit(self.original.key.clone(), &shared.timers, &shared.shutdown_rx),
        )
        .await?)
    }

    /// A later append can reuse both the original time and tag. Even then
    /// the committed stage must match both parts of the retry identity.
    async fn reuse(&self, retry: TimerEventRef) -> Result<()> {
        let key = &self.original.key;
        self.queue.append_deferred_timer(&self.original).await?;
        let slot = self
            .store
            .retry_slot(key)
            .await?
            .ok_or_eyre("missing retry after admission")?;
        let mut damaged = slot.clone();
        for changed in [
            TimerEventRef {
                time: CompactDateTime::MIN,
                ..identity(&self.wakeup)
            },
            TimerEventRef {
                tag: self.wakeup.tag ^ 1_i32,
                ..identity(&self.wakeup)
            },
        ] {
            damaged
                .completion
                .as_mut()
                .ok_or_eyre("missing instruction")?
                .retry = changed;
            self.store.write_retry(&damaged, RetryWrite::Keep).await?;
            ensure!(
                self.admit_again().await? == Admission::Incomplete,
                "admission accepted a conflicting retry {changed:?}"
            );
        }

        self.store.write_retry(&slot, RetryWrite::Keep).await?;
        ensure!(
            self.admit_again().await? == Admission::Fresh
                && self
                    .queue
                    .recover(key, self.original.time, self.original.tag, None, None)
                    .await?
                    .matches()
                && self
                    .store
                    .retry_slot(key)
                    .await?
                    .is_some_and(|slot| slot.matches(retry)),
            "a repeated stage changed a new delivery with the old tag"
        );
        Ok(())
    }
}
