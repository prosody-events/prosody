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
use std::future::ready;

/// Simulate a remaining queue lifetime longer than the test manager's dedup
/// TTL.
const REMAINING: CompactDuration = CompactDuration::new(3600);

#[derive(Clone)]
struct Earlier {
    queue: MemoryTimerDeferStore,
    original: TimerEventRef,
    observed: Arc<Mutex<Option<bool>>>,
}

impl FallibleHandler for Earlier {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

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
            .set(json!(1_u32))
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

    fn on_excise<C>(
        &self,
        _: C,
        _: ConsumerMessage<()>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(terminal(())))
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
        let (head, next, retry) = paused(interrupt_promotion(&fixture, cut))?;
        let committed = matches!(cut, Cut::Middle { .. });
        paused(message_first(&fixture, head, next, retry, committed))?;
        if committed {
            paused(reuse(&fixture, retry))?;
        }
    }
    Ok(())
}

fn earlier(fixture: &Fixture) -> Earlier {
    Earlier {
        queue: fixture.queue.clone(),
        original: identity(&fixture.original),
        observed: Arc::default(),
    }
}

async fn interrupt_promotion(
    fixture: &Fixture,
    cut: Cut,
) -> Result<(TimerEventRef, i32, TimerEventRef)> {
    let name = StateName::try_new(COUNT)?;
    let poison = Poison::Cuts(BTreeMap::from([(name.clone(), cut)]));
    let cells = HoldingCellStore::new(FailingCellStore::with_handle(
        fixture.raw.clone(),
        Arc::new(Mutex::new(Some(poison))),
    ));
    let holds = cells.holds();
    holds.commit_provisional().arm(1);
    let segment = fixture.store.segment_id();
    let manager = test_manager(
        cells,
        fixture.dedup.clone(),
        registry()?,
        segment,
        (),
        MemoryLoader::<Value>::new(),
    );
    let (stream, shared, _shutdown) = fixture.start().await?;
    let mut stream = pin!(stream);
    shared
        .timers
        .schedule_trigger(fixture.wakeup.clone())
        .await?;
    let event = UncommittedEvent::Timer(fixture.fired(stream.as_mut()).await?);
    let handler = retry(timer_handler(&shared, LeafHandler::new(earlier(fixture)))?)?;
    select! {
        entered = timeout(GUARD, holds.commit_provisional().entered()) => entered?,
        ended = dispatch(event, &handler, &shared, &manager, &fixture.tally) =>
            bail!("dispatch ended before the promotion stopped: {ended:?}"),
    }

    let key = &fixture.original.key;
    let id = CollectionId::new(
        StateKey::new(segment, key.clone()),
        StateType::Application,
        name,
    );
    let markers = fixture.raw.marker_state(&id).await?;
    let staged = markers
        .staged
        .ok_or_eyre("the cut lost the pending stage")?;
    let slot = fixture
        .store
        .retry_slot(key)
        .await?
        .ok_or_eyre("missing retry")?;
    let work = slot.completion.ok_or_eyre("missing state instruction")?;
    ensure!(
        work.authority == Authority::State(staged.stage())
            && work.retry == identity(&fixture.wakeup)
            && work.original == identity(&fixture.original)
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
    let head = fixture
        .queue
        .get_next_deferred_timer(key)
        .await?
        .ok_or_eyre("missing earlier timer")?;
    ensure!(
        head.trigger.time < fixture.original.time
            && fixture
                .queue
                .recover(key, fixture.original.time, fixture.original.tag, None, None)
                .await?
                .matches(),
        "the earlier timer did not precede the pending delivery"
    );
    let next = work.successor.ok_or_eyre("lost the final schedule")?;
    Ok((identity(&head.trigger), next.tag, identity(&slot.trigger)))
}

async fn message_first(
    fixture: &Fixture,
    head: TimerEventRef,
    next: i32,
    retry_id: TimerEventRef,
    committed: bool,
) -> Result<()> {
    let segment = fixture.store.segment_id();
    let manager = test_manager(
        fixture.raw.clone(),
        fixture.dedup.clone(),
        registry()?,
        segment,
        (),
        MemoryLoader::<Value>::new(),
    );
    let (_stream, shared, _shutdown) = fixture.start().await?;
    let leaf = earlier(fixture);
    let handler = retry(timer_handler(&shared, LeafHandler::new(leaf.clone()))?)?;
    let script = Script::one_key(&[Step::Count], 1);
    let ([mut messages, ..], _) = events(&script, &tracker(1)).await?;
    let event = messages.pop_front().ok_or_eyre("missing message")?;
    let crashed = dispatch(event, &handler, &shared, &manager, &fixture.tally).await?;
    ensure!(
        !crashed && !shared.stop.is_set() && *leaf.observed.lock() == Some(!committed),
        "the message saw the wrong delivery"
    );
    let key = &fixture.original.key;
    let first = fixture
        .queue
        .get_next_deferred_timer(key)
        .await?
        .ok_or_eyre("lost the earlier head")?;
    let tag = if committed {
        next
    } else {
        fixture.original.tag
    };
    let state =
        committed_json_value(&fixture.raw, StateKey::new(segment, key.clone()), COUNT).await?;
    ensure!(
        identity(&first.trigger) == head
            && fixture.queue.deferred_times(key).await? == [head.time, fixture.original.time]
            && fixture
                .queue
                .recover(key, fixture.original.time, tag, None, None)
                .await?
                .matches()
            && fixture
                .store
                .retry_slot(key)
                .await?
                .is_some_and(|slot| slot.matches(retry_id))
            && state == committed.then(|| json!(1_u32)),
        "admission lost the earlier head, delivery, retry or count"
    );
    Ok(())
}

async fn admit_again(fixture: &Fixture) -> Result<Admission> {
    let manager = test_manager(
        fixture.raw.clone(),
        fixture.dedup.clone(),
        registry()?,
        fixture.store.segment_id(),
        (),
        MemoryLoader::<Value>::new(),
    );
    let (_stream, shared, _shutdown) = fixture.start().await?;
    Ok(timeout(
        GUARD,
        manager.admit(
            fixture.original.key.clone(),
            &shared.timers,
            &shared.shutdown_rx,
        ),
    )
    .await?)
}

/// A later append can reuse both the original time and tag. Even then
/// the committed stage must match both parts of the retry identity.
async fn reuse(fixture: &Fixture, retry: TimerEventRef) -> Result<()> {
    let key = &fixture.original.key;
    fixture
        .queue
        .remove_deferred_timer(key, fixture.original.time)
        .await?;
    fixture
        .queue
        .append_deferred_timer(&fixture.original)
        .await?;
    let slot = fixture
        .store
        .retry_slot(key)
        .await?
        .ok_or_eyre("missing retry after admission")?;
    let mut damaged = slot.clone();
    for changed in [
        TimerEventRef {
            time: CompactDateTime::MIN,
            ..identity(&fixture.wakeup)
        },
        TimerEventRef {
            tag: fixture.wakeup.tag ^ 1_i32,
            ..identity(&fixture.wakeup)
        },
    ] {
        damaged
            .completion
            .as_mut()
            .ok_or_eyre("missing instruction")?
            .retry = changed;
        fixture
            .store
            .write_retry(&damaged, RetryWrite::Keep)
            .await?;
        ensure!(
            admit_again(fixture).await? == Admission::Incomplete,
            "admission accepted a conflicting retry {changed:?}"
        );
    }

    fixture.store.write_retry(&slot, RetryWrite::Keep).await?;
    ensure!(
        admit_again(fixture).await? == Admission::Fresh
            && fixture
                .queue
                .recover(key, fixture.original.time, fixture.original.tag, None, None)
                .await?
                .matches()
            && fixture
                .store
                .retry_slot(key)
                .await?
                .is_some_and(|slot| slot.matches(retry)),
        "a repeated stage changed a new delivery with the old tag"
    );
    Ok(())
}
