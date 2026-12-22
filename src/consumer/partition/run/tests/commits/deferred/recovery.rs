//! Inspect the durable retry at each decision boundary. Restart twice
//! to check that recovery can also lose the reply to a completed write.

use super::*;
use crate::consumer::middleware::LeafHandler;
use crate::consumer::middleware::tests::test_support::ScriptedHandler;
use crate::decision::Source;
use crate::error::ErrorCategory;
use crate::state::manager::test_manager;
use crate::state::session::Reload;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::state::tests::support::Hold;
use crate::tests::transactional::broker::Broker;
use crate::timers::datetime::CompactDateTime;
use crate::timers::retry::{Authority, Completion, RetryWrite};
use color_eyre::eyre::bail;
use parking_lot::Mutex;

use super::super::super::registry;

impl Fixture {
    pub(super) async fn instruction(&self, traffic: Traffic, writes: bool) -> Result<Option<i32>> {
        let key = &self.original.key;
        let slot = self
            .store
            .retry_slot(key)
            .await?
            .ok_or_eyre("lost the retry")?;
        ensure!(
            slot.trigger.tag != self.wakeup.tag,
            "the next retry reused its tag"
        );
        let kafka = matches!(traffic, Traffic::Selected(_));
        let staged = writes && !matches!(traffic, Traffic::Commit);
        if !kafka && !staged {
            ensure!(
                slot.completion.is_none(),
                "a queue commit left an instruction"
            );
            return Ok(None);
        }

        let work = slot.completion.ok_or_eyre("missing instruction")?;
        ensure!(
            work.retry == identity(&self.wakeup)
                && work.original == identity(&self.original)
                && matches!(work.authority, Authority::Kafka) == kafka,
            "the retry carries the wrong instruction {work:?}"
        );
        if kafka && !matches!(traffic, Traffic::Selected(Some(Stall::Deciding))) {
            let expected = Source::Timer {
                fired: identity(&self.wakeup),
                reload: Some(Reload::Timer(identity(&self.original))),
            };
            ensure!(
                self.tally.decisions.lock().first().is_some_and(
                    |entry| matches!(entry.decision.runs(), [run] if run.source == expected)
                ),
                "the Kafka decision names the wrong delivery"
            );
        }
        let next = work.successor.ok_or_eyre("missing successor")?;
        ensure!(
            next.tag != self.original.tag,
            "a successor reused the original tag"
        );
        Ok(Some(next.tag))
    }

    pub(super) async fn check_crash(&self, stall: Stall) -> Result<()> {
        let key = &self.wakeup.key;
        let decided = self.decisions.saved().await?.is_some();
        ensure!(
            decided == matches!(stall, Stall::Decided | Stall::Clearing),
            "unexpected decision at {stall:?}"
        );
        if self.wakeup.timer_type == TimerType::DeferredMessage {
            ensure!(
                self.messages.is_deferred(key).await?.is_some(),
                "the deferred message vanished at {stall:?}"
            );
        } else {
            let row = self
                .queue
                .get_next_deferred_timer(key)
                .await?
                .ok_or_eyre("missing row")?;
            let original = matches!(stall, Stall::Deciding | Stall::Decided);
            ensure!(
                (identity(&row.trigger) == identity(&self.original)) == original
                    && row.next.is_none(),
                "the queue holds the wrong delivery at {stall:?}"
            );
        }
        Ok(())
    }

    fn restart(&self) -> Broker {
        let broker = self.tally.broker.restarted();
        broker.expire();
        broker
    }

    /// A failed marker read cannot authorize the next retry.
    pub(super) async fn incomplete(&self, publisher: &Publisher) -> Result<()> {
        let poison = Poison::MarkerRead(ErrorCategory::Permanent);
        let failing =
            FailingCellStore::with_handle(self.raw.clone(), Arc::new(Mutex::new(Some(poison))));
        let cells = selected::Cells::new(failing);
        let broker = self.restart();
        let blocked = selected::owner(
            &cells,
            self.dedup.clone(),
            self.store.segment_id(),
            &broker,
            self.decisions.clone(),
        )?;
        let (stream, shared, _shutdown) = self.start().await?;
        let mut stream = pin!(stream);
        let event = self.fired(stream.as_mut()).await?;
        let fired = identity(event.trigger());
        let crashed = self.dispatch(publisher, event, &shared, &blocked).await?;
        ensure!(
            !crashed && shared.stop.is_set() && cells.marker_reads() > 0,
            "incomplete admission did not stop the owner"
        );
        let slot = self.store.retry_slot(&self.wakeup.key).await?;
        ensure!(
            slot.is_some_and(|slot| slot.matches(fired)),
            "incomplete admission lost the retry"
        );
        self.check_crash(Stall::Deciding).await
    }

    /// Kafka has published. Lose the reply to the queue mutation during recovery.
    pub(super) async fn lose_reply(&self) -> Result<()> {
        let gate = Arc::new(Hold::default());
        gate.arm(1);
        let queue = self.queue.reassigned().with_reply(gate.clone());
        let (_stream, shared, _shutdown) = self.start_with(queue).await?;
        let broker = self.restart();
        let owner = selected::owner(
            &self.cells,
            self.dedup.clone(),
            self.store.segment_id(),
            &broker,
            self.decisions.clone(),
        )?;
        select! {
            entered = timeout(GUARD, gate.entered()) => entered?,
            _ = owner.recover(&shared.timers) => bail!("recovery skipped queue completion"),
        }
        ensure!(
            self.tally.broker.commits() == 1,
            "the queue changed before Kafka published"
        );
        self.check_crash(Stall::Clearing).await
    }

    /// A conflicting instruction must leave the decision for repair.
    async fn conflicts(&self) -> Result<()> {
        let slot = self
            .store
            .retry_slot(&self.original.key)
            .await?
            .ok_or_eyre("missing retry after publication")?;
        let changes: [fn(&mut Completion); 4] = [
            |work| work.retry.tag ^= 1_i32,
            |work| work.retry.time = CompactDateTime::MIN,
            |work| work.original.tag ^= 1_i32,
            |work| work.original.time = CompactDateTime::MIN,
        ];
        for change in changes {
            let mut damaged = slot.clone();
            let work = damaged
                .completion
                .as_mut()
                .ok_or_eyre("missing instruction")?;
            change(work);
            self.store.write_retry(&damaged, RetryWrite::Keep).await?;

            let broker = self.restart();
            let owner = selected::owner(
                &self.cells,
                self.dedup.clone(),
                self.store.segment_id(),
                &broker,
                self.decisions.clone(),
            )?;
            let (_stream, shared, _shutdown) = self.start().await?;
            ensure!(
                timeout(GUARD, owner.recover(&shared.timers)).await?.is_err(),
                "recovery accepted a conflicting instruction {damaged:?}"
            );
            self.check_crash(Stall::Clearing).await?;
        }
        self.store.write_retry(&slot, RetryWrite::Keep).await?;
        Ok(())
    }

    /// Stop after the recovery owner clears the decision but before it sees the reply.
    pub(super) async fn interrupt(&self) -> Result<()> {
        if self.wakeup.timer_type == TimerType::DeferredTimer {
            self.conflicts().await?;
        }
        let crashed = &self.tally.crashed;
        let broker = self.restart();
        let partial = selected::owner(
            &self.cells,
            self.dedup.clone(),
            self.store.segment_id(),
            &broker,
            self.decisions.stalling(Stall::Cleared, crashed.clone()),
        )?;
        let (_stream, shared, _shutdown) = self.start().await?;
        let interrupted = async {
            select! {
                () = crashed.notified() => true,
                _ = partial.recover(&shared.timers) => false,
            }
        };
        ensure!(
            timeout(GUARD, interrupted).await?,
            "recovery missed its crash point"
        );
        self.check_crash(Stall::Cleared).await
    }

    pub(super) async fn resume(&self, publisher: &Publisher, point: Stall) -> Result<()> {
        let broker = self.restart();
        let owner = selected::owner(
            &self.cells,
            self.dedup.clone(),
            self.store.segment_id(),
            &broker,
            self.decisions.clone(),
        )?;
        let (stream, shared, _shutdown) = self.start().await?;
        timeout(GUARD, owner.recover(&shared.timers)).await??;
        // After a timer decision the next retry belongs to the successor.
        if self.wakeup.timer_type == TimerType::DeferredMessage || point == Stall::Deciding {
            let mut stream = pin!(stream);
            let event = self.fired(stream.as_mut()).await?;
            let crashed = self.dispatch(publisher, event, &shared, &owner).await?;
            ensure!(
                !crashed && !shared.stop.is_set(),
                "the retry stopped before completion"
            );
        }
        Ok(())
    }

    /// A stale removal leaves the successor. Its own delivery drains both indexes.
    pub(super) async fn deliver(&self, prepared: Option<i32>) -> Result<()> {
        let key = &self.original.key;
        let stale = self
            .queue
            .recover(key, self.original.time, self.original.tag, None, None)
            .await?;
        self.queue.finish(stale).await?;
        let row = self
            .queue
            .get_next_deferred_timer(key)
            .await?
            .ok_or_eyre("lost the successor")?;
        let next = identity(&row.trigger);
        ensure!(
            next.time == self.original.time
                && next.tag != self.original.tag
                && prepared.is_none_or(|tag| tag == next.tag)
                && row.retry_count == 0
                && row.next.is_none()
                && self.queue.deferred_times(key).await? == [next.time],
            "wrong successor {row:?}"
        );
        let slot = self
            .store
            .retry_slot(key)
            .await?
            .ok_or_eyre("lost the successor retry")?;
        let (stream, shared, _shutdown) = self.start().await?;
        ensure!(
            shared
                .timers
                .scheduled_times(key, TimerType::Application)
                .await?
                .is_empty(),
            "the manager holds a second copy of the successor"
        );
        let leaf = ScriptedHandler::success();
        let handler = retry(timer_handler(&shared, LeafHandler::new(leaf.clone()))?)?;
        let owner = test_manager(
            self.raw.clone(),
            self.dedup.clone(),
            registry()?,
            self.store.segment_id(),
            (),
            MemoryLoader::<Value>::new(),
        );
        let mut stream = pin!(stream);
        let event = self.fired(stream.as_mut()).await?;
        ensure!(
            slot.matches(identity(event.trigger())),
            "the wrong retry fired"
        );
        let crashed = dispatch(
            UncommittedEvent::Timer(event),
            &handler,
            &shared,
            &owner,
            &self.tally,
        )
        .await?;
        let source = timer_source(self.store.segment_id(), KEY, next);
        ensure!(
            !crashed
                && !shared.stop.is_set()
                && leaf.send_sources() == [source]
                && self.queue.deferred_times(key).await?.is_empty()
                && self.store.retry_slot(key).await?.is_none(),
            "the successor did not drain exactly once"
        );
        for time in [self.wakeup.time, slot.trigger.time] {
            let slab = time.epoch_seconds() / self.store.slab_size().seconds();
            ensure!(
                pin!(self.store.get_slab_triggers_all_types(slab))
                    .next()
                    .await
                    .transpose()?
                    .is_none(),
                "a slab entry survived the drain"
            );
        }
        Ok(())
    }
}
