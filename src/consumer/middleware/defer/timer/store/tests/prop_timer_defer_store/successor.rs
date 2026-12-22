//! Check explicit commits, final outcomes and a lost completion reply.

use super::apply::create_test_trigger;
use crate::Key;
use crate::consumer::middleware::defer::timer::store::{
    MemoryTimerDeferStore, Next, Selected, TimerDeferStore,
};
use crate::error::{ClassifyError, ErrorCategory};
use crate::test_util::sampled_remote_context;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use color_eyre::Result;
use color_eyre::eyre::OptionExt;
use opentelemetry::trace::TraceContextExt;
use quickcheck::{Arbitrary, Gen};
use uuid::Uuid;

pub(crate) trait Reload: TimerDeferStore {
    fn evict(&self, key: &Key);
}

impl Reload for MemoryTimerDeferStore {
    fn evict(&self, _: &Key) {}
}

#[derive(Clone, Copy, Debug)]
enum Outcome {
    Commit,
    Recover,
    Abort,
}

#[derive(Clone, Debug)]
pub(super) struct Case {
    tag: i32,
    retry: u32,
    stage: Uuid,
    time: u32,
    earlier: bool,
    later: bool,
    requests: [bool; 2],
    outcome: Outcome,
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        // Exercise both signed ranges without a Cassandra expiry after
        // 2038. The upper range exceeds the TTL limit and has no expiry.
        let offset = u32::from(u16::arbitrary(g)) + 1;
        let time = if bool::arbitrary(g) {
            offset
        } else {
            u32::MAX - offset
        };
        Self {
            time,
            tag: i32::arbitrary(g),
            retry: u32::arbitrary(g) % 100 + 1,
            stage: Uuid::from_u128(u128::from(u64::arbitrary(g))),
            earlier: bool::arbitrary(g),
            later: bool::arbitrary(g),
            requests: [bool::arbitrary(g), bool::arbitrary(g)],
            outcome: match u8::arbitrary(g) % 3 {
                0 => Outcome::Commit,
                1 => Outcome::Recover,
                _ => Outcome::Abort,
            },
        }
    }
}

async fn head<S: Reload>(store: &S, key: &Key) -> Result<Selected> {
    store
        .get_next_deferred_timer(key)
        .await?
        .ok_or_eyre("the queue lost a delivery")
}

impl Case {
    /// Protect an explicit request at the minimum and behind an earlier
    /// delivery. Clear the neighbors twice under the same owner.
    async fn setup<S: Reload>(&self, store: &S, key: &Key, next: &Next) -> Result<Selected> {
        let time = CompactDateTime::from(self.time);
        let low = create_test_trigger(key, CompactDateTime::from(self.time - 1), 5);
        let high = create_test_trigger(key, CompactDateTime::from(self.time + 1), 7);
        let duplicate = create_test_trigger(key, time, self.tag.wrapping_sub(1));
        store
            .defer_first_timer(&create_test_trigger(key, time, self.tag))
            .await?;
        store.set_retry_count(key, self.retry).await?;
        let mut selected = head(store, key).await?;

        // A short retry limits even a row that has no expiry.
        let window = CompactDuration::new(360 + self.time % 86_400);
        let latest = CompactDateTime::now()?.add_duration(self.retry.into())?;
        let retry = latest.add_duration(window)?;
        assert_eq!(
            selected.rejoin_until(retry, window),
            Some(latest),
            "the new Kafka window would outlive its retry"
        );

        let invalid = Next {
            tag: self.tag,
            context: next.context.clone(),
        };
        assert!(
            store
                .set_successor(&selected, Some(&invalid))
                .await
                .is_err(),
            "the successor reused the original tag"
        );
        store.set_successor(&selected, Some(next)).await?;
        selected.next = Some(next.clone());
        store.append_deferred_timer(&duplicate).await?;

        for cold in [false, true] {
            store.append_deferred_timer(&high).await?;
            store.append_deferred_timer(&low).await?;
            if cold {
                store.evict(key);
            }
            store.append_deferred_timer(&duplicate).await?;
            assert!(
                store.has_time(key, time).await?,
                "the probe missed a queued time"
            );
            assert_eq!(
                store.deferred_times(key).await?,
                [low.time, time, high.time],
                "the queue lost unsigned time order"
            );
            store.clear_except(&selected).await?;
            store.evict(key);
            assert!(
                !store.has_time(key, high.time).await?,
                "the probe found a cleared time"
            );
            assert_eq!(
                store.deferred_times(key).await?,
                [time],
                "the clear kept an intervening timer"
            );
            selected = head(store, key).await?;
            assert_eq!(
                (selected.trigger.tag, selected.retry_count),
                (self.tag, self.retry),
                "the duplicate replaced the original"
            );
            let saved = selected
                .next
                .as_ref()
                .ok_or_eyre("a duplicate erased the explicit request")?;
            assert_eq!(saved.tag, next.tag, "the successor tag changed");
            assert_eq!(
                saved.context.span().span_context(),
                next.context.span().span_context(),
                "the successor trace changed"
            );
        }

        if !self.requests[0] {
            store.set_successor(&selected, None).await?;
            selected.next = None;
        }
        if self.later {
            store.append_deferred_timer(&high).await?;
        }
        if self.earlier {
            store.append_deferred_timer(&low).await?;
        }
        Ok(selected)
    }

    pub(super) async fn check<S: Reload>(&self, store: &S, key: &Key) -> Result<()> {
        let next = Next {
            tag: self.tag.wrapping_add(1),
            context: sampled_remote_context(),
        };
        let selected = self.setup(store, key, &next).await?;
        let time = selected.trigger.time;
        let stage = Some((self.stage, CompactDuration::new(600)));
        let [explicit, schedule] = self.requests;
        let requested = schedule.then(|| next.clone());
        let plan = store.prepare(&selected, requested.clone(), stage).await?;
        let alone = !self.earlier && !self.later;
        assert_eq!(
            plan.drains(),
            alone && !schedule,
            "incorrect retry coverage"
        );
        let mut installed = schedule;
        let plan = match self.outcome {
            Outcome::Commit => plan,
            Outcome::Recover => {
                store.evict(key);
                let replay = store
                    .recover(key, time, self.tag, requested.clone(), stage)
                    .await?;
                assert!(replay.matches(), "recovery lost the original");
                assert_eq!(
                    replay.drains(),
                    plan.drains(),
                    "recovery changed retry coverage"
                );
                replay
            }
            Outcome::Abort => {
                store.evict(key);
                if self.earlier {
                    store
                        .remove_deferred_timer(key, CompactDateTime::from(self.time - 1))
                        .await?;
                }
                let row = head(store, key).await?;
                assert_eq!(
                    (row.trigger.tag, row.retry_count),
                    (self.tag, self.retry),
                    "preparation changed the row"
                );
                assert_eq!(
                    row.next.as_ref().map(|n| n.tag),
                    explicit.then_some(next.tag),
                    "an abort lost the explicit result"
                );
                installed = explicit;
                store.prepare(&row, row.next.clone(), None).await?
            }
        };
        store.finish(plan).await?;
        if installed {
            // A repeat can arrive behind an earlier head. Keep the installed
            // tag even if an interrupted transfer follows the schedule.
            store.append_deferred_timer(&selected.trigger).await?;
            store.defer_additional_timer(&selected.trigger).await?;
            store.defer_additional_timer(&selected.trigger).await?;
        }
        store.evict(key);
        if self.earlier && !matches!(self.outcome, Outcome::Abort) {
            let earlier = head(store, key).await?;
            assert_eq!(
                (
                    earlier.trigger.time,
                    earlier.trigger.tag,
                    earlier.retry_count
                ),
                (CompactDateTime::from(self.time - 1), 5_i32, 0_u32),
                "the completion moved the earlier head"
            );
            store
                .remove_deferred_timer(key, earlier.trigger.time)
                .await?;
        }
        self.replay(store, &selected, &next, installed).await?;
        if (installed || self.later) && !matches!(self.outcome, Outcome::Abort) {
            // Keep the stamp live while the application cancels the old
            // delivery and schedules a new one with the original tag.
            if !self.later {
                let later = create_test_trigger(key, CompactDateTime::from(self.time + 1), 7);
                store.append_deferred_timer(&later).await?;
            }
            store.remove_deferred_timer(key, time).await?;
            store.append_deferred_timer(&selected.trigger).await?;
            store.evict(key);
            let reused = store.recover(key, time, self.tag, requested, stage).await?;
            assert!(!reused.matches(), "an applied stage matched a reused tag");
            store.finish(reused).await?;
            assert_eq!(
                head(store, key).await?.trigger.tag,
                self.tag,
                "replay changed a reused tag"
            );
        }
        store.delete_key(key).await?;
        Ok(())
    }

    async fn replay<S: Reload>(
        &self,
        store: &S,
        selected: &Selected,
        next: &Next,
        installed: bool,
    ) -> Result<()> {
        let key = &selected.trigger.key;
        let time = selected.trigger.time;
        let requested = self.requests[1].then(|| next.clone());
        let expected_times: Vec<_> = installed
            .then_some(time)
            .into_iter()
            .chain(self.later.then_some(CompactDateTime::from(self.time + 1)))
            .collect();
        assert_eq!(
            store.deferred_times(key).await?,
            expected_times,
            "completion changed a neighboring row"
        );
        store.set_retry_count(key, self.retry).await?;
        for _ in 0_u8..2 {
            store.evict(key);
            let stale = store
                .recover(key, time, self.tag, requested.clone(), None)
                .await?;
            assert_eq!(
                stale.drains(),
                !installed && !self.later,
                "a lost reply changed retry coverage"
            );
            assert!(!stale.matches(), "a stale tag matched the new delivery");
            store.finish(stale).await?;
            let actual = store.get_next_deferred_timer(key).await?;
            let expected = if installed {
                Some((time, next.tag, self.retry))
            } else {
                self.later
                    .then_some((CompactDateTime::from(self.time + 1), 7_i32, self.retry))
            };
            if installed {
                let row = actual
                    .as_ref()
                    .ok_or_eyre("the completion lost the successor")?;
                assert_eq!(
                    row.context.span().span_context(),
                    next.context.span().span_context(),
                    "the completion lost the trace"
                );
            }
            assert_eq!(
                actual
                    .as_ref()
                    .and_then(|row| row.next.as_ref())
                    .map(|next| next.tag),
                installed.then_some(self.tag),
                "the transfer lost a distinct delivery or created a duplicate"
            );
            assert_eq!(
                actual.map(|row| (row.trigger.time, row.trigger.tag, row.retry_count)),
                expected,
                "a stale completion changed the successor"
            );
        }
        assert!(
            matches!(store.set_successor(selected, Some(next)).await,
            Err(error) if error.classify_error() == ErrorCategory::Terminal),
            "a stale owner recreated a request"
        );

        Ok(())
    }
}
