//! Compare the raw queue with the two possible outcomes of a deferred call.

use super::apply::create_test_trigger;
use crate::Key;
use crate::consumer::middleware::defer::timer::store::{
    MemoryTimerDeferStore, Next, Successor, TimerDeferStore, TimerRetryCompletionResult, Window,
};
use crate::error::{ClassifyError, ErrorCategory};
use crate::test_util::sampled_remote_context;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use color_eyre::Result;
use color_eyre::eyre::eyre;
use opentelemetry::trace::TraceContextExt;
use quickcheck::{Arbitrary, Gen};
use uuid::Uuid;

const LOW: u32 = 99;
const CURRENT: u32 = 100;
const HIGH: u32 = 101;
const EARLIER_TAG: i32 = 5;
const LATER_TAG: i32 = 7;

pub(crate) trait Reload: TimerDeferStore {
    fn evict(&self, key: &Key);
}

impl Reload for MemoryTimerDeferStore {
    fn evict(&self, _: &Key) {}
}

#[derive(Clone, Copy, Debug)]
enum Request {
    Schedule,
    Cancel,
}

#[derive(Clone, Debug)]
pub(super) struct Case {
    tag: i32,
    retry: u32,
    window: Window,
    earlier: bool,
    later: bool,
    request: Request,
    abort: bool,
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        Self {
            tag: i32::arbitrary(g),
            retry: u32::arbitrary(g) % 100 + 1,
            window: Window {
                written: CompactDateTime::from(u32::arbitrary(g)),
                ttl: CompactDuration::from(u32::arbitrary(g)),
                assignment: Uuid::from_u128(u128::from(u64::arbitrary(g))),
            },
            earlier: bool::arbitrary(g),
            later: bool::arbitrary(g),
            request: if bool::arbitrary(g) {
                Request::Cancel
            } else {
                Request::Schedule
            },
            abort: bool::arbitrary(g),
        }
    }
}

impl Case {
    async fn prepare<S: Reload>(&self, store: &S, key: &Key, next: &Next) -> Result<Successor> {
        let low = CompactDateTime::from(LOW);
        let time = CompactDateTime::from(CURRENT);
        let high = CompactDateTime::from(HIGH);
        let current = create_test_trigger(key, time, self.tag);
        store.defer_first_timer(&current).await?;
        store.set_retry_count(key, self.retry).await?;
        if self.later {
            store
                .append_deferred_timer(&create_test_trigger(key, high, LATER_TAG))
                .await?;
        }
        Ok(if matches!(self.request, Request::Cancel) {
            store
                .set_successor(
                    key,
                    time,
                    self.tag,
                    &Successor::Waiting(next.clone(), self.window),
                )
                .await?;
            store
                .append_deferred_timer(&create_test_trigger(key, low, EARLIER_TAG))
                .await?;

            // An earlier timer can take the head before a duplicate schedule
            // reaches the queue. The duplicate must keep both delivery tags.
            store.evict(key);
            let duplicate = create_test_trigger(key, time, self.tag.wrapping_sub(1));
            store.append_deferred_timer(&duplicate).await?;
            store.remove_deferred_timer(key, low).await?;
            store.evict(key);
            let (head, count, successor, pending) = store
                .read_head(key)
                .await?
                .ok_or_else(|| eyre!("a duplicate schedule lost the waiting row"))?;
            assert_eq!(
                (head.time, head.tag, count, pending),
                (time, self.tag, self.retry, false),
                "a duplicate schedule changed the waiting row"
            );
            assert!(
                matches!(
                    successor,
                    Successor::Waiting(saved, window)
                        if saved.tag == next.tag
                            && window == self.window
                            && saved.context.span().span_context() == next.context.span().span_context()
                ),
                "a duplicate schedule changed the waiting successor"
            );

            Successor::Cancelling(next.clone(), self.window)
        } else {
            Successor::Adding(next.clone(), self.window)
        })
    }

    async fn check_pending<S: Reload>(
        &self,
        store: &S,
        key: &Key,
        next: &Next,
        change: &Successor,
    ) -> Result<()> {
        let low = CompactDateTime::from(LOW);
        let time = CompactDateTime::from(CURRENT);
        let high = CompactDateTime::from(HIGH);
        let current = create_test_trigger(key, time, self.tag);
        store.set_successor(key, time, self.tag, change).await?;
        for cold in [false, true] {
            if cold {
                store.evict(key);
            }
            let (head, count, actual, pending) = store
                .read_head(key)
                .await?
                .ok_or_else(|| eyre!("the tentative change lost its original row"))?;
            assert_eq!((head.time, head.tag, count), (time, self.tag, self.retry));
            assert!(pending, "the head lost the tentative change");
            let (saved, window) = match actual {
                Successor::Adding(saved, window) if !matches!(self.request, Request::Cancel) => {
                    (saved, window)
                }
                Successor::Cancelling(saved, window) if matches!(self.request, Request::Cancel) => {
                    (saved, window)
                }
                other => return Err(eyre!("the row lost its tentative change: {other:?}")),
            };
            assert_eq!((saved.tag, window), (next.tag, self.window));
            assert_eq!(
                saved.context.span().span_context(),
                next.context.span().span_context()
            );
        }

        if self.earlier {
            store
                .append_deferred_timer(&create_test_trigger(key, low, EARLIER_TAG))
                .await?;
        }
        store.evict(key);
        let (head, count, successor, pending) = store
            .read_head(key)
            .await?
            .ok_or_else(|| eyre!("the queue lost its head"))?;
        let expected = if self.earlier {
            (low, EARLIER_TAG)
        } else {
            (time, self.tag)
        };
        assert_eq!((head.time, head.tag), expected);
        assert_eq!(count, self.retry);
        assert_eq!(successor.pending(), !self.earlier);
        assert!(pending, "the head lost the pending row");
        let (times, pending) = store.scan(key).await?;
        let expected: Vec<_> = self
            .earlier
            .then_some(low)
            .into_iter()
            .chain([time])
            .chain(self.later.then_some(high))
            .collect();
        assert_eq!(times, expected, "the pending write changed the queue");
        assert!(pending, "the scan lost the pending row");
        assert!(
            store.has_pending(key).await?,
            "the guard missed a pending row"
        );
        let (pending, saved) = store
            .pending(key)
            .await?
            .ok_or_else(|| eyre!("the locator lost a tentative change"))?;
        assert_eq!(
            (pending.time, pending.tag),
            (time, self.tag),
            "the locator selected the wrong delivery"
        );
        assert!(matches!(
            (self.request, saved),
            (Request::Schedule, Successor::Adding(saved, window))
                | (Request::Cancel, Successor::Cancelling(saved, window))
                if saved.tag == next.tag && window == self.window
        ));
        for result in [
            store.append_deferred_timer(&current).await,
            store.remove_deferred_timer(key, time).await,
            store.delete_key(key).await,
        ] {
            assert!(
                matches!(result, Err(error) if error.classify_error() == ErrorCategory::Terminal),
                "an external change could erase a tentative row"
            );
        }
        Ok(())
    }

    pub(super) async fn check<S: Reload>(&self, store: &S, key: &Key) -> Result<()> {
        let next = Next {
            tag: self.tag.wrapping_add(1),
            context: sampled_remote_context(),
        };
        let change = self.prepare(store, key, &next).await?;
        self.check_pending(store, key, &next, &change).await?;

        let low = CompactDateTime::from(LOW);
        let time = CompactDateTime::from(CURRENT);
        let high = CompactDateTime::from(HIGH);
        if self.abort {
            let previous = if matches!(self.request, Request::Cancel) {
                Successor::Waiting(next.clone(), self.window)
            } else {
                Successor::Empty
            };
            store.set_successor(key, time, self.tag, &previous).await?;
            store.evict(key);
            assert!(store.pending(key).await?.is_none());
            assert_eq!(
                store.has_pending(key).await?,
                matches!(self.request, Request::Cancel)
            );
        }
        let replace = matches!(self.request, Request::Cancel) == self.abort;
        let more = replace || self.earlier || self.later;
        let result = store.complete_retry_success(key, time, self.tag).await?;
        assert_eq!(
            result == TimerRetryCompletionResult::MoreTimers,
            more,
            "completion lost a delivery"
        );
        store.evict(key);
        assert!(
            !store.has_pending(key).await?,
            "the guard survived completion"
        );
        if self.earlier {
            let (head, count, _, pending) = store
                .read_head(key)
                .await?
                .ok_or_else(|| eyre!("the earlier timer disappeared"))?;
            assert_eq!(
                (head.time, head.tag, count),
                (low, EARLIER_TAG, 0_u32),
                "the replacement moved the earlier head"
            );
            assert!(!pending, "the earlier head kept a completed change");
            store.remove_deferred_timer(key, low).await?;
        }
        // Lose the completion reply. The caller must leave the next delivery
        // and its new retry count intact.
        store.set_retry_count(key, self.retry).await?;
        store.evict(key);
        assert_eq!(
            store.complete_retry_success(key, time, self.tag).await?
                == TimerRetryCompletionResult::MoreTimers,
            replace || self.later,
            "a stale completion changed the successor"
        );
        let expected = if replace {
            Some((time, next.tag, self.retry))
        } else if self.later {
            Some((high, LATER_TAG, self.retry))
        } else {
            None
        };
        let head = store.read_head(key).await?;
        assert!(head.as_ref().is_none_or(|(_, _, successor, pending)| {
            matches!(successor, Successor::Empty) && !pending
        }));
        assert_eq!(
            head.map(|(timer, count, ..)| (timer.time, timer.tag, count)),
            expected,
            "a stale completion changed the successor"
        );
        assert!(matches!(
            store.set_successor(key, time, self.tag, &change).await,
            Err(error) if error.classify_error() == ErrorCategory::Terminal
        ));
        let (times, pending) = store.scan(key).await?;
        assert!(!pending, "the scan kept a completed change");
        let expected: Vec<_> = replace
            .then_some(time)
            .into_iter()
            .chain(self.later.then_some(high))
            .collect();
        assert_eq!(times, expected, "the queue changed another row");
        store.delete_key(key).await?;
        Ok(())
    }
}
