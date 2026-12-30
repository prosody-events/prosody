//! Timer calls and deliveries over a store that fails and stalls.

use super::{SLAB_SECONDS, past, slab_id, timer_request};
use crate::Key;
use crate::consumer::Uncommitted;
use crate::consumer::partition::ShutdownPhase;
use crate::telemetry::Telemetry;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::slab::Slab;
use crate::timers::store::TriggerStore;
use crate::timers::store::adapter::TableAdapter;
use crate::timers::store::memory::InMemoryTriggerStore;
use crate::timers::store::tests::faulty::{Fault, FaultyStore, STALL};
use crate::timers::test_support::{setup_timer_manager_with_store, test_segment};
use crate::timers::{PendingTimer, TimerManager, TimerType, Trigger};
use color_eyre::eyre::{Result, bail, ensure};
use futures::{FutureExt, Stream, StreamExt, TryStreamExt, pin_mut};
use quickcheck::{Arbitrary, Gen, QuickCheck};
use std::array::from_fn;
use tokio::runtime::Builder;
use tokio::time::timeout;

type Store = TableAdapter<FaultyStore>;

/// Slabs from now. The first load reads the next slab, and no load reads the
/// other two.
const LATER: [u32; 3] = [1, 60, 120];

/// The overdue time and the start of each [`LATER`] slab.
const TIMES: usize = LATER.len() + 1;

/// Whether each time has a timer, or `None` when a failed call leaves it open.
type Known = [Option<bool>; TIMES];

/// An operation on the timers of one key, by the index of a time.
#[derive(Clone, Copy, Debug)]
enum Op {
    Schedule(usize),
    Unschedule(usize),
    ClearAndSchedule(usize),
    UnscheduleAll,
    /// Runs the next due timer. The handler can clear and schedule. The
    /// delivery then commits, even after a failed call, or aborts when the flag
    /// is false.
    Deliver(Option<usize>, bool),
}

struct Trace {
    manager: TimerManager<Store>,
    times: [CompactDateTime; TIMES],
    known: Known,
}

/// Each write or point read of the store can fail before or after it runs, or
/// stall until the caller drops the operation. After each operation:
///
/// - A timer that a successful call scheduled keeps its slab row until a call
///   or a commit removes it.
/// - A successful clear leaves no other slab row of the key, whatever the
///   earlier calls left, except the row of a running delivery.
/// - No removed timer runs.
#[test]
fn prop_failed_store_calls_neither_lose_nor_leave_timers() {
    fn property(ops: Vec<(Op, Vec<Fault>)>) -> Result<()> {
        Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(run(ops))
    }
    QuickCheck::new().quickcheck(property as fn(Vec<(Op, Vec<Fault>)>) -> Result<()>);
}

async fn run(ops: Vec<(Op, Vec<Fault>)>) -> Result<()> {
    let rows = InMemoryTriggerStore::new(test_segment("faults", SLAB_SECONDS));
    let store = FaultyStore {
        inner: rows.clone(),
        faults: <_>::default(),
    };
    let faults = store.faults.clone();
    let (store, rows) = (TableAdapter::new(store), TableAdapter::new(rows));
    let now = CompactDateTime::now()?;
    rows.insert_segment().await?;
    // The actor owns the slab of the overdue time from the start.
    rows.set_slab_watermark(slab_id(now).checked_sub(1)).await?;
    let (stream, manager, _shutdown) =
        setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new()).await?;
    pin_mut!(stream);
    let mut times = [past(now); TIMES];
    for (time, later) in times[1..].iter_mut().zip(LATER) {
        let slab = slab_id(now).saturating_add(later);
        *time = Slab::new(slab, CompactDuration::new(SLAB_SECONDS))
            .range()
            .start;
    }

    let mut trace = Trace {
        manager,
        times,
        known: [Some(false); TIMES],
    };
    for (step, (op, planned)) in ops.into_iter().enumerate() {
        *faults.lock() = planned;
        trace.apply(op, &mut stream).await?;
        faults.lock().clear();
        for (time, known) in times.into_iter().zip(trace.known) {
            let slab = rows.get_slab_triggers_all_types(slab_id(time));
            let stored = slab.try_any(|row| async move { row.time == time }).await?;
            ensure!(
                known.is_none_or(|known| known == stored),
                "step {step}, {op:?}: the row at {time} is stored: {stored}"
            );
        }
    }
    Ok(())
}

impl Trace {
    async fn apply<S>(&mut self, op: Op, stream: &mut S) -> Result<()>
    where
        S: Stream<Item = PendingTimer<Store>> + Unpin,
    {
        let key = Key::from("faults");
        let ty = TimerType::Application;
        match op {
            Op::Schedule(at) => {
                let request = timer_request(&self.trigger(at));
                let done = succeeds(self.manager.schedule(request)).await;
                self.set(at, true, done);
            }
            Op::Unschedule(at) => {
                let done = succeeds(self.manager.unschedule(&key, self.times[at], ty)).await;
                self.set(at, false, done);
            }
            Op::ClearAndSchedule(at) => {
                self.clear_and_schedule(at, None).await;
            }
            Op::UnscheduleAll => {
                let done = succeeds(self.manager.unschedule_all(&key, ty)).await;
                (0..TIMES).for_each(|at| self.set(at, false, done));
            }
            Op::Deliver(replacement, commits) => {
                let Some(pending) = stream.next().now_or_never().flatten() else {
                    return Ok(());
                };
                let Ok(Some(firing)) = timeout(STALL / 2, pending.fire()).await else {
                    return Ok(());
                };
                let time = firing.trigger().time;
                let fired = self.times.iter().position(|&at| at == time);
                let fired = fired.filter(|&at| self.known[at] != Some(false));
                let Some(fired) = fired else {
                    bail!("the removed timer at {time} runs");
                };
                let handled = match replacement {
                    Some(at) => self.clear_and_schedule(at, Some(fired)).await,
                    None => true,
                };
                if !commits {
                    firing.abort().await;
                    return Ok(());
                }
                let done = timeout(STALL / 2, firing.commit()).await.is_ok();
                // A timer that replaced itself waits again. After a failed
                // replace, it can wait or not.
                let again = replacement == Some(fired);
                if again && !handled {
                    self.known[fired] = None;
                } else {
                    self.set(fired, again, done);
                }
            }
        }
        Ok(())
    }

    /// Clears the timers and schedules the one at `at`. The delivery of the
    /// timer at `fired` runs, so its row stays.
    async fn clear_and_schedule(&mut self, at: usize, fired: Option<usize>) -> bool {
        let request = timer_request(&self.trigger(at));
        let done = succeeds(self.manager.clear_and_schedule(request)).await;
        for other in (0..TIMES).filter(|&other| other != at && Some(other) != fired) {
            self.set(other, false, done);
        }
        self.set(at, true, done);
        done
    }

    /// Records a call that sets whether the time has a timer. A failed call
    /// leaves that open, unless it would change nothing.
    fn set(&mut self, at: usize, timer: bool, done: bool) {
        let known = &mut self.known[at];
        *known = known
            .filter(|&known| known == timer)
            .or(done.then_some(timer));
    }

    fn trigger(&self, at: usize) -> Trigger {
        Trigger::for_testing(Key::from("faults"), self.times[at], TimerType::Application)
    }
}

/// Whether `call` succeeds before its caller gives up.
async fn succeeds<E>(call: impl Future<Output = Result<(), E>>) -> bool {
    matches!(timeout(STALL / 2, call).await, Ok(Ok(())))
}

impl Arbitrary for Op {
    fn arbitrary(g: &mut Gen) -> Self {
        let [at, op]: [usize; 2] = from_fn(|_| usize::from(u8::arbitrary(g)));
        let at = at % TIMES;
        match op % 6 {
            0 => Self::Schedule(at),
            1 => Self::Unschedule(at),
            2 | 3 => Self::ClearAndSchedule(at),
            4 => Self::UnscheduleAll,
            _ => Self::Deliver(bool::arbitrary(g).then_some(at), bool::arbitrary(g)),
        }
    }
}
