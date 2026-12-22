//! Only the commit hook removes a deferred message.
//!
//! Each fire of the key's retry timer runs `on_timer`, and then the hook that
//! the trace picks. The property sees the defer queue and the key's timers.

use super::*;
use crate::consumer::middleware::defer::message::handler::tests::store::StoreOp;
use crate::consumer::middleware::tests::test_support::faults::FaultKind;
use crate::consumer::middleware::tests::test_support::paused;
use color_eyre::eyre::ensure;
use quickcheck::{Arbitrary, Gen, QuickCheck};
use std::collections::VecDeque;

/// What the calls of one deferred message return.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Entry {
    /// Every call succeeds and writes keyed state.
    Succeeds,
    /// The first call fails `Transient`. Later calls succeed.
    FailsOnce,
    /// Every call fails `Permanent`.
    Rejects,
    /// The loader cannot find the message.
    Missing,
}

/// One injected failure of a fire.
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// The store call fails once with the category.
    Store(StoreOp, FaultKind),
    /// The first timer write of the fire fails with the category.
    Timer(ErrorCategory),
}

/// The hook that ends a fire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hook {
    Commit,
    Abort,
    /// The commit hook on a context in shutdown. Settle calls the hook this
    /// way for an invalidated context, which has no promote and no record.
    CommitInShutdown,
}

/// One fire of the key's retry timer: the hook that ends it, and its fault.
#[derive(Clone, Copy, Debug)]
struct Fire {
    hook: Hook,
    fault: Option<Fault>,
}

/// The deferred messages of one key in offset order, and the fires that
/// drain them. After the listed fires, each fire commits with no fault.
#[derive(Clone, Debug)]
struct HookTrace {
    entries: Vec<Entry>,
    fires: Vec<Fire>,
}

impl Arbitrary for Entry {
    fn arbitrary(g: &mut Gen) -> Self {
        *g.choose(&[
            Self::Succeeds,
            Self::FailsOnce,
            Self::Rejects,
            Self::Missing,
        ])
        .unwrap_or(&Self::Succeeds)
    }
}

impl Arbitrary for Fault {
    fn arbitrary(g: &mut Gen) -> Self {
        let ops = [
            StoreOp::GetNext,
            StoreOp::IncrementRetryCount,
            StoreOp::Complete,
        ];
        let categories = [
            ErrorCategory::Transient,
            ErrorCategory::Permanent,
            ErrorCategory::Terminal,
        ];
        if bool::arbitrary(g) {
            let op = *g.choose(&ops).unwrap_or(&StoreOp::Complete);
            Self::Store(op, FaultKind::arbitrary(g))
        } else {
            Self::Timer(*g.choose(&categories).unwrap_or(&ErrorCategory::Transient))
        }
    }
}

impl Arbitrary for Fire {
    fn arbitrary(g: &mut Gen) -> Self {
        let hook = match u8::arbitrary(g) % 8 {
            0 | 1 => Hook::Abort,
            2 => Hook::CommitInShutdown,
            _ => Hook::Commit,
        };
        Self {
            hook,
            fault: (u8::arbitrary(g) % 3 == 0).then(|| Fault::arbitrary(g)),
        }
    }
}

impl Arbitrary for HookTrace {
    fn arbitrary(g: &mut Gen) -> Self {
        let entries = (0..=usize::arbitrary(g) % 5)
            .map(|_| Entry::arbitrary(g))
            .collect();
        let fires = (0..usize::arbitrary(g) % 12)
            .map(|_| Fire::arbitrary(g))
            .collect();
        Self { entries, fires }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let (entries, fires) = (self.entries.clone(), self.fires.clone());
        let fewer_fires = self.fires.shrink().map(move |fires| Self {
            entries: entries.clone(),
            fires,
        });
        let fewer_entries = self
            .entries
            .shrink()
            .filter(|entries| !entries.is_empty())
            .map(move |entries| Self {
                entries,
                fires: fires.clone(),
            });
        Box::new(fewer_fires.chain(fewer_entries))
    }
}

/// A message leaves the queue only in the commit hook of a fire whose result
/// completes it, and a rejected removal keeps it. `on_timer`, the abort hook,
/// and a commit hook in shutdown never change the queue head. Each completing
/// result has a retry timer when `on_timer` returns. The fires drain the
/// queue, and no retry timer outlives it.
#[test]
fn prop_reload_removes_only_in_the_commit_hook() {
    QuickCheck::new().quickcheck((|trace| paused(drive(trace))) as fn(HookTrace) -> Result<()>);
}

/// Seeds the deferred messages of `trace`, then runs its fires until the
/// queue drains or a bound stops them.
async fn drive(trace: HookTrace) -> Result<()> {
    let fx = Fixture::new()?;
    let key = Key::from(KEY);
    let mut queue = seed(&fx, &trace.entries).await?;

    // The contexts of all fires share the timers of this one.
    let timers = MockEventContext::new();
    let mut failed = vec![false; trace.entries.len()];
    let bound = trace.fires.len() + 3 * trace.entries.len();
    for index in 0..bound {
        let Some(&(offset, entry)) = queue.front() else {
            break;
        };
        let fire = trace.fires.get(index).copied().unwrap_or(Fire {
            hook: Hook::Commit,
            fault: None,
        });
        let position = usize::try_from(offset)?;
        fx.leaf.outcomes.lock().clear();
        match entry {
            Entry::FailsOnce if !failed[position] => fx.leaf.fail_next(ErrorCategory::Transient),
            Entry::Rejects => fx.leaf.fail_next(ErrorCategory::Permanent),
            _ => {}
        }
        let head = fx.defer_store.get_next_deferred_message(&key).await?;

        // The timer under dispatch has fired, so only a new write covers the
        // key.
        timers.clear_scheduled(TimerType::DeferredMessage).await?;
        let (session, ..) = fx.session(timer_event())?;
        let scope = EventStateScope::new(session);
        let (failures, category) = match fire.fault {
            Some(Fault::Timer(category)) => (1, category),
            _ => (0, ErrorCategory::Transient),
        };
        let context = timers
            .clone()
            .with_timer_failures(failures, category)
            .with_session(scope.handle());
        if let Some(Fault::Store(op, kind)) = fire.fault {
            fx.defer_store.next_fault.set(Some((op, kind)));
        }
        let calls = fx.leaf.processed().len();
        let result = FallibleHandler::on_timer(
            &fx.handler,
            context.clone(),
            defer_trigger(),
            DemandType::Normal,
        )
        .await;
        failed[position] |= fx.leaf.processed().len() > calls;

        let fired = fx.defer_store.get_next_deferred_message(&key).await?;
        ensure!(
            fired.map(|(offset, _)| offset) == head.map(|(offset, _)| offset),
            "fire {index}: on_timer changed the head from {head:?} to {fired:?}"
        );
        let completes = matches!(
            result,
            Ok(MessageDeferOutput::Reloaded(..) | MessageDeferOutput::Skipped(_))
                | Err(DeferError::Rejected(..))
        );
        let covered = !context
            .durable_scheduled(TimerType::DeferredMessage)
            .is_empty();
        ensure!(
            !completes || covered,
            "fire {index} ({fire:?}) completes {entry:?} with no retry timer"
        );

        match fire.hook {
            Hook::Commit => fx.handler.after_commit(context, result).await,
            Hook::Abort => fx.handler.after_abort(context, result).await,
            Hook::CommitInShutdown => {
                let context = context.in_shutdown();
                fx.handler.after_commit(context, result).await;
            }
        }
        let rejected = matches!(
            fire.fault,
            Some(Fault::Store(StoreOp::Complete, FaultKind::Permanent))
        );
        if fire.hook == Hook::Commit && completes && !rejected {
            queue.pop_front();
        }
        fx.defer_store.next_fault.set(None);
        scope.end().await;

        let settled = fx.defer_store.get_next_deferred_message(&key).await?;
        let expected = queue.front().map(|&(offset, _)| offset);
        ensure!(
            settled.map(|(offset, _)| offset) == expected,
            "fire {index} ({fire:?}): the head is {settled:?}, expected {expected:?}"
        );
    }

    ensure!(queue.is_empty(), "the fires left {queue:?}");
    let left = timers.durable_scheduled(TimerType::DeferredMessage);
    ensure!(
        left.is_empty(),
        "the retry timers {left:?} outlived the queue"
    );
    Ok(())
}

/// Defers one message of [`KEY`] for each entry, in offset order. The loader
/// holds each message except a missing one. Returns the expected queue.
async fn seed(fx: &Fixture, entries: &[Entry]) -> Result<VecDeque<(Offset, Entry)>> {
    let key = Key::from(KEY);
    let mut queue = VecDeque::with_capacity(entries.len());
    for (index, &entry) in entries.iter().enumerate() {
        let offset = Offset::try_from(index)?;
        if entry != Entry::Missing {
            fx.seed_message(offset);
        }
        if index == 0 {
            fx.defer_store.defer_first_message(&key, offset).await?;
        } else {
            fx.defer_store
                .defer_additional_message(&key, offset)
                .await?;
        }
        queue.push_back((offset, entry));
    }
    Ok(queue)
}
