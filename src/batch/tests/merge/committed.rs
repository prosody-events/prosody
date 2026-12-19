//! Example tests of merger members whose group committed.

use super::examples::access;
use super::{Context, FAILED, GUARD, MAX_WAIT, in_groups};
use crate::batch::tests::probe::ProbeError;
use crate::batch::{
    Batch, BatchAccessError, CancelSignal, Factory, Merge, attempt, batch, register,
};
use crate::consumer::event_context::EventContext;
use crate::state::session::StageStatus;
use crate::state::tests::support::UnavailableState;
use crate::test_util::{GlobalMetrics, labels};
use color_eyre::eyre::{Result, bail, ensure};
use futures::future::{join, join3, ready};
use futures::poll;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::{Instant, advance, sleep, timeout};

/// A batch that counts the aborts of its member objects. A group flush waits
/// until the test opens `gate`.
struct Gated {
    group: bool,
    pre_flush: PreFlush,
    gate: Arc<Notify>,
    aborts: Arc<AtomicUsize>,
}

/// The pre-flush of a [`Gated`] object.
#[derive(Clone, Copy, Eq, PartialEq)]
enum PreFlush {
    /// The object has no pre-flush.
    Without,
    /// Each pre-flush passes.
    Passes,
    /// The pre-flush of a member object fails. A group pre-flush passes.
    Fails,
}

/// The close stops a merge task whose group flush ignores its signal after
/// the approval. At the exit of the task, the objects of the members that left
/// the group are aborted. The member that stayed gets its object back and runs
/// it alone. [`a_stopped_approval_runs_its_member_alone`] checks the approval.
#[tokio::test(start_paused = true)]
async fn a_stopped_merger_answers_each_member() -> Result<()> {
    stopped_merger(PreFlush::Passes).await
}

/// [`a_stopped_merger_answers_each_member`] for a group without a pre-flush.
/// Its flush is a phase-1 step, so the task stops before the members report
/// `ready`.
#[tokio::test(start_paused = true)]
async fn a_merger_stopped_before_its_approval_answers_each_member() -> Result<()> {
    stopped_merger(PreFlush::Without).await
}

/// Runs three members of one merger whose group flush ignores its signal. Two
/// members leave the group, and the close then stops the merge task.
async fn stopped_merger(pre_flush: PreFlush) -> Result<()> {
    let (gate, aborts) = (Arc::new(Notify::new()), Arc::new(AtomicUsize::new(0)));
    let definition = batch(gated(&gate, &aborts, pre_flush)).max_wait(MAX_WAIT);
    let (handle, tables, mergers) = register(definition, in_groups(3))?;
    let attempt = || Box::pin(access(&tables, &handle));
    let (mut first, mut second, mut stayed) = (attempt(), attempt(), attempt());
    let flying = timeout(MAX_WAIT * 2, join3(&mut first, &mut second, &mut stayed)).await;
    ensure!(flying.is_err(), "the members did not wait for the group");
    drop((first, second));
    let Ok((stayed, ())) = timeout(GUARD, join(stayed, mergers.close())).await else {
        bail!("the member that stayed did not end");
    };
    ensure!(stayed, "the member that stayed failed");
    sleep(MAX_WAIT).await;

    let aborts = aborts.load(Ordering::Relaxed);
    ensure!(
        aborts == 2,
        "{aborts} objects of the left members aborted, not 2"
    );
    Ok(())
}

/// An attempt whose own pre-flush fails waits for the group flush of its other
/// object, when a merger already approved that group. The flush then
/// succeeds, and the object gets no `abort`. The object outside the mergers
/// never reaches phase 2, so it aborts.
#[tokio::test(start_paused = true)]
async fn a_failed_attempt_waits_for_its_committed_flush() -> Result<()> {
    let (gate, aborts, own_aborts) = (Arc::new(Notify::new()), Arc::default(), Arc::default());
    let definitions = (
        batch(gated(&gate, &aborts, PreFlush::Passes)).max_wait(MAX_WAIT),
        batch(gated(&gate, &Arc::default(), PreFlush::Fails)).max_wait(MAX_WAIT),
        batch(gated(&gate, &own_aborts, PreFlush::Passes)),
    );
    let ((a, b, own), tables, mergers) = register(definitions, in_groups(3))?;
    let (a, b, own) = (&a, &b, &own);
    let attempt = |uses: [bool; 3], stage, status| {
        let session = UnavailableState::new()
            .with_stage(stage)
            .with_status(status);
        attempt(
            &tables,
            &(),
            Duration::ZERO,
            true,
            Context::new().with_session(session),
            move |holding| async move {
                if uses[0] {
                    holding.batch(a, |_| ())?;
                }
                if uses[1] {
                    holding.batch(b, |_| ())?;
                }
                if uses[2] {
                    holding.batch(own, |_| ())?;
                }
                Ok::<_, BatchAccessError>(())
            },
        )
    };
    // The first attempt joins group `a` with the second, and group `b` with
    // the third. The third leaves merger `b` after the first reported
    // `ready`, so the first runs the pre-flush of its object of `b` alone, and
    // that pre-flush fails.
    let mut failed = Box::pin(attempt([true; 3], Duration::ZERO, StageStatus::Ready));
    let mut covered = Box::pin(attempt(
        [true, false, false],
        Duration::ZERO,
        StageStatus::Ready,
    ));
    let rejected = attempt([false, true, false], MAX_WAIT * 3, StageStatus::Rejected);
    let early = timeout(MAX_WAIT * 5, &mut failed);
    let (early, ..) = join3(early, timeout(MAX_WAIT * 5, &mut covered), rejected).await;
    ensure!(
        early.is_err(),
        "the attempt returned before the group flush of its other object"
    );
    gate.notify_one();
    let ended = timeout(GUARD, join(failed, covered)).await;
    mergers.close().await;

    let Ok((failed, covered)) = ended else {
        bail!("the attempts did not end after the group flush");
    };
    ensure!(
        failed.is_err() && covered.is_ok(),
        "an attempt had a wrong outcome"
    );
    let aborts = aborts.load(Ordering::Relaxed);
    ensure!(
        aborts == 0,
        "{aborts} objects aborted after their group flush"
    );
    let own_aborts = own_aborts.load(Ordering::Relaxed);
    ensure!(
        own_aborts == 1,
        "the object outside the mergers aborted {own_aborts} times"
    );
    Ok(())
}

/// A member that reported `ready` and did not see the approval before its
/// merger task stopped runs its object alone in phase 2. The other object of
/// its attempt then flushes, and does not abort before phase 2. The duration
/// metric counts the member's own steps in the `fallback` scope.
#[tokio::test(start_paused = true)]
async fn a_stopped_approval_runs_its_member_alone() -> Result<()> {
    let metrics = GlobalMetrics::install_global();
    let (gate, kept) = (Arc::new(Notify::new()), Arc::new(AtomicUsize::new(0)));
    let definitions = (
        batch(gated(&gate, &Arc::default(), PreFlush::Fails)).max_wait(MAX_WAIT),
        batch(gated(&gate, &kept, PreFlush::Passes)),
    );
    let settings = in_groups(3);
    let ((merger, own), tables, mergers) = register(definitions, settings)?;
    let (merger, own) = (&merger, &own);
    let attempt = |owns: bool, stage| {
        let session = UnavailableState::new().with_stage(stage);
        attempt(
            &tables,
            &(),
            Duration::ZERO,
            true,
            Context::new().with_session(session),
            move |holding| async move {
                holding.batch(merger, |_| ())?;
                if owns {
                    holding.batch(own, |_| ())?;
                }
                Ok::<_, BatchAccessError>(())
            },
        )
    };
    // The group runs its pre-flush at the `max_wait`, and the other members
    // report `ready`. The stage of the member holds back its `ready` report.
    let mut first = Box::pin(attempt(false, Duration::ZERO));
    let mut second = Box::pin(attempt(false, Duration::ZERO));
    let mut member = Box::pin(attempt(true, MAX_WAIT * 2));
    let waited = timeout(
        MAX_WAIT * 3 / 2,
        join3(&mut first, &mut second, &mut member),
    )
    .await;
    ensure!(
        waited.is_err(),
        "an attempt ended before the group pre-flush"
    );
    advance(MAX_WAIT).await;
    ensure!(
        poll!(member.as_mut()).is_pending(),
        "the member did not wait for the approval"
    );

    // The member stays unpolled. Its `ready` report lets the merger approve
    // the group, and the close stops the task in the group flush.
    let begun = Instant::now();
    mergers.close().await;
    ensure!(
        begun.elapsed() >= settings.flush_budget.get(),
        "the group did not commit"
    );
    let others = timeout(GUARD, join(first, second)).await;
    ensure!(others.is_ok(), "the other members did not end");
    let Ok(ended) = timeout(GUARD, member).await else {
        bail!("the member did not end");
    };
    ensure!(
        ended.is_err(),
        "the member's refused pre-flush did not fail it"
    );
    let kept = kept.load(Ordering::Relaxed);
    ensure!(kept == 0, "{kept} objects aborted before phase 2");
    let alone = labels([
        ("category", "transient"),
        ("method", "pre_flush"),
        ("scope", "fallback"),
    ]);
    let points = metrics.points("prosody.batch.duration")?;
    ensure!(
        points.iter().any(|(labels, _)| *labels == alone),
        "no refused pre-flush counted in the fallback scope: {points:?}"
    );
    Ok(())
}

impl Batch for Gated {
    type Error = ProbeError;

    async fn flush(&mut self, _signal: CancelSignal<'_>) -> Result<(), ProbeError> {
        if self.group {
            self.gate.notified().await;
        }
        Ok(())
    }

    fn pre_flush(
        &mut self,
        _signal: CancelSignal<'_>,
    ) -> Option<impl Future<Output = Result<(), ProbeError>> + Send> {
        let refused = self.pre_flush == PreFlush::Fails && !self.group;
        (self.pre_flush != PreFlush::Without)
            .then(|| ready(if refused { Err(FAILED) } else { Ok(()) }))
    }

    fn abort(self) -> impl Future<Output = Result<(), ProbeError>> {
        if !self.group {
            self.aborts.fetch_add(1, Ordering::Relaxed);
        }
        ready(Ok(()))
    }
}

impl Merge for Gated {
    fn merge(&mut self, _other: &Self) {
        self.group = true;
    }
}

/// A factory of [`Gated`] objects with `pre_flush` that share `gate` and count
/// their aborts in `aborts`.
fn gated(
    gate: &Arc<Notify>,
    aborts: &Arc<AtomicUsize>,
    pre_flush: PreFlush,
) -> impl Factory<Batch = Gated> {
    let (gate, aborts) = (Arc::clone(gate), Arc::clone(aborts));
    move || Gated {
        group: false,
        pre_flush,
        gate: Arc::clone(&gate),
        aborts: Arc::clone(&aborts),
    }
}
