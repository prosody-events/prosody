//! A retry sees only the requests that reached an explicit commit.

use super::super::{
    FailableTimerStore, HandlerOutcome, OutcomeHandler, TimerCapture, store::StoreOp,
};
use super::failure::Reject;
use super::*;
use crate::consumer::middleware::defer::timer::handler::TimerDeferOutput;
use crate::consumer::middleware::tests::test_support::faults::FaultKind;
use crate::state::session::sealed::StateLifecycle;

const ORIGINAL_TAG: i32 = 1;
const NEXT_TAG: i32 = 2;

async fn seed_request(
    key: &Key,
    time: CompactDateTime,
    waiting: bool,
) -> Result<MemoryTimerDeferStore> {
    let store = MemoryTimerDeferStore::default();
    let active = Trigger::with_tag(key.clone(), time, APPLICATION, ORIGINAL_TAG, Span::none());
    store.defer_first_timer(&active).await?;
    if waiting {
        let next = Next {
            tag: NEXT_TAG,
            context: Context::new().with_value(NEXT_TAG),
        };
        store
            .set_successor(&row(&store, key).await?, Some(&next))
            .await?;
    }
    Ok(store)
}

/// An interrupted final schedule cannot add a timer. An interrupted final
/// cancellation cannot remove one. The next call makes no timer calls.
#[tokio::test]
async fn a_retry_without_timer_calls_uses_only_the_last_commit() -> Result<()> {
    let key = Key::from("retry");
    let time = CompactDateTime::from(4_u32);
    for waiting in [true, false] {
        let store = seed_request(&key, time, waiting).await?;
        let replacement = Arc::new(Replacement::new(row(&store, &key).await?));
        let context = TimerDeferContext::reloading(
            MockEventContext::<Value>::new(),
            store.clone(),
            key.clone(),
            replacement.clone(),
        );
        let mut change = TimerChange::default();
        change.1 = Flush::Final;
        if waiting {
            change.unschedule(time);
        } else {
            change.schedule(time, Context::new());
        }
        context.apply_timers(&change).await?;
        let selected = row(&store, &key).await?;
        ensure!(
            selected.trigger.tag == ORIGINAL_TAG,
            "the final flush replaced the original delivery"
        );
        ensure!(
            selected.next.is_some() == waiting,
            "the final flush changed the explicit request"
        );
        let rejected = replacement.finish::<TimerConflict>(time, true)?;
        ensure!(
            rejected.next.is_some() == waiting,
            "rejection kept the final request"
        );

        deliver(&store, &key, time, ORIGINAL_TAG).await?;
        let eligible = store
            .get_next_deferred_timer(&key)
            .await?
            .map(|row| row.trigger.tag);
        ensure!(
            eligible == waiting.then_some(NEXT_TAG),
            "the retry applied an aborted request"
        );
    }
    Ok(())
}

/// Lose the reply after the queue mutation. Two recovery passes must
/// leave exactly one delivery, with the successor's original send source.
#[tokio::test]
async fn a_lost_completion_reply_preserves_one_successor() -> Result<()> {
    let key = Key::from("lost-reply");
    let time = CompactDateTime::from(5_u32);
    let store = seed_request(&key, time, true).await?;
    let selected = row(&store, &key).await?;
    let faulty = FailableTimerStore::new(store.clone(), TimerCapture::default());
    let fault = faulty.next_fault.clone();
    fault.set(Some((StoreOp::CompletionReply, FaultKind::Transient)));
    let plan = faulty
        .prepare(&selected, selected.next.clone(), None)
        .await?;
    ensure!(
        faulty.finish(plan).await.is_err(),
        "the store returned a reply"
    );
    assert_eq!(fault.phase().take_consumed(), Some(FaultKind::Transient));
    for _ in 0_u8..2 {
        let replay = store
            .recover(
                &key,
                time,
                selected.trigger.tag,
                selected.next.clone(),
                None,
            )
            .await?;
        store.finish(replay).await?;
        let eligible = row(&store, &key).await?;
        ensure!(
            eligible.trigger.tag == NEXT_TAG && eligible.next.is_none(),
            "a stale completion changed the successor"
        );
    }
    deliver(&store, &key, time, NEXT_TAG).await?;
    ensure!(
        store.deferred_times(&key).await?.is_empty(),
        "the successor can fire twice"
    );
    Ok(())
}

#[tokio::test]
async fn scheduled_omits_a_committed_cancellation() -> Result<()> {
    let key = Key::from("cancelled");
    let time = CompactDateTime::from(6_u32);
    let store = seed_request(&key, time, true).await?;
    let selected = row(&store, &key).await?;
    let plan = store
        .recover(&key, time, selected.trigger.tag, None, None)
        .await?;
    store.finish(plan).await?;
    let context = TimerDeferContext::new(MockEventContext::<Value>::new(), store, key);
    ensure!(
        context.scheduled(APPLICATION).await?.is_empty(),
        "a later event saw a cancelled timer"
    );
    Ok(())
}

/// A callback from a previous assignment cannot complete an identical row.
#[tokio::test]
async fn a_stale_assignment_cannot_complete_a_reused_tag() -> Result<()> {
    let key = Key::from("owners");
    let time = CompactDateTime::from(7_u32);
    let old = seed_request(&key, time, true).await?;
    let old_row = row(&old, &key).await?;
    let plan = old.prepare(&old_row, None, None).await?;
    let current = seed_request(&key, time, true).await?;
    ensure!(
        matches!(current.finish(plan).await, Err(TimerConflict::Stale)),
        "a stale owner changed the current queue"
    );
    let current_row = row(&current, &key).await?;
    ensure!(
        current_row.trigger.tag == ORIGINAL_TAG && current_row.next.is_some(),
        "a new owner lost the delivery"
    );
    Ok(())
}

/// The monopolization filter can reject the retry before the leaf runs.
#[tokio::test]
async fn a_transient_rejection_keeps_the_waiting_delivery() -> Result<()> {
    let key = Key::from("rejected");
    let time = CompactDateTime::from(8_u32);
    let store = seed_request(&key, time, true).await?;
    let reject = OutcomeHandler::new();
    reject.set_outcome(HandlerOutcome::Transient);
    let handler = defer_handler(reject, store.clone(), "reload".into(), 0)?;
    let (scope, retry) = dispatch(&key, Uuid::new_v4(), time);
    let context = MockEventContext::new().with_session(scope.handle());
    let output = handler
        .on_timer(context.clone(), retry, DemandType::Normal)
        .await?;
    ensure!(
        matches!(output, TimerDeferOutput::Deferred(_)) && !scope.handle().recovery_owns(),
        "an early rejection stopped the owner"
    );
    ensure!(
        context.marker_identity()?.take_completion().is_none(),
        "a transient failure produced a completion"
    );
    let selected = row(&store, &key).await?;
    ensure!(
        selected.trigger.tag == ORIGINAL_TAG
            && selected.retry_count == 1
            && selected.next.is_some_and(|next| next.tag == NEXT_TAG),
        "an early rejection changed the waiting delivery"
    );
    scope.end().await;
    Ok(())
}

/// A hook cannot change the queue while recovery owns the delivery.
#[tokio::test]
async fn the_abort_hook_leaves_timer_changes_to_recovery() -> Result<()> {
    let key = Key::from("stopped");
    let time = CompactDateTime::from(9_u32);
    for waiting in [true, false] {
        let store = seed_request(&key, time, waiting).await?;
        let inner = Reject {
            store: store.clone(),
        };
        let handler = defer_handler(inner, store.clone(), "reload".into(), 0)?;
        let (scope, _) = dispatch(&key, Uuid::new_v4(), time);
        let context = MockEventContext::new().with_session(scope.handle());
        scope.handle().give_to_recovery();
        handler
            .after_abort(context, Ok(TimerDeferOutput::Inner(())))
            .await;
        let selected = row(&store, &key).await?;
        ensure!(
            selected.trigger.tag == ORIGINAL_TAG && selected.next.is_some() == waiting,
            "the hook changed the queue before recovery"
        );
        scope.end().await;
    }
    Ok(())
}

/// A lost reply can leave either explicit change in the queue. The same
/// attempt must not decide a final outcome from its old view.
#[tokio::test]
async fn an_uncertain_commit_requires_a_new_selection() -> Result<()> {
    let key = Key::from("uncertain");
    let time = CompactDateTime::from(10_u32);
    for waiting in [true, false] {
        let store = seed_request(&key, time, waiting).await?;
        let faulty = FailableTimerStore::new(store.clone(), TimerCapture::default());
        faulty
            .next_fault
            .set(Some((StoreOp::SuccessorReply, FaultKind::Transient)));
        let active = Replacement::new(row(&store, &key).await?);
        let request = (!waiting).then(Context::new);
        ensure!(
            active
                .change(&faulty, request, Flush::Commit)
                .await
                .is_err(),
            "a lost commit reply passed"
        );
        ensure!(
            active.finish::<TimerConflict>(time, false).is_err(),
            "an uncertain commit allowed settlement"
        );
        let selected = row(&store, &key).await?;
        ensure!(
            selected.next.is_some() != waiting,
            "a lost reply undid the explicit write"
        );
        deliver(&store, &key, time, ORIGINAL_TAG).await?;
        let next = store
            .get_next_deferred_timer(&key)
            .await?
            .map(|row| row.trigger.tag);
        ensure!(
            next == (!waiting).then_some(NEXT_TAG),
            "the next call lost an explicit write"
        );
    }
    Ok(())
}
