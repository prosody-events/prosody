//! A new owner resolves the previous delivery before it changes the row.

use super::super::{
    FailableTimerStore, HandlerOutcome, OutcomeHandler, TimerCapture, store::StoreOp,
};
use super::*;
use crate::consumer::middleware::deduplication::{
    DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
};
use crate::consumer::middleware::defer::timer::handler::TimerDeferOutput;
use crate::consumer::middleware::defer::timer::replacement::ReplacementError;
use crate::consumer::middleware::defer::timer::store::{Next, Window};
use crate::consumer::middleware::tests::test_support::faults::FaultKind;
use crate::state::session::sealed::StateLifecycle;
use color_eyre::eyre::bail;
use std::mem::discriminant;

const NEXT_TAG: i32 = 2;

/// The owner stopped after the timer write. The next call makes no timer calls.
/// A miss can undo the tentative change only within both retention windows.
#[tokio::test]
async fn a_retry_resolves_only_a_confirmed_miss() -> Result<()> {
    let key = Key::from("retry");
    let first = CompactDateTime::from(4_u32);
    let now = CompactDateTime::now()?;
    for (make, expected) in [
        (Successor::Adding as fn(Next, Window) -> Successor, None),
        (Successor::Waiting, Some(NEXT_TAG)),
        (Successor::Cancelling, Some(NEXT_TAG)),
    ] {
        for (written, ttl, valid) in [
            (now, 60, true),
            (now, 20, true),
            (CompactDateTime::MIN, u32::MAX, false),
            (now, 0, false),
            (CompactDateTime::MAX, 60, false),
        ] {
            let store = MemoryTimerDeferStore::default();
            let active = Trigger::with_tag(key.clone(), first, APPLICATION, 1, Span::none());
            store.defer_first_timer(&active).await?;
            let next = Next {
                tag: NEXT_TAG,
                context: Context::new(),
            };
            let window = Window {
                assignment: Uuid::new_v4(),
                written,
                ttl: CompactDuration::new(ttl),
            };
            let request = make(next, window);
            store
                .set_successor(&key, first, active.tag, &request)
                .await?;
            let probe = ScriptedHandler::success();
            let inner = DeduplicationHandler {
                inner: probe.clone(),
                store: MemoryDeduplicationStore::new(),
            };
            let handler = defer_handler(inner, store.clone(), "reload".into(), 0)?;
            let (scope, retry) = dispatch(&key, Uuid::new_v4(), first);
            let context = MockEventContext::new().with_session(scope.handle());
            let result = handler
                .on_timer(context.clone(), retry, DemandType::Normal)
                .await;
            let (tag, successor) = row(&store, &key).await?;
            ensure!(tag == active.tag, "the retry lost the original delivery");
            if valid {
                let output = result?;
                ensure!(probe.call_count() == 1, "the retry did not run once");
                ensure!(
                    match successor {
                        Successor::Empty => expected.is_none(),
                        Successor::Waiting(next, kept) =>
                            expected == Some(next.tag)
                                && kept.written == written
                                && kept.ttl == CompactDuration::new(ttl.min(30)),
                        _ => false,
                    },
                    "the retry did not restore the last commit"
                );
                handler.after_commit(context, Ok(output)).await;
                let eligible = store
                    .get_next_deferred_timer(&key)
                    .await?
                    .map(|(timer, ..)| timer.tag);
                ensure!(
                    eligible == expected,
                    "the retry applied a failed final change"
                );
            } else {
                ensure!(
                    matches!(result, Err(error) if error.classify_error() == ErrorCategory::Terminal),
                    "expired evidence did not stop the owner"
                );
                ensure!(
                    scope.handle().recovery_owns() && probe.call_count() == 0,
                    "the retry ran with uncertain evidence"
                );
                ensure!(
                    match (&request, successor) {
                        (Successor::Adding(..), Successor::Adding(next, kept))
                        | (Successor::Cancelling(..), Successor::Cancelling(next, kept))
                        | (Successor::Waiting(..), Successor::Waiting(next, kept)) => {
                            next.tag == NEXT_TAG && kept == window
                        }
                        _ => false,
                    },
                    "the retry changed a timer with uncertain evidence"
                );
            }
            scope.end().await;
        }
    }
    Ok(())
}

/// Completion replaces the tag before the write reply disappears. The next
/// retry must run only the successor, even after a late completion.
#[tokio::test]
async fn a_lost_completion_reply_preserves_one_successor() -> Result<()> {
    let key = Key::from("lost-reply");
    let first = CompactDateTime::from(5_u32);
    let store = MemoryTimerDeferStore::default();
    let active = Trigger::with_tag(key.clone(), first, APPLICATION, 1, Span::none());
    store.defer_first_timer(&active).await?;
    let window = Window {
        assignment: Uuid::new_v4(),
        written: CompactDateTime::now()?,
        ttl: CompactDuration::new(60),
    };
    let next = Next {
        tag: NEXT_TAG,
        context: Context::new(),
    };
    store
        .set_successor(&key, first, active.tag, &Successor::Adding(next, window))
        .await?;

    let id = Uuid::new_v4();
    let source = |tag| timer_source(id, &key, TimerEventRef::new(APPLICATION, first, tag));
    let dedup = MemoryDeduplicationStore::new();
    dedup.insert(source(active.tag)).await?;
    let probe = ScriptedHandler::success();
    let inner = DeduplicationHandler {
        inner: probe.clone(),
        store: dedup,
    };
    let faulty = FailableTimerStore::new(store.clone(), TimerCapture::default());
    let fault = faulty.next_fault.clone();
    fault.set(Some((StoreOp::CompletionReply, FaultKind::Transient)));
    let handler = defer_handler(inner, faulty, "reload".into(), 0)?;

    let (scope, retry) = dispatch(&key, id, first);
    let context = MockEventContext::new().with_session(scope.handle());
    let output = handler
        .on_timer(context.clone(), retry, DemandType::Normal)
        .await?;
    handler.after_commit(context.clone(), Ok(output)).await;
    scope.end().await;
    assert_eq!(fault.phase().take_consumed(), Some(FaultKind::Transient));
    ensure!(probe.call_count() == 0, "the committed handler ran again");
    let retries = context.durable_scheduled(TimerType::DeferredTimer);
    let [time] = retries.as_slice() else {
        bail!("the replacement needs one retry, got {retries:?}");
    };
    store
        .complete_retry_success(&key, first, active.tag)
        .await?;
    ensure!(
        matches!(row(&store, &key).await?, (NEXT_TAG, Successor::Empty)),
        "a stale completion changed the replacement"
    );

    let (scope, retry) = dispatch(&key, id, *time);
    let context = context.with_session(scope.handle());
    let output = handler
        .on_timer(context.clone(), retry, DemandType::Normal)
        .await?;
    handler.after_commit(context.clone(), Ok(output)).await;
    scope.end().await;
    ensure!(
        probe.send_sources() == [source(NEXT_TAG)],
        "wrong delivery after a lost reply"
    );
    ensure!(
        store.deferred_times(&key).await?.is_empty()
            && context
                .durable_scheduled(TimerType::DeferredTimer)
                .is_empty(),
        "the replacement can fire twice"
    );
    Ok(())
}

/// The next event reads the queue before a retry can retire a cancelled row.
#[tokio::test]
async fn scheduled_omits_a_committed_cancellation() -> Result<()> {
    let id = Uuid::new_v4();
    let key = Key::from("cancelled");
    let time = CompactDateTime::from(6_u32);
    let active = Trigger::with_tag(key.clone(), time, APPLICATION, 1, Span::none());
    let store = MemoryTimerDeferStore::default();
    store.defer_first_timer(&active).await?;
    let next = Next {
        tag: NEXT_TAG,
        context: Context::new(),
    };
    let window = Window {
        assignment: Uuid::new_v4(),
        written: CompactDateTime::now()?,
        ttl: CompactDuration::new(60),
    };
    store
        .set_successor(&key, time, active.tag, &Successor::Cancelling(next, window))
        .await?;

    let (session, _, _, records) = recording_session(
        CollectionDefRegistry::default(),
        StateKey::new(id, key.clone()),
        EventRef::Message {
            dedup_id: Uuid::new_v4(),
        },
    );
    records.lock().push(timer_source(
        id,
        &key,
        TimerEventRef::new(APPLICATION, time, active.tag),
    ));
    let scope = EventStateScope::new(session);
    let inner = MockEventContext::<Value>::new().with_session(scope.handle());
    let context = TimerDeferContext::new(inner, store, key);
    ensure!(
        context.scheduled(APPLICATION).await?.is_empty(),
        "a later event saw a cancelled timer"
    );
    scope.end().await;
    Ok(())
}

/// Another owner can recover a decision with a one-hour TTL and stop
/// before it reads the queue. After two hours its record can be absent.
/// The original owner can still retry after a long transient failure.
#[tokio::test]
async fn a_late_miss_needs_the_original_assignment() -> Result<()> {
    let key = Key::from("owners");
    let time = CompactDateTime::from(7_u32);
    let written = CompactDateTime::from(CompactDateTime::now()?.epoch_seconds() - 7_200_u32);
    let ttl = CompactDuration::new(604_800);
    for make in [
        Successor::Adding as fn(Next, Window) -> Successor,
        Successor::Waiting,
        Successor::Cancelling,
    ] {
        for same in [true, false] {
            let store = MemoryTimerDeferStore::default();
            let active = Trigger::with_tag(key.clone(), time, APPLICATION, 1, Span::none());
            store.defer_first_timer(&active).await?;
            let next = Next {
                tag: NEXT_TAG,
                context: Context::new(),
            };
            let assignment = if same {
                store.assignment()
            } else {
                Uuid::new_v4()
            };
            let request = make(
                next,
                Window {
                    assignment,
                    written,
                    ttl,
                },
            );
            store
                .set_successor(&key, time, active.tag, &request)
                .await?;
            let delivery = Replacement::new(time, active.tag, ttl, request);
            let result = delivery.retry(&store, &key).await;
            if same {
                result?;
            } else {
                ensure!(
                    matches!(result, Err(ReplacementError::Uncertain)),
                    "a late miss undid a possible commit"
                );
            }
        }
    }
    Ok(())
}

/// The monopolization filter can reject the retry before the dedup lookup.
#[tokio::test]
async fn a_rejection_before_the_lookup_keeps_the_waiting_delivery() -> Result<()> {
    let key = Key::from("rejected");
    let time = CompactDateTime::from(8_u32);
    let active = Trigger::with_tag(key.clone(), time, APPLICATION, 1, Span::none());
    let store = MemoryTimerDeferStore::default();
    store.defer_first_timer(&active).await?;
    let next = Next {
        tag: NEXT_TAG,
        context: Context::new(),
    };
    let window = Window {
        assignment: store.assignment(),
        written: CompactDateTime::now()?,
        ttl: CompactDuration::new(60),
    };
    store
        .set_successor(&key, time, active.tag, &Successor::Waiting(next, window))
        .await?;
    let reject = OutcomeHandler::new();
    reject.set_outcome(HandlerOutcome::Transient);
    let handler = defer_handler(reject, store.clone(), "reload".into(), 0)?;
    let (scope, retry) = dispatch(&key, Uuid::new_v4(), time);
    let context = MockEventContext::new().with_session(scope.handle());
    let output = handler.on_timer(context, retry, DemandType::Normal).await?;
    ensure!(
        matches!(output, TimerDeferOutput::Deferred(_)) && !scope.handle().recovery_owns(),
        "an early rejection stopped the owner"
    );
    ensure!(
        matches!(store.read_head(&key).await?,
        Some((timer, 1, Successor::Waiting(next, kept), _))
            if timer.tag == active.tag && next.tag == NEXT_TAG && kept == window),
        "an early rejection changed the waiting delivery"
    );
    scope.end().await;
    Ok(())
}

/// The publish stopped before it recorded the original ID. An abort hook
/// cannot interpret that missing record as evidence of a failed delivery.
#[tokio::test]
async fn the_abort_hook_leaves_timer_changes_to_recovery() -> Result<()> {
    let key = Key::from("stopped");
    let time = CompactDateTime::from(9_u32);
    let active = Trigger::with_tag(key.clone(), time, APPLICATION, 1, Span::none());
    for make in [
        Successor::Adding as fn(Next, Window) -> Successor,
        Successor::Waiting,
        Successor::Cancelling,
    ] {
        let store = MemoryTimerDeferStore::default();
        store.defer_first_timer(&active).await?;
        let next = Next {
            tag: NEXT_TAG,
            context: Context::new(),
        };
        let window = Window {
            assignment: store.assignment(),
            written: CompactDateTime::now()?,
            ttl: CompactDuration::new(60),
        };
        let request = make(next, window);
        store
            .set_successor(&key, time, active.tag, &request)
            .await?;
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
        let (tag, successor) = row(&store, &key).await?;
        ensure!(
            tag == active.tag && discriminant(&request) == discriminant(&successor),
            "the hook changed the queue before recovery"
        );
        scope.end().await;
    }
    Ok(())
}
