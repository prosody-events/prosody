//! A rejected handler can keep only the changes it committed.

use super::*;
use std::task::Poll;

/// The second commit repeats the schedule. The failed call cannot cancel it.
#[derive(Clone)]
pub(super) struct Reject {
    pub(super) store: MemoryTimerDeferStore,
}

impl FallibleHandler for Reject {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    fn on_message<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: ConsumerMessage<Value>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> {
        ready(Ok(()))
    }

    fn on_excise<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: ConsumerMessage<()>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> {
        ready(Ok(()))
    }

    async fn on_timer<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        trigger: Trigger,
        _: DemandType,
    ) -> Result<(), TestError> {
        let mut committed = None;
        let mut trace = None;
        for _ in 0_u8..2 {
            let first = info_span!("first_schedule");
            let first_id = first.context().span().span_context().span_id();
            assert!(first.context().span().span_context().is_valid());
            assert!(
                context
                    .schedule(trigger.time, APPLICATION)
                    .instrument(first)
                    .await
                    .is_ok()
            );
            assert!(
                context
                    .schedule(trigger.time, APPLICATION)
                    .instrument(info_span!("repeat"))
                    .await
                    .is_ok()
            );
            assert!(context.commit().await.is_ok());
            let Ok(Selected {
                trigger: original,
                next: Some(next),
                ..
            }) = row(&self.store, &trigger.key).await
            else {
                return Err(TestError(ErrorCategory::Terminal));
            };
            assert_eq!(original.tag, trigger.tag);
            assert_ne!(original.tag, next.tag);
            assert_eq!(*committed.get_or_insert(next.tag), next.tag);
            assert_eq!(
                *trace.get_or_insert(first_id),
                next.context.span().span_context().span_id(),
                "a repeat changed the first trace"
            );
            assert_eq!(
                context
                    .scheduled(APPLICATION)
                    .await
                    .map_err(|_| TestError(ErrorCategory::Terminal))?,
                [trigger.time]
            );
        }
        assert!(context.unschedule(trigger.time, APPLICATION).await.is_ok());
        context.cancel();
        let cancelled = context.unschedule(trigger.time, APPLICATION);
        let result = futures::poll!(std::pin::pin!(cancelled));
        context.uncancel();
        assert!(
            matches!(result, Poll::Ready(Err(_))),
            "the cancelled call started a write"
        );
        Err(TestError(ErrorCategory::Permanent))
    }

    async fn after_commit<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        result: Result<(), TestError>,
    ) {
        assert!(result.is_err());
        assert!(
            context
                .unschedule(CompactDateTime::from(3_u32), APPLICATION)
                .await
                .is_ok()
        );
    }

    async fn after_abort<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        _: Result<(), TestError>,
    ) {
        assert!(
            context.scheduled(APPLICATION).await.is_err(),
            "the hook read the queue before recovery"
        );
        assert!(
            context.clear_scheduled(APPLICATION).await.is_err(),
            "the hook cleared the queue before recovery"
        );
    }

    async fn shutdown(self) {}
}

#[tokio::test]
async fn a_permanent_failure_keeps_the_committed_successor() -> Result<()> {
    let _spans = GlobalSpans::install()?;
    let key = Key::from("permanent");
    let first = CompactDateTime::from(3_u32);
    let active = Trigger::new(key.clone(), first, APPLICATION, Span::none());
    let store = MemoryTimerDeferStore::default();
    store.defer_first_timer(&active).await?;
    let inner = LeafHandler::new(Reject {
        store: store.clone(),
    });
    let handler = defer_handler(inner, store.clone(), "reload".into(), 0)?;
    let (scope, retry) = dispatch(&key, Uuid::new_v4(), first);
    let context = MockEventContext::new().with_session(scope.handle());
    let result = handler
        .on_timer(context.clone(), retry, DemandType::Normal)
        .await;
    ensure!(
        matches!(&result, Err(error) if error.classify_error() == ErrorCategory::Permanent),
        "the handler did not reject the call"
    );
    ensure!(
        row(&store, &key).await?.trigger.tag == active.tag,
        "a failed call advanced the queue before settlement"
    );
    settle(&store, &context).await?;
    ensure!(
        context.durable_scheduled(TimerType::DeferredTimer).len() == 1,
        "missing covering retry"
    );
    let installed = row(&store, &key).await?;
    ensure!(
        installed.trigger.tag == active.tag.wrapping_add(1) && installed.next.is_none(),
        "the failed cancellation removed the committed timer"
    );
    handler.after_commit(context, result).await;
    ensure!(
        store.deferred_times(&key).await?.is_empty(),
        "the hook could not cancel the committed successor"
    );
    scope.end().await;
    Ok(())
}
