//! A hook can leave both a write and its next caller suspended.

use super::*;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::defer::timer::handler::TimerDeferOutput;
use crate::consumer::middleware::tests::test_support::TestError;
use crate::consumer::middleware::{FallibleHandler, next_attempt};
use crate::timers::TimerManager;
use color_eyre::eyre::ensure;
use parking_lot::Mutex;
use std::future::ready;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

type Caller = JoinHandle<Result<Option<ErrorCategory>>>;

struct Hook {
    time: CompactDateTime,
    reply: Arc<Hold>,
    caller: Arc<Hold>,
    returned: Notify,
    task: Mutex<Option<Caller>>,
}

impl Hook {
    async fn run(&self, invoke: impl Future<Output = Result<()>>) -> Result<()> {
        pin_mut!(invoke);
        tokio::select! {
            biased;
            result = &mut invoke => bail!("the callback left its writer behind: {result:?}"),
            () = self.returned.notified() => {}
        }
        self.reply.release();
        invoke.await
    }

    async fn resume(&self, lost: bool) -> Result<()> {
        self.caller.release();
        let task = self
            .task
            .lock()
            .take()
            .ok_or_eyre("the callback did not detach a task")?;
        assert_eq!(task.await??, lost.then_some(ErrorCategory::Terminal));
        Ok(())
    }

    async fn detach(&self, context: impl EventContext) {
        let time = self.time;
        let reply = self.reply.clone();
        let caller = self.caller.clone();
        caller.arm(1);
        *self.task.lock() = Some(tokio::spawn(async move {
            let first = context.schedule(time, APPLICATION);
            let second = context.clear_scheduled(APPLICATION);
            pin_mut!(first, second);
            tokio::select! {
                () = reply.entered() => {}
                result = &mut first => bail!("the writer skipped the delay: {result:?}"),
            }
            ensure!(
                futures::poll!(second.as_mut()).is_pending(),
                "the second writer ran"
            );
            caller.park().await;

            context.uncancel();
            let outcome = first.await.err().map(|error| error.classify_error());
            for result in [second.await, context.schedule(time, APPLICATION).await] {
                ensure!(
                    matches!(result, Err(error) if error.classify_error() == ErrorCategory::Permanent),
                    "a stale writer passed admission"
                );
            }
            Ok(outcome)
        }));
        self.caller.entered().await;
        self.returned.notify_one();
    }
}

impl FallibleHandler for Hook {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    fn on_message<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: ConsumerMessage<Value>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send {
        ready(Ok(()))
    }

    fn on_excise<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: ConsumerMessage<()>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send {
        ready(Ok(()))
    }

    async fn on_timer<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        _: Trigger,
        _: DemandType,
    ) -> Result<(), TestError> {
        self.detach(context).await;
        Ok(())
    }

    async fn after_commit<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        _: Result<(), TestError>,
    ) {
        self.detach(context).await;
    }

    async fn after_abort<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        _: Result<(), TestError>,
    ) {
        self.detach(context).await;
    }

    async fn shutdown(self) {}
}

#[tokio::test]
async fn a_callback_finishes_its_writer_before_the_next_clear() -> Result<()> {
    for abort in [false, true] {
        for pause in [StoreOp::IsDeferred, StoreOp::Append] {
            timeout(Duration::from_secs(10), Box::pin(suspended(abort, pause))).await??;
        }
    }
    timeout(
        Duration::from_secs(10),
        Box::pin(suspended(false, StoreOp::SuccessorReply)),
    )
    .await?
}

fn setup(
    time: CompactDateTime,
    queue: MemoryTimerDeferStore,
    pause: StoreOp,
) -> (Hook, FailableTimerStore<MemoryTimerDeferStore>) {
    let reply = Arc::new(Hold::default());
    reply.arm(1);
    let mut delayed = FailableTimerStore::new(queue, TimerCapture::default());
    delayed.pause = Some((pause, reply.clone()));
    if pause == StoreOp::SuccessorReply {
        delayed.next_fault.set(Some((pause, FaultKind::Transient)));
    }
    let inner = Hook {
        time,
        reply,
        caller: Arc::default(),
        returned: Notify::new(),
        task: Mutex::default(),
    };
    (inner, delayed)
}

async fn suspended(abort: bool, pause: StoreOp) -> Result<()> {
    let key = Key::from("retained");
    let mut segment = test_segment("retained", 300_u32);
    segment.version = SegmentVersion::V6;
    let id = segment.id;
    let queue = MemoryTimerDeferStore::default();
    let store = memory_store(segment).with_queue(queue.clone());
    let head = own_past_slabs(&store).await?;
    let lost = pause == StoreOp::SuccessorReply;
    let time = if lost {
        head
    } else {
        head.add_duration(1_u32.into())?
    };
    queue
        .defer_first_timer(&Trigger::for_testing(key.clone(), head, APPLICATION))
        .await?;
    let (_stream, manager, shutdown) =
        setup_timer_manager_with_store(store.clone(), ShutdownPhase::default(), &Telemetry::new())
            .await?;
    let retry = manager.replace_retry(&key, None, head, None).await?;
    let message = || EventRef::Message {
        dedup_id: Uuid::new_v4(),
    };
    let dispatch = |event| {
        let (session, ..) = recording_session(
            CollectionDefRegistry::default(),
            StateKey::new(id, key.clone()),
            event,
        );
        let scope = EventStateScope::new(session);
        let context = PartitionEventContext::new(
            key.clone(),
            shutdown.subscribe(),
            watch::channel(false),
            manager.clone(),
            scope.handle(),
        );
        (scope, context)
    };
    let event = if lost {
        EventRef::Timer(TimerEventRef::new(RETRY, head, retry.trigger.tag))
    } else {
        message()
    };
    let (scope, context) = dispatch(event);
    let (inner, delayed) = setup(time, queue.clone(), pause);
    let handler = defer_handler(inner, delayed, "retained".into(), 0)?;
    let hook = &handler.handler;
    let next = if abort {
        Some(next_attempt(context.clone()).await)
    } else {
        None
    };
    let invoke = async {
        let output = Ok(TimerDeferOutput::Inner(()));
        if lost {
            handler
                .on_timer(context.clone(), retry.trigger, DemandType::Normal)
                .await?;
        } else if abort {
            handler.after_abort(context.clone(), output).await;
        } else {
            drop(scope.handle().close_state().await);
            handler.after_commit(context.clone(), output).await;
        }
        Ok::<_, color_eyre::Report>(())
    };
    Box::pin(hook.run(invoke)).await?;
    assert_eq!(scope.handle().recovery_owns(), lost);
    if lost {
        verify_successor(&queue, &key).await?;
    } else {
        assert_eq!(queue.deferred_times(&key).await?, [head, time]);
        if let Some(clear) = next {
            TimerDeferContext::new(clear, queue.clone(), key.clone())
                .clear_scheduled(APPLICATION)
                .await?;
        } else {
            scope.end().await;
            let (fresh, clear) = dispatch(message());
            TimerDeferContext::new(clear, queue.clone(), key.clone())
                .clear_scheduled(APPLICATION)
                .await?;
            fresh.end().await;
        }
    }
    context.cancel();
    hook.resume(lost).await?;
    if abort || lost {
        scope.end().await;
    }
    if !lost {
        verify_clear(&key, &queue, &manager, &store, time).await?;
    }
    Ok(())
}

async fn verify_clear<T: TriggerStore>(
    key: &Key,
    queue: &MemoryTimerDeferStore,
    manager: &TimerManager<T>,
    store: &T,
    time: CompactDateTime,
) -> Result<()> {
    assert_eq!(queue.deferred_times(key).await?, []);
    assert_eq!(manager.scheduled_times(key, APPLICATION).await?, []);
    assert_eq!(manager.scheduled_times(key, RETRY).await?, []);
    ensure!(
        manager.retry_slot(key).await?.is_none(),
        "a retry survived the clear"
    );
    let slab = Slab::from_time(store.segment().slab_size, time);
    let entries = store.get_slab_triggers_all_types(slab.id());
    pin_mut!(entries);
    ensure!(
        entries.try_next().await?.is_none(),
        "a timer remained in the slab"
    );
    Ok(())
}

async fn verify_successor(queue: &MemoryTimerDeferStore, key: &Key) -> Result<()> {
    ensure!(
        queue
            .get_next_deferred_timer(key)
            .await?
            .is_some_and(|row| row.next.is_some()),
        "the write never reached the queue"
    );
    Ok(())
}
