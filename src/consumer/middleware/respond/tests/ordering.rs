//! When an answer leaves, relative to the save of the keyed state.

use super::{Fixture, ResultProbeCodec, requesting};
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerRecord};
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::run::CallHandler;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, ScriptedHandler, TestError, buffered, is_provisional,
};
use crate::error::ErrorCategory;
use crate::peer::router::loopback::paused;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use color_eyre::Result;
use serde_json::Value;
use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// A handler that holds an application timer call, commits, and returns `Ok`
/// whatever the commit gives. It records whether the commit failed.
#[derive(Clone, Default)]
struct IgnoresItsCommit {
    failed: Arc<AtomicBool>,
}

impl FallibleHandler for IgnoresItsCommit {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    async fn on_message<C>(
        &self,
        context: C,
        _message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        let time = CompactDateTime::from(1_000_u32);
        let scheduled = context.schedule(time, TimerType::Application).await;
        scheduled.map_err(|_| TestError(ErrorCategory::Transient))?;
        let committed = context.commit().await;
        self.failed.store(committed.is_err(), Ordering::Relaxed);
        Ok(())
    }

    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>>
    where
        C: EventContext<Payload = Value>,
    {
        ready(Ok(()))
    }

    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>>
    where
        C: EventContext<Payload = Value>,
    {
        ready(Ok(()))
    }

    async fn shutdown(self) {}
}

/// The answer leaves in the flush at the end of the attempt, while the keyed
/// state is still provisional and before settle commits the source. A call
/// that fails holds no answer.
#[test]
fn the_answer_leaves_with_the_flush() -> Result<()> {
    paused()?.block_on(async {
        let mut fixture = Fixture::<ResultProbeCodec>::new()?;
        let (context, cell_store, cart_id) = buffered(|ctx| ctx).await?;
        let handler = fixture.leaf(ScriptedHandler::success())?;
        let message = requesting(1, 9, "ordering")?;
        let result = handler
            .on_message(context, message, DemandType::Normal)
            .await;
        assert!(result.is_ok(), "the attempt failed");
        assert!(
            fixture.deliveries.try_recv().is_ok(),
            "the answer did not leave with the flush"
        );
        assert!(
            is_provisional(&cell_store, &cart_id).await?,
            "the keyed state saved before the answer left"
        );

        let failing = fixture.leaf(ScriptedHandler::always_failing(ErrorCategory::Transient))?;
        let message = requesting(1, 10, "ordering")?;
        let result = failing
            .on_message(MockEventContext::new(), message, DemandType::Normal)
            .await;
        assert!(result.is_err(), "the failing call returned Ok");
        drop((handler, failing));
        assert!(
            fixture.drain().await?.is_empty(),
            "a failed call sent an answer"
        );
        Ok(())
    })
}

/// A call that returns `Ok` answers its request also when a commit of the
/// call failed. The failed commit fails the attempt, and the attempt then
/// delivers the held answer before it aborts.
#[test]
fn a_failed_commit_still_sends_the_answer() -> Result<()> {
    paused()?.block_on(async {
        for demand in [DemandType::Normal, DemandType::Failure { retry: 1 }] {
            let mut fixture = Fixture::<ResultProbeCodec>::new()?;
            let context = MockEventContext::new().with_timer_failures(1, ErrorCategory::Permanent);
            let handler = IgnoresItsCommit::default();
            let leaf = fixture.leaf(handler.clone())?;
            let message = requesting(1, 11, "ignored")?;
            let result = match demand {
                DemandType::Normal => leaf.on_message(context, message, demand).await,
                DemandType::Failure { .. } => {
                    leaf.call(context, ConsumerRecord::Message(message), demand)
                        .await
                }
            };
            assert!(result.is_err());
            assert!(handler.failed.load(Ordering::Relaxed));
            fixture.deliveries.try_recv()?;
        }
        Ok(())
    })
}
