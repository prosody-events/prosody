//! A deferred retry of an application timer derives its send source from the
//! timer that fired first.

use super::*;
use crate::consumer::middleware::defer::timer::handler::TimerDeferOutput;
use crate::consumer::middleware::defer::timer::store::cassandra::tests::build_test_store;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, ScriptedHandler, recording_session,
};
use crate::error::ErrorCategory;
use crate::record::timer_source;
use crate::state::manager::EventStateScope;
use crate::state::registry::CollectionDefRegistry;
use crate::state::{EventRef, StateKey, TimerEventRef};
use color_eyre::eyre::ensure;
use uuid::Uuid;

/// The first fire of an application timer fails and defers. Two retries
/// fire as new `DeferredTimer` timers and fail again. Each call sees the
/// source of the first fire, so a retry of an identical record sends the
/// same identity.
async fn retries_keep_the_send_source<S: TimerDeferStore>(store: S) -> color_eyre::Result<()> {
    let (topic, partition) = (Topic::from("test-topic"), Partition::from(0_i32));
    let key: Key = Arc::from(format!("source-{}", Uuid::new_v4()));
    let inner = ScriptedHandler::always_failing(ErrorCategory::Transient);
    let handler = defer_handler(inner.clone(), store, topic, partition)?;
    let state_key = StateKey::new(Uuid::from_u128(0x5e), key.clone());

    let first = TimerEventRef::new(TimerType::Application, CompactDateTime::from(1000_u32), 7);
    let retries = [(2000_u32, -3_i32), (3000_u32, 11_i32)].map(|(time, tag)| {
        TimerEventRef::new(TimerType::DeferredTimer, CompactDateTime::from(time), tag)
    });
    for event in [first].into_iter().chain(retries) {
        let (session, ..) = recording_session(
            CollectionDefRegistry::default(),
            state_key.clone(),
            EventRef::Timer(event),
        );
        let scope = EventStateScope::new(session);
        let context = MockEventContext::new().with_session(scope.handle());
        let trigger = Trigger::with_tag(
            key.clone(),
            event.time,
            event.timer_type,
            event.tag,
            tracing::Span::current(),
        );
        let result =
            FallibleHandler::on_timer(&handler, context, trigger, DemandType::Normal).await;
        ensure!(
            matches!(result, Ok(TimerDeferOutput::Deferred(_))),
            "the call did not defer: {result:?}"
        );
        scope.end().await;
    }

    let expected = timer_source(state_key.segment_id, &key, first);
    let sources = inner.send_sources();
    ensure!(
        sources == [expected; 3],
        "the calls saw {sources:?}, not {expected}"
    );
    Ok(())
}

#[tokio::test]
async fn memory_retries_keep_the_send_source() -> color_eyre::Result<()> {
    retries_keep_the_send_source(MemoryTimerDeferStore::new(SpanRelation::default())).await
}

#[tokio::test]
async fn cassandra_retries_keep_the_send_source() -> color_eyre::Result<()> {
    retries_keep_the_send_source(build_test_store().await?).await
}
