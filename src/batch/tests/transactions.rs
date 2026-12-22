//! A handler must keep its retry source until the send decision.

use super::context;
use crate::batch::{FlushError, Record};
use crate::consumer::Uncommitted;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::partition::ShutdownPhase;
use crate::producer::transaction::Pool;
use crate::state::access::StateAccessError;
use crate::state::descriptor::Registered;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{LifecycleAccess, StageStatus};
use crate::{Key, Topic, state::EventRef};
use color_eyre::eyre::{Result, ensure};
use futures::poll;
use rdkafka::ClientConfig;
use std::pin::pin;
use tokio::sync::watch;
use uuid::Uuid;

#[tokio::test]
async fn timer_source_survives_until_the_send_decision() -> Result<()> {
    use crate::JsonCodec;
    use crate::batch::attempt;
    use crate::consumer::event_context::PartitionEventContext;
    use crate::consumer::middleware::deduplication::DeduplicationStore;
    use crate::producer::{ProducerConfiguration, ProsodyProducer, transaction::Transaction};
    use crate::state::{TimerEventRef, tests::support::UnavailableState};
    use crate::telemetry::Telemetry;
    use crate::timers::{
        TimerRequest, TimerType,
        change::tests::instants,
        store::{TriggerStore, memory::memory_store},
        test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment},
    };
    use color_eyre::eyre::{OptionExt, Report};
    use futures::{StreamExt, pin_mut};
    use serde_json::{Value, json};
    use std::{sync::Arc, time::Duration};
    use tokio::time::timeout;
    use tracing::Span;
    let telemetry = Telemetry::new();
    let store = memory_store(test_segment("tx-daily", 300_u32));
    let id = store.segment_id();
    let past = own_past_slabs(&store).await?;
    let (stream, timers, shutdown) =
        setup_timer_manager_with_store(store.clone(), ShutdownPhase::default(), &telemetry).await?;
    pin_mut!(stream);
    let key = Key::from("daily");
    let kind = TimerType::Application;
    timers
        .schedule(TimerRequest::new(key.clone(), past, kind, Span::none()))
        .await?;
    let delivery = timeout(Duration::from_secs(10), stream.next())
        .await?
        .ok_or_eyre("unavailable timer")?
        .fire()
        .await
        .ok_or_eyre("did not fire")?;
    let source = TimerEventRef::new(kind, past, delivery.trigger().tag);
    let db = MemoryDeduplicationStore::new();
    db.pending(id, Some(&[])).await?;
    let pool = Pool::new(ClientConfig::new(), 1, 1024);
    let (publisher, worker) = pool.start(db.clone(), id, shutdown.subscribe());
    let state = UnavailableState::<Value>::new();
    let gate = state.attempt_view().gate();
    gate.publisher
        .get_or_init(|| (publisher, key.clone(), EventRef::Timer(source)));
    let context = PartitionEventContext::new(
        key.clone(),
        shutdown.subscribe(),
        watch::channel(false),
        timers,
        state.clone(),
    );
    let config = ProducerConfiguration::builder()
        .bootstrap_servers(vec!["localhost:9094".to_owned()])
        .source_system("test")
        .mock(true)
        .build()?;
    let outbox = Arc::new(ProsodyProducer::<JsonCodec>::new(
        &config,
        telemetry.sender(),
    )?);
    let later = instants()?[0];
    let outcome = attempt(
        &(),
        &outbox,
        Duration::ZERO,
        false,
        context,
        |ctx| async move {
            ctx.send(Topic::from("reports"), "daily", json!({"value": 1_u8}))?;
            ctx.clear_and_schedule(later, kind).await?;
            Ok::<_, Report>(())
        },
    )
    .await;
    ensure!(outcome.is_ok());
    let old = store.current_trigger(&key, past, kind).await?.is_some();
    let new = store.current_trigger(&key, later, kind).await?.is_some();
    let decided = db.pending(id, None).await?.is_some_and(|d| !d.is_empty());
    let held = matches!(&*gate.transaction.lock(),Some(Transaction::Held(r)) if r.len()==1);
    ensure!(
        old && new && held && !decided,
        "original={old}, successor={new}, decision={decided}, held={held}"
    );
    delivery.commit().await;
    ensure!(store.current_trigger(&key, past, kind).await?.is_none());
    ensure!(store.current_trigger(&key, later, kind).await?.is_some());
    shutdown.send_replace(ShutdownPhase::Cancelling);
    worker.await?;
    Ok(())
}

#[tokio::test]
async fn collection_commit_refuses_a_send_that_races_the_ticket() -> Result<()> {
    let context = context(StageStatus::Ready);
    let session = context.state(Registered::new(LifecycleAccess))?;
    let view = session.attempt_view();
    let gate = view.gate();
    let pool = Pool::new(ClientConfig::new(), 1, 1024);
    let (stop, shutdown) = watch::channel(ShutdownPhase::default());
    let id = Uuid::new_v4();
    let (publisher, worker) = pool.start(MemoryDeduplicationStore::new(), id, shutdown);
    gate.publisher.get_or_init(|| {
        (
            publisher,
            Key::from("k"),
            EventRef::Message { dedup_id: id },
        )
    });
    let _live = gate.start_call(&(), id).await;
    view.held_work(|held| held.hold_timer(|_| {}))?;
    let access = view.lock_accesses().await;
    let permit = session.gate().lock().await;
    let mut commit = pin!(view.flush_collection(access, &permit));
    ensure!(poll!(&mut commit).is_pending());
    view.held_work(|held| held.push(Record::new(Topic::from("out"), "k", None, id.into())))??;
    let serve = gate.serve_view();
    ensure!(
        poll!(pin!(serve.asked())).is_pending(),
        "collection took the send"
    );
    ensure!(matches!(
        commit.await,
        Err(StateAccessError::Flush(FlushError::HeldSends))
    ));
    ensure!(view.held_work(|held| held.has_sends())?);
    stop.send_replace(ShutdownPhase::Cancelling);
    worker.await?;
    Ok(())
}

#[test]
fn ignored_send_limit_ends_the_run() -> Result<()> {
    use crate::batch::held::HeldWork;
    const LIMIT: usize = 1024;
    let mut work = HeldWork::default();
    work.limit = Some(LIMIT);
    let topic = Topic::from("out");
    let id = Uuid::new_v4();
    work.start_call(id);
    for _ in 0..LIMIT {
        work.push(Record::new(topic, "k", None, id.into()))?;
    }
    let refused = work.push(Record::new(topic, "k", None, id.into()));
    ensure!(refused.is_err());
    ensure!(!work.has_sends());
    ensure!(work.at_send_limit(), "a later call can erase this failure");
    Ok(())
}

#[test]
fn transaction_headers_count_across_commits() -> Result<()> {
    use crate::batch::held::HeldWork;
    use crate::producer::transaction::MAX_BYTES;
    use rdkafka::message::{Header, OwnedHeaders};
    let mut work = HeldWork::default();
    work.limit = Some(1024);
    let id = Uuid::new_v4();
    work.start_call(id);
    let record = || {
        let payload = vec![0; MAX_BYTES / 2 - 1].into_boxed_slice();
        let mut r = Record::new(Topic::from("out"), "k", Some(payload), id.into());
        r.headers = Some(OwnedHeaders::new().insert(Header {
            key: "id",
            value: Some("source"),
        }));
        r
    };
    work.push(record())?;
    drop(work.take_unflushed());
    ensure!(work.push(record()).is_err());
    Ok(())
}

/// A failed whole commit took all earlier sends. Replay that prefix.
#[tokio::test]
async fn rejected_transaction_keeps_the_prefix_for_replay() -> Result<()> {
    use crate::producer::transaction::Transaction;
    let context = context(StageStatus::Ready);
    let session = context.state(Registered::new(LifecycleAccess))?;
    let view = session.attempt_view();
    let gate = view.gate();
    let id = Uuid::new_v4();
    let first = gate.start_call(&(), id).await;
    view.held_work(|held| held.push(Record::new(Topic::from("out"), "first", None, id.into())))??;
    drop(first);
    let second = gate.start_call(&(), Uuid::new_v4()).await;
    view.held_work(|held| drop(held.take_unflushed()))?;
    drop(second);
    for pending in [Transaction::Rejected, Transaction::Held(Vec::new())] {
        *gate.transaction.lock() = Some(pending);
        ensure!(!gate.discard_call(), "lost the earlier sends");
    }
    Ok(())
}
