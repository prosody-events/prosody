//! Cell resolution with and without a reader loader.

use super::*;
use crate::state_reader::backend::ReaderComponents;
use crate::state_reader::cache::ReaderCache;
use crate::state_reader::deps::StateReaderDependencies;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::runtime::Builder;

/// A reader over a family without a loader reads committed plain cells and
/// starts no thread. `StateReaderDependencies::cassandra` builds this family
/// over Cassandra stores.
///
/// The runtime calls its thread name function once for each thread that it
/// starts, before `spawn_blocking` returns. A current-thread runtime starts a
/// thread only for blocking work, such as the Kafka loader poll loop.
///
/// Falsify: give the family a `KafkaLoader` in place of `()`. Its
/// construction starts the poll loop thread, and the count assertion goes red.
#[test]
fn reader_without_loader_starts_no_thread() -> Result<()> {
    let started = Arc::new(AtomicUsize::new(0));
    let counter = started.clone();
    let runtime = Builder::new_current_thread()
        .enable_all()
        .thread_name_fn(move || {
            counter.fetch_add(1, Ordering::Relaxed);
            "reader-test-blocking".to_owned()
        })
        .build()?;

    let read = runtime.block_on(read_plain_value_without_loader())?;
    assert_eq!(read, Some(Value::from(7i64)));
    assert_eq!(
        started.load(Ordering::Relaxed),
        0,
        "a reader without a loader must start no thread"
    );
    Ok(())
}

/// Commits one plain value and reads it back through a family whose loader
/// is `()`.
async fn read_plain_value_without_loader() -> Result<Option<Value>> {
    let harness = MemoryHarness::new();
    let descriptor = value_state::<JsonCodec>("plain");
    let name = state_name("plain")?;
    let sub = subsystem()?;
    let tp = topic("orders");
    let count = mock_count();
    let key = Key::from("user-42");
    let state_key = source_state_key(tp, GROUP_A, &key, count)?;
    let registry = registry_of(&descriptor, CollectionDef::new(None))?;

    owner_commit(
        &harness.cells,
        &registry,
        &state_key,
        descriptor,
        1,
        |handle| async move {
            handle
                .set(Value::from(7i64))
                .await
                .map_err(|e| eyre!("set: {e}"))
        },
    )
    .await?;
    publish_source(
        (&harness.publications, &harness.identities),
        &sub,
        &name,
        GROUP_A,
        tp,
        count,
        &descriptor,
    )
    .await;

    let deps = StateReaderDependencies::<JsonCodec, _>::from_parts(
        ReaderComponents::new(harness.cells, harness.publications, harness.identities, ()),
        ReaderCache::with_budget(u64::MAX),
    );
    Ok(StateReader::new(&deps, sub, descriptor)?.get(key).await?)
}

/// The owner writes a `MessageRef`, the Kafka coordinates of the message it
/// has in hand. The standalone reader reads the committed ref and resolves
/// it to the full message body through `MemoryLoader`. This is the same read
/// path as a plain Value; only the loader operation differs.
///
/// The owner and reader share the same loader and collection identity (codec
/// `message-ref`, value kind, unit key).
///
/// Falsify: never seed the loader body. The resolve then returns a loader
/// error instead of the message, and the assertion goes red.
#[tokio::test]
async fn kafka_ref_reader_resolves_through_loader() -> Result<()> {
    use crate::consumer::message::ConsumerMessage;
    use crate::consumer::message_state;
    use crate::loader::MemoryLoader;

    let harness = MemoryHarness::new();
    let owner_descriptor = message_state::<MemoryLoader<Value>>("mref");
    let reader_descriptor = message_state::<MemoryLoader<Value>>("mref");
    let name = state_name("mref")?;
    let sub = subsystem()?;
    let tp = topic("orders");
    let count = mock_count();
    let key = Key::from("user-42");
    let state_key = source_state_key(tp, GROUP_A, &key, count)?;
    let registry = registry_of(&owner_descriptor, CollectionDef::new(None))?;

    // The Kafka coordinates the ref points at, independent of the state segment.
    let msg_topic = topic("orders.v1");
    let msg_partition = 3_i32;
    let msg_offset = 42_i64;
    let payload = Value::from(7i64);
    let message = ConsumerMessage::for_testing(
        msg_topic,
        msg_partition,
        msg_offset,
        Arc::from("user-42"),
        payload.clone(),
    )?;

    let to_write = message.clone();
    owner_commit(
        &harness.cells,
        &registry,
        &state_key,
        owner_descriptor,
        1,
        |handle| async move { handle.set(&to_write).await.map_err(|e| eyre!("set: {e}")) },
    )
    .await?;
    publish_source(
        (&harness.publications, &harness.identities),
        &sub,
        &name,
        GROUP_A,
        tp,
        count,
        &reader_descriptor,
    )
    .await;

    // Seed the reader's loader with the body at those coordinates.
    let loader = MemoryLoader::<Value>::new();
    loader.store_message(
        msg_topic,
        msg_partition,
        msg_offset,
        Arc::from("user-42"),
        payload.clone(),
    );
    let deps = StateReaderDependencies::<JsonCodec>::memory(
        "reader-test".to_owned(),
        Duration::from_secs(30),
        harness.cells.clone(),
        harness.publications.clone(),
        harness.identities.clone(),
        loader,
        NonZeroU64::MAX,
    );
    let reader = StateReader::new(&deps, sub, reader_descriptor)?;

    let resolved = reader
        .get(key)
        .await?
        .ok_or_else(|| eyre!("expected a resolved message"))?;
    assert_eq!(resolved.topic(), msg_topic);
    assert_eq!(resolved.partition(), msg_partition);
    assert_eq!(resolved.offset(), msg_offset);
    assert_eq!(resolved.payload(), &payload);
    Ok(())
}
