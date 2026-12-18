//! The source of a reload run gives the queue after the head, in order.

use color_eyre::eyre::{OptionExt, Result, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::{Value, json};
use tokio::sync::watch;
use tracing::Span;
use uuid::Uuid;

use super::super::reload::{Head, ReloadRun};
use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid};
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::defer::message::store::memory::MemoryMessageDeferStore;
use crate::consumer::middleware::run::{Fire, Outputs, RunSource};
use crate::consumer::middleware::tests::test_support::{TestError, paused};
use crate::consumer::partition::{Runs, ShutdownPhase};
use crate::error::ErrorCategory;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use crate::{Key, Offset, Topic};

/// The key of the queue.
const KEY: &str = "k";

/// The dedup identity of the test partition.
const IDENTITY: DedupIdentity<'static> = DedupIdentity {
    version: "1",
    group_id: "group",
    topic: "topic",
    partition: 0,
};

/// A defer queue, the run limit, the loader permits, the call whose failure
/// starts a shorter run, and the calls of the shorter run that complete.
#[derive(Clone, Debug)]
struct Queue {
    /// The gap to the offset before each entry, and whether its message is
    /// missing. The head is never missing.
    entries: Vec<(u8, bool)>,
    limit: usize,
    permits: usize,
    failed: usize,
    completed: usize,
}

impl Arbitrary for Queue {
    fn arbitrary(g: &mut Gen) -> Self {
        let entries = (0..=usize::arbitrary(g) % 8)
            .map(|index| {
                (
                    u8::arbitrary(g) % 3 + 1,
                    index > 0 && u8::arbitrary(g) % 6 == 0,
                )
            })
            .collect();
        Self {
            entries,
            limit: usize::arbitrary(g) % 5 + 2,
            permits: *g.choose(&[1, 2, 3, 1000]).unwrap_or(&1000),
            failed: usize::arbitrary(g),
            completed: usize::arbitrary(g),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let queue = self.clone();
        Box::new(
            self.entries
                .shrink()
                .filter(|entries| !entries.is_empty())
                .map(move |entries| Self {
                    entries,
                    ..queue.clone()
                }),
        )
    }
}

/// The source gives the entries after the head in queue order, at most
/// `limit` calls with the head, and stops before a missing message or a load
/// that finds no free permit. With enough permits it gives that whole prefix.
/// Each record has the dedup id of its own offset, never the head's.
///
/// After a transient failure of call k, the shorter run gives only entries
/// before call k. When it completes all of them, its end returns the failure
/// record at the offset of call k. When the fold stops it earlier, its end
/// returns none. Every loader permit is back after each run.
#[test]
fn prop_reload_run_gives_the_queue_after_the_head() {
    QuickCheck::new().quickcheck((|queue| paused(check(queue))) as fn(Queue) -> Result<()>);
}

async fn check(queue: Queue) -> Result<()> {
    let key = Key::from(KEY);
    let topic = Topic::from(IDENTITY.topic);
    let partition = IDENTITY.partition;
    let loader = MemoryLoader::<Value>::with_capacity(queue.permits);
    let store = MemoryMessageDeferStore::new();
    let mut offsets = Vec::with_capacity(queue.entries.len());
    let mut offset = 0;
    for (index, &(gap, missing)) in queue.entries.iter().enumerate() {
        offset += Offset::from(gap);
        offsets.push(offset);
        if !missing {
            loader.store_message(topic, partition, offset, key.clone(), json!({}));
        }
        if index == 0 {
            store.defer_first_message(&key, offset).await?;
        } else {
            store.defer_additional_message(&key, offset).await?;
        }
    }

    // The entries that the run can give: those after the head within the
    // limit, up to the first missing message.
    let reachable: Vec<Offset> = offsets
        .iter()
        .zip(&queue.entries)
        .take(queue.limit)
        .skip(1)
        .take_while(|(_, (_, missing))| !missing)
        .map(|(&offset, _)| offset)
        .collect();
    let trigger = Trigger::new(
        key.clone(),
        CompactDateTime::now()?,
        TimerType::DeferredMessage,
        Span::current(),
    );
    let (_running, shutdown) = watch::channel(ShutdownPhase::Running);
    let runs = Runs::new(queue.limit).ok_or_eyre("a reload run needs a limit above 1")?;
    let fire = |before| Fire {
        trigger: &trigger,
        runs,
        before,
        shutdown: shutdown.clone(),
    };
    let load = |offset| loader.try_load_message(topic, partition, offset);
    let head = || async {
        let record = loader.load_message(topic, partition, offsets[0]).await?;
        let id = id(offsets[0]);
        Ok::<_, color_eyre::Report>(Head {
            record,
            id,
            retry_count: 0,
        })
    };

    let mut run = ReloadRun::new(fire(None), head().await?, &store, IDENTITY, load);
    let given = drain(&mut run, &reachable).await?;
    ensure!(
        queue.permits <= queue.limit || given == reachable.len(),
        "with {} permits the run gave {given} of {reachable:?}",
        queue.permits
    );
    let (counted, limit) = (run.given(), run.limit());
    ensure!(
        counted == given + 1 && (counted..=queue.limit).contains(&limit),
        "the run counted {counted} records, with the limit {limit}"
    );
    for (call, offset) in offsets.iter().take(given + 1).enumerate() {
        ensure!(
            run.offset(call) == *offset,
            "call {call} has the wrong offset"
        );
    }
    if given == 0 {
        drop(run);
        return permits(&loader, queue.permits);
    }

    // Call `failed` fails with a transient error, and the run reruns
    // shorter.
    let failed = queue.failed % given + 1;
    let fails = [Err(TestError(ErrorCategory::Transient))];
    let results: Vec<_> = (0..failed).map(|_| Ok(())).chain(fails).collect();
    let before = run.rerun(&results);
    let bound = offsets[failed];
    let reachable: Vec<Offset> = reachable.into_iter().take(failed - 1).collect();
    let mut run = ReloadRun::new(fire(Some(before)), head().await?, &store, IDENTITY, load);
    let given = drain(&mut run, &reachable).await?;
    let completed = queue.completed % (given + 1);
    let outputs = Outputs {
        first: (),
        rest: vec![(); completed],
    };
    let (through, record) = run.finish(&outputs);
    ensure!(
        through == offsets[completed],
        "the shorter run completed through {through}"
    );
    let record = record.map(|record| record.offset());
    let expected = (completed == failed - 1).then_some(bound);
    ensure!(
        record == expected,
        "the shorter run kept the failure record {record:?}, expected {expected:?}"
    );
    permits(&loader, queue.permits)
}

/// Pulls every record of `run`, and checks that their offsets are a prefix of
/// `reachable`, each with the dedup id of its offset. Holds each record, and
/// so its loader permit, until the run ends. Returns the count of records.
async fn drain<R: RunSource<Payload = Value>>(run: &mut R, reachable: &[Offset]) -> Result<usize> {
    let mut given = Vec::with_capacity(reachable.len());
    let mut held = Vec::with_capacity(reachable.len());
    while let Some((record, uuid)) = run.next().await {
        let offset = record.offset();
        ensure!(
            uuid == id(offset),
            "the record at {offset} has another dedup id"
        );
        given.push(offset);
        held.push(record);
    }
    ensure!(
        reachable.starts_with(&given),
        "the run gave {given:?}, not a prefix of {reachable:?}"
    );
    Ok(held.len())
}

/// Checks that every one of `capacity` loader permits is free.
fn permits(loader: &MemoryLoader<Value>, capacity: usize) -> Result<()> {
    let free = loader.available_permits();
    ensure!(
        free == capacity,
        "{free} of {capacity} loader permits are free"
    );
    Ok(())
}

/// The dedup id of the message at `offset`, which has no event id.
fn id(offset: Offset) -> Uuid {
    let DedupIdentity {
        version,
        group_id,
        topic,
        partition,
    } = IDENTITY;
    dedup_uuid(
        version,
        group_id,
        topic,
        partition,
        KEY.as_bytes(),
        None,
        offset,
    )
}
