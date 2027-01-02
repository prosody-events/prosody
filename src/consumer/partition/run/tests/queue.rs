//! The queues of the harness: the events of a script, and the runs that
//! they form.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use color_eyre::eyre::{Result, bail, eyre};
use crossbeam_utils::CachePadded;
use serde_json::{Value, json};
use tokio::sync::watch;
use uuid::Uuid;

use super::leaf::{Script, Step};
use super::{Event, IDENTITY, KEYS, Queues, reader};
use crate::consumer::message::{ConsumerMessageValue, UncommittedEvent, UncommittedRecord};
use crate::consumer::middleware::deduplication::dedup_uuid_for_message;
use crate::consumer::middleware::run::RunRecords;
use crate::consumer::middleware::tests::test_support::create_answering_message;
use crate::consumer::partition::Assignment;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::keyed::{Gather, Run, Runs, Unit};
use crate::consumer::partition::offsets::OffsetTracker;
use crate::peer::response::RequestId;
use crate::peer::response::headers::{Awaited, RequestDeadline, RequestHeaders, ResultRequest};
use crate::peer::router::loopback::peer;

/// An offset tracker for `total` messages.
pub(super) fn tracker(total: usize) -> OffsetTracker {
    assigned_tracker(total, Assignment::default())
}

/// An offset tracker for `total` messages of `assignment`.
pub(super) fn assigned_tracker(total: usize, assignment: Assignment) -> OffsetTracker {
    let version = Arc::new(CachePadded::new(AtomicUsize::new(0)));
    OffsetTracker::new(
        "test-topic".into(),
        0,
        total + 1,
        Duration::from_secs(5),
        version,
        assignment,
    )
}

/// One uncommitted event for each message of `script` in its key's queue,
/// and the dedup ids in offset order. A message's event id names its own
/// offset, and a repeat takes the event id of its key's previous message. An
/// excise step is an excise record, whose id hashes its offset.
pub(super) async fn events(
    script: &Script,
    tracker: &OffsetTracker,
) -> Result<(Queues, Vec<Uuid>)> {
    let mut queues = Queues::default();
    let mut ids = Vec::with_capacity(script.messages.len());
    let mut roots = [None; KEYS as usize];
    let responder = reader()?;
    for (offset, &(key, step)) in script.messages.iter().enumerate() {
        let queue = &mut queues[usize::from(key)];
        if step == Step::Excise {
            let offset = i64::try_from(offset)?;
            let value = ConsumerMessageValue {
                key: Arc::from(format!("k{key}")),
                offset,
                ..Default::default()
            };
            let excise = create_answering_message(value, Some(&responder))?;
            ids.push(dedup_uuid_for_message(IDENTITY, &excise));
            let excise = excise.into_uncommitted(tracker.take(offset).await?);
            queue.push_back(UncommittedEvent::Excise(excise));
            continue;
        }
        let root = &mut roots[usize::from(key)];
        let id = match (step, *root) {
            (Step::Repeat, Some(previous)) => previous,
            _ => offset,
        };
        *root = Some(id);
        let offset = i64::try_from(offset)?;
        let message = create_answering_message(
            ConsumerMessageValue {
                key: Arc::from(format!("k{key}")),
                offset,
                payload: json!({ "id": format!("e{id}") }),
                request: (step == Step::Request)
                    .then(|| {
                        let id = RequestId::from_bytes([u8::try_from(offset)?; 16]);
                        let deadline = RequestDeadline::from_unix_micros(4_102_444_800_000_000);
                        let request = ResultRequest::new(id, peer(1), deadline);
                        RequestHeaders::new(request, Awaited::from_iter([responder.clone()]))
                            .ok_or_else(|| eyre!("the request of record {offset} has no awaited"))
                    })
                    .transpose()?,
                ..Default::default()
            },
            Some(&responder),
        )?;
        ids.push(dedup_uuid_for_message(IDENTITY, &message));
        let message = message.into_uncommitted(tracker.take(offset).await?);
        queue.push_back(UncommittedEvent::Message(message));
    }
    Ok((queues, ids))
}

/// The run that a limit of `limit` gathers from the head of `queue`.
pub(super) fn one_run(
    mut queue: VecDeque<Event>,
    limit: usize,
) -> Result<Run<UncommittedRecord<Value>>> {
    let (Some(runs), Some(head)) = (Runs::new(limit), queue.pop_front()) else {
        bail!("a limit of {limit} forms no run");
    };
    let Unit::Run(run) = runs.gather(head, &mut queue) else {
        bail!("the queue formed no run");
    };
    Ok(run)
}

/// The messages of one run of `count` counting messages of one key.
///
/// # Errors
///
/// Returns an error when the messages form no run.
pub(crate) async fn run_records(count: usize) -> Result<RunRecords<Value>> {
    script_run(&Script::one_key(&vec![Step::Count; count], count)).await
}

/// The messages of the run that the messages of `script` form.
pub(super) async fn script_run(script: &Script) -> Result<RunRecords<Value>> {
    let count = script.messages.len();
    let ([queue, ..], _ids) = events(script, &tracker(count)).await?;
    let run = one_run(queue, script.limit)?;
    let (_phase, shutdown) = watch::channel(ShutdownPhase::Running);
    Ok(RunRecords::new(&run, count, IDENTITY, shutdown))
}
