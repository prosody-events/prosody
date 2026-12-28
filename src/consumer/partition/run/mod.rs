//! Dispatch of a run: one session for each run attempt, and the replay of its
//! records.
//!
//! A run attempt gets one keyed-state session under the head's dedup id, and
//! one context for all of its calls. A cut starts the rest of the run as a
//! new run, or as a single record. A failed call k, for k of 2 or more, makes
//! its record process alone after the records before it settle. The fold
//! discards the call and settles calls 1 to k − 1, or the dispatch runs those
//! records again as a shorter run. A split replays each record alone, in
//! offset order, through the single-event path. A drain drops the rest of a
//! run and the replays of a split, as the key manager drops its queue.

use std::error::Error;
use std::sync::LazyLock;

use opentelemetry::KeyValue;
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use tracing::{Instrument, debug, debug_span};

use super::dispatch::{Services, process_event};
use super::keyed::{Rest, Run, RunBuf};
use crate::EventIdentity;
use crate::Offset;
use crate::consumer::event_context::{EventContext, TerminationSignals};
use crate::consumer::message::{ConsumerRecord, UncommittedEvent, UncommittedRecord};
use crate::consumer::middleware::deduplication::DedupIdentity;
use crate::consumer::middleware::run::{
    RunHandler, RunIds, RunOutcome, RunRecords, SplitCause, Stop, abandons,
};
use crate::consumer::middleware::{Settled, abandon, abort, settle, split};
use crate::consumer::{EventHandler, Keyed, Uncommitted};
use crate::error::{ClassifyError, RetryAlert, log_at};
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::producer::transaction::Ownership;
use crate::state::EventRef;
use crate::state::manager::{Admission, PartitionStateManager};
use crate::state::session::EventSession;
use crate::timers::store::TriggerStore;

/// The length of each run, by how the run ended. The `end` attribute names
/// the cut or the split cause, or is `complete`, `discarded`, `rerun`, or
/// `abandoned`.
static LENGTH: LazyLock<Histogram<u64>> = LazyLock::new(|| {
    meter("prosody")
        .u64_histogram("prosody.run.length")
        .with_description("Records in each run of one key, by how the run ended")
        .build()
});

/// How the sources of one run attempt resolved.
enum Resolved<P> {
    /// The sources of the calls committed. A stop leaves the rest.
    Committed(usize, Option<(Stop, Rest<UncommittedRecord<P>>)>),
    /// Each record processes again, alone.
    Split(SplitCause, RunBuf<UncommittedRecord<P>>),
    /// The records run again. The record at the offset processes alone.
    Rerun(Run<UncommittedRecord<P>>, Offset),
    /// The sources aborted. The rest of a stop aborts too.
    Abandoned(Option<(Stop, Rest<UncommittedRecord<P>>)>),
}

/// What the dispatch of a run does after one run attempt.
enum Next<P> {
    /// The records that remain. The record at the offset, if any, failed its
    /// call, so it processes alone after the records before it.
    Rest(Rest<UncommittedRecord<P>>, Option<Offset>),
    /// Each record processes again, alone.
    Replay(RunBuf<UncommittedRecord<P>>),
}

/// The records of a run attempt. When it drops, it releases the span and the
/// buffer permit of its first `released` records, as the process scope of a
/// single record does. So an unwind or a dropped future releases them too.
struct Release<P> {
    records: RunBuf<ConsumerRecord<P>>,
    released: usize,
}

impl<P> Drop for Release<P> {
    fn drop(&mut self) {
        for record in self.records.iter().take(self.released) {
            record.release();
        }
    }
}

/// Processes a run of one key, and then the records that its stops and
/// splits leave, in offset order. `alert` belongs to the partition
/// assignment, per [`log_abandoned`].
///
/// The dispatch keeps the offset of the last record whose call failed. That
/// record processes alone, and each run attempt before it ends before it. A
/// later failure replaces the offset, so the earlier record can join a run
/// again.
pub(crate) async fn process_run<T, S, M, P>(
    run: Run<UncommittedRecord<P>>,
    handler: &T,
    services: Services<'_, S, M>,
    identity: DedupIdentity<'_>,
    alert: &RetryAlert,
) where
    T: RunHandler<Payload = P> + EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventIdentity,
{
    let draining = || !services.assignment.owned();
    let (mut pending, mut failed) = (Some(Rest::Run(run)), None);
    while let Some(rest) = pending {
        let run = match rest {
            Rest::One(record) => return replay(record, handler, services, identity).await,
            Rest::Run(run) => run,
        };
        let records = run.records();
        let before = failed.map_or(records.len(), |failed| {
            let earlier = |source: &&UncommittedRecord<P>| source.record().offset() < failed;
            records.iter().take_while(earlier).count()
        });
        pending = if before < 2 {
            // The head processes alone: it failed its call, or it is the only
            // record before the record that did.
            if before == 0 {
                failed = None;
            }
            let (head, rest) = run.split_first();
            replay(head, handler, services, identity).await;
            rest
        } else {
            let next = process_run_attempt(run, before, handler, services, identity, alert);
            match next.await {
                None => return,
                Some(Next::Rest(rest, failure)) => {
                    failed = failure.or(failed);
                    Some(rest)
                }
                Some(Next::Replay(records)) => {
                    for record in records {
                        if draining() {
                            return;
                        }
                        replay(record, handler, services, identity).await;
                    }
                    return;
                }
            }
        };
        if draining() {
            return;
        }
    }
}

/// Processes `record` alone, on the single-event path.
async fn replay<T, S, M, P>(
    record: UncommittedRecord<P>,
    handler: &T,
    services: Services<'_, S, M>,
    identity: DedupIdentity<'_>,
) where
    T: EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventIdentity,
{
    process_event(
        UncommittedEvent::from(record),
        handler,
        services,
        identity,
        SpanRelation::default(),
    )
    .await;
}

/// Processes one run attempt of at most `calls` calls, and returns what the
/// dispatch does next.
async fn process_run_attempt<T, S, M, P>(
    run: Run<UncommittedRecord<P>>,
    calls: usize,
    handler: &T,
    services: Services<'_, S, M>,
    identity: DedupIdentity<'_>,
    alert: &RetryAlert,
) -> Option<Next<P>>
where
    T: RunHandler<Payload = P> + EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventIdentity,
{
    let calls = RunRecords::new(run, calls, identity, services.assignment.subscribe());
    let key = calls.key().clone();
    if repeats(calls.ids()) {
        let end = <&str>::from(SplitCause::RepeatedId);
        LENGTH.record(calls.records().len() as u64, &[KeyValue::new("end", end)]);
        log_split(SplitCause::RepeatedId, calls.head().record());
        return Some(Next::Replay(calls.into_sources()));
    }
    // An ended assignment and an abandoned admission release each record.
    let admitted = services.assignment.owned()
        && services
            .state_manager
            .admit(
                key.clone(),
                services.timer_manager,
                &services.assignment.subscribe(),
            )
            .await
            == Admission::Fresh;
    if !admitted {
        for source in calls.into_sources() {
            source.abort().await;
        }
        return None;
    }

    // The stack takes the sources, so this function keeps each record. An
    // abandoned run releases every record.
    let length = calls.records().len();
    let records = calls.records().iter().map(|source| source.record().clone());
    let mut kept = Release {
        records: records.collect(),
        released: length,
    };
    // A hand-built span links the run to each record span, which
    // `#[instrument]` cannot express.
    let span = debug_span!("message.run", run.length = length as i64);
    for record in &kept.records {
        span.follows_from(record.span().id());
    }
    let event = EventRef::Message {
        dedup_id: calls.ids().head(),
    };
    let resolved = services
        .dispatch(key.clone(), event, |context| {
            async {
                let ran = RunHandler::on_run(handler, context.clone(), calls).await;
                if !context.is_shutdown() {
                    log_abandoned(alert, handler.abort_alert(), &ran);
                }
                resolve(handler, context, ran).await
            }
            .instrument(span)
        })
        .await;

    let (released, end) = match &resolved {
        Resolved::Committed(ended, None) => (*ended, "complete"),
        Resolved::Committed(ended, Some((stop, _))) => (*ended, stop.label()),
        Resolved::Split(cause, _) => (0, <&str>::from(cause)),
        Resolved::Rerun(..) => (0, "rerun"),
        Resolved::Abandoned(_) => (length, "abandoned"),
    };
    kept.released = released;
    LENGTH.record(length as u64, &[KeyValue::new("end", end)]);
    debug!(length, released, "Prosody processed a run of records");
    let head = &kept.records[0];
    match resolved {
        Resolved::Committed(_, rest) => {
            let (stop, rest) = rest?;
            debug!(
                stop = stop.label(),
                %key,
                topic = %head.topic(),
                partition = head.partition(),
                "Prosody starts the remaining records of a run as a new attempt"
            );
            let failed = match stop {
                Stop::Failed(_) => Some(first_offset(&rest)),
                Stop::Cut(_) => None,
            };
            Some(Next::Rest(rest, failed))
        }
        Resolved::Split(cause, records) => {
            log_split(cause, head);
            Some(Next::Replay(records))
        }
        Resolved::Rerun(run, failed) => {
            debug!(
                %key,
                topic = %head.topic(),
                partition = head.partition(),
                offset = failed,
                "Prosody runs the records before a failed call of a run again, and then that \
                 record alone"
            );
            Some(Next::Rest(Rest::Run(run), Some(failed)))
        }
        Resolved::Abandoned(rest) => {
            for source in rest.into_iter().flat_map(|(_, rest)| rest.into_records()) {
                source.abort().await;
            }
            None
        }
    }
}

/// Settles, splits, or abandons the sources of the run attempt `ran`.
async fn resolve<T, C, P>(
    handler: &T,
    context: C,
    ran: RunOutcome<P, T::Output, T::Error>,
) -> Resolved<P>
where
    T: RunHandler<Payload = P>,
    C: EventContext<Payload = P>,
    P: Send + Sync + 'static,
{
    // Clear a stale cancel flag before the sources resolve, as settle does.
    context.uncancel();
    match ran {
        // A run that ended settles one source for each call. The records
        // after the calls start a new attempt.
        RunOutcome::Ended(sources, rest) => {
            let ended = sources.calls();
            match settle(handler, context, sources).await {
                Settled::Committed => Resolved::Committed(ended, rest),
                Settled::Abandoned => Resolved::Abandoned(rest),
            }
        }
        RunOutcome::Split(cause, sources, results) => {
            match split(handler, context, sources, results).await {
                Some(sources) => Resolved::Split(cause, sources),
                None => Resolved::Abandoned(None),
            }
        }
        // The last call failed. Its record processes alone after the records
        // before it run again.
        RunOutcome::Rerun(run, results) => {
            let failed = run.records()[results.len() - 1].record().offset();
            match split(handler, context, run, results).await {
                Some(run) => Resolved::Rerun(run, failed),
                None => Resolved::Abandoned(None),
            }
        }
        RunOutcome::Abandoned(sources, results) => {
            abandon(handler, context, abort(sources, results)).await;
            Resolved::Abandoned(None)
        }
    }
}

/// The offset of the first record of `rest`.
fn first_offset<P>(rest: &Rest<UncommittedRecord<P>>) -> Offset {
    match rest {
        Rest::One(source) => source.record().offset(),
        Rest::Run(run) => run.records()[0].record().offset(),
    }
}

/// Whether two ids of `ids` are equal. A run holds at most half of
/// `max_uncommitted`, which is 512 ids, so the pairwise check allocates
/// nothing and costs at most 130,816 comparisons.
fn repeats(ids: &RunIds) -> bool {
    ids.iter()
        .enumerate()
        .any(|(index, id)| ids.iter().skip(index + 1).any(|other| other == id))
}

/// Logs the terminal error that abandoned a run. The first message abort of
/// the partition assignment logs at error, and a later one at warn. A retry
/// layer's `aborts` alert, if any, counts the aborts, per
/// [`RunHandler::abort_alert`]. In a stack with no retry layer, `fallback`
/// counts them. A release of the partition logs at debug and uses no alert.
fn log_abandoned<P, O, E: ClassifyError + Error>(
    fallback: &RetryAlert,
    aborts: Option<&RetryAlert>,
    ran: &RunOutcome<P, O, E>,
) {
    let RunOutcome::Abandoned(sources, results) = ran else {
        return;
    };
    let Some((source, Err(error))) = sources
        .iter()
        .zip(results)
        .find(|(_, result)| abandons(result))
    else {
        return;
    };
    let record = source.record();
    if let Some(release) = error.released() {
        debug!(
            topic = %record.topic(),
            partition = record.partition(),
            key = %record.key(),
            offset = record.offset(),
            "Prosody dropped this run, because {release}. The next owner of the partition \
             processes its messages again. No action is needed. Error: {error:#}"
        );
        return;
    }
    log_at!(
        aborts.unwrap_or(fallback).once(),
        topic = %record.topic(),
        partition = record.partition(),
        key = %record.key(),
        offset = record.offset(),
        "Prosody cannot process this record of a run: {error:#}. A retry cannot fix this error, \
         so Prosody commits no later offsets for this partition. Fix the cause, then restart the \
         consumer."
    );
}

/// Logs why the run of `head` split, at debug.
fn log_split<P>(cause: SplitCause, head: &ConsumerRecord<P>) {
    let (key, topic, partition) = (head.key(), head.topic(), head.partition());
    debug!(
        ?cause,
        %key,
        %topic,
        partition,
        "Prosody processes each record of a run again, alone"
    );
}

#[cfg(test)]
pub(crate) mod tests;
