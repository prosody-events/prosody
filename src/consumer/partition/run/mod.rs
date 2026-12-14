//! Dispatch of a run: one session for the run, and the replay of its
//! records.
//!
//! A run gets one keyed-state session under the head's dedup id, and one
//! context for all of its calls. A cut starts the rest of the run as a new
//! run, or as a single record. A split replays each record alone, in offset
//! order, through the single-event path. A drain drops the rest of a cut and
//! the replays of a split, as the key manager drops its queue.

use std::error::Error;
use std::sync::LazyLock;

use opentelemetry::KeyValue;
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use tracing::{Instrument, debug, debug_span};

use super::ShutdownPhase;
use super::dispatch::{Services, process_event};
use super::keyed::{Rest, Run, RunBuf};
use crate::EventIdentity;
use crate::consumer::event_context::{EventContext, TerminationSignals};
use crate::consumer::message::{ConsumerRecord, UncommittedEvent, UncommittedRecord};
use crate::consumer::middleware::deduplication::DedupIdentity;
use crate::consumer::middleware::run::{
    Cut, RunHandler, RunIds, RunOutcome, RunRecords, SplitCause, abandons,
};
use crate::consumer::middleware::{Settled, abandon, abort, settle, split};
use crate::consumer::{EventHandler, Keyed, Uncommitted};
use crate::error::{ClassifyError, RetryAlert, log_at};
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::state::EventRef;
use crate::state::manager::{Admission, PartitionStateManager};
use crate::state::session::EventSession;
use crate::timers::store::TriggerStore;

/// The length of each run, by how the run ended. The `end` attribute names
/// the cut or the split cause.
static LENGTH: LazyLock<Histogram<u64>> = LazyLock::new(|| {
    meter("prosody")
        .u64_histogram("prosody.run.length")
        .with_description("Records in each run of one key, by how the run ended")
        .build()
});

/// How the sources of one run attempt resolved.
enum Resolved<P> {
    /// The sources of the calls committed. A cut leaves the rest.
    Committed(usize, Option<(Cut, Rest<UncommittedRecord<P>>)>),
    /// Each record processes again, alone.
    Split(SplitCause, RunBuf<UncommittedRecord<P>>),
    /// The sources aborted. The rest of a cut aborts too.
    Abandoned(Option<(Cut, Rest<UncommittedRecord<P>>)>),
}

/// What the dispatch of a run does after one run attempt.
enum Next<P> {
    /// The rest of the run after a cut.
    Rest(Rest<UncommittedRecord<P>>),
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

/// Processes a run of one key, and then the records that its cuts and
/// splits leave. `alert` belongs to the partition assignment, per
/// [`log_abandoned`].
pub(crate) async fn process_run<T, S, M, P>(
    mut run: Run<UncommittedRecord<P>>,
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
    let draining = || *services.shutdown_rx.borrow() >= ShutdownPhase::Draining;
    let replays = loop {
        match process_run_attempt(run, handler, services, identity, alert).await {
            None => return,
            Some(_) if draining() => return,
            Some(Next::Rest(Rest::Run(rest))) => run = rest,
            Some(Next::Rest(Rest::One(record))) => {
                return replay(record, handler, services, identity).await;
            }
            Some(Next::Replay(records)) => break records,
        }
    };
    for record in replays {
        if draining() {
            return;
        }
        replay(record, handler, services, identity).await;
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

/// Processes one run attempt, and returns what the dispatch does next.
async fn process_run_attempt<T, S, M, P>(
    run: Run<UncommittedRecord<P>>,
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
    let calls = RunRecords::new(run, identity, services.shutdown_rx.clone());
    let key = calls.key().clone();
    if repeats(calls.ids()) {
        let end = <&str>::from(SplitCause::RepeatedId);
        LENGTH.record(calls.records().len() as u64, &[KeyValue::new("end", end)]);
        log_split(SplitCause::RepeatedId, calls.head().record());
        return Some(Next::Replay(calls.into_sources()));
    }
    let admission = services
        .state_manager
        .admit(key.clone(), services.timer_manager, services.shutdown_rx)
        .await;
    if admission == Admission::Abandoned {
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
                // Clear a stale cancel flag before the sources resolve, as
                // settle does.
                context.uncancel();
                match ran {
                    // A run that ended settles one source for each call. The
                    // records after the calls start a new attempt.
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
                    RunOutcome::Abandoned(sources, results) => {
                        abandon(handler, context, abort(sources, results)).await;
                        Resolved::Abandoned(None)
                    }
                }
            }
            .instrument(span)
        })
        .await;

    let (released, end) = match &resolved {
        Resolved::Committed(ended, None) => (*ended, "complete"),
        Resolved::Committed(ended, Some((cut, _))) => (*ended, <&str>::from(cut)),
        Resolved::Split(cause, _) => (0, <&str>::from(cause)),
        Resolved::Abandoned(_) => (length, "abandoned"),
    };
    kept.released = released;
    LENGTH.record(length as u64, &[KeyValue::new("end", end)]);
    debug!(length, released, "Prosody processed a run of records");
    let head = &kept.records[0];
    match resolved {
        Resolved::Committed(_, rest) => {
            let (cut, rest) = rest?;
            debug!(
                cut = <&str>::from(cut),
                %key,
                topic = %head.topic(),
                partition = head.partition(),
                "Prosody starts the remaining records of a run as a new attempt"
            );
            Some(Next::Rest(rest))
        }
        Resolved::Split(cause, records) => {
            log_split(cause, head);
            Some(Next::Replay(records))
        }
        Resolved::Abandoned(rest) => {
            for source in rest.into_iter().flat_map(|(_, rest)| rest.into_records()) {
                source.abort().await;
            }
            None
        }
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
/// counts them.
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
