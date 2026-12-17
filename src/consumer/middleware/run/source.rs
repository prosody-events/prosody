//! The source of the records of a run, and the source of a live run.

use std::future::{Future, ready};

use tokio::sync::watch;
use uuid::Uuid;

use super::outcome::{Cut, Outputs, Stop};
use crate::consumer::DemandType;
use crate::consumer::Keyed;
use crate::consumer::message::{ConsumerRecord, UncommittedRecord};
use crate::consumer::middleware::Many;
use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid_for_record};
use crate::consumer::partition::{Rest, Run, RunBuf, ShutdownPhase};
use crate::{EventIdentity, Key, Offset};

/// The records of one run, in offset order, all with the key of the head.
///
/// The fold takes the head first. It asks for a later record only after the
/// call before it settled its event, and asks for none after the run stops.
/// The fold returns the source in its outcome, so the dispatch that made it
/// can settle the records whose calls ran. The end of a run reads the source
/// across its awaits, so a source is `Sync`.
pub(crate) trait RunSource: Send + Sync {
    /// The payload of the records.
    type Payload: Send + Sync + 'static;

    /// The key of the run.
    fn key(&self) -> &Key;

    /// The most calls of the run, the head included. The fold sizes the
    /// list of its outputs to it.
    fn limit(&self) -> usize;

    /// The demand of call `call`, from zero. Every call of one source has
    /// the same answer to `may_join`.
    fn demand(&self, call: usize) -> DemandType;

    /// The offset of call `call`, from zero, which ran.
    fn offset(&self, call: usize) -> Offset;

    /// The dedup ids that the source knows before its first call, in offset
    /// order from the head. The filter reads them in one wave.
    fn known_ids(&self) -> impl Iterator<Item = Uuid> + Send + '_;

    /// Whether the partition drains.
    fn draining(&self) -> bool;

    /// The head and its dedup id.
    fn head(&self) -> (ConsumerRecord<Self::Payload>, Uuid);

    /// The record after the last record that the source gave, and its dedup
    /// id. `None` ends the run.
    fn next(
        &mut self,
    ) -> impl Future<Output = Option<(ConsumerRecord<Self::Payload>, Uuid)>> + Send;
}

/// The records of one [`Run`] and their dedup ids, in offset order.
///
/// Only a run makes it, so it holds the run's rules: it is never empty, and
/// every record has the head's key. The ids match the records one to one.
///
/// The source gives at most the first `calls` records, and always the head.
/// A record whose call failed in an earlier attempt of the run ends that
/// prefix, because it processes alone.
pub(crate) struct RunRecords<P> {
    run: Run<Source<P>>,
    ids: RunBuf<Uuid>,
    calls: usize,
    /// The records that the source gave, the head included.
    given: usize,
    shutdown: watch::Receiver<ShutdownPhase>,
}

/// The records after the calls of a live run that ended before its last
/// record.
pub(crate) struct Remaining<P> {
    /// Why the calls stopped: the `end` attribute of the run length metric.
    pub(crate) label: &'static str,
    /// The offset of the first record when the leaf discarded its call. That
    /// record then processes alone.
    pub(crate) failed: Option<Offset>,
    /// The records, which start a new attempt.
    pub(crate) rest: Rest<Source<P>>,
}

/// The source of a record of a run: the record and its offset guard.
pub(crate) type Source<P> = UncommittedRecord<P>;

impl<P> RunSource for RunRecords<P>
where
    P: Send + Sync + 'static,
{
    type Payload = P;

    fn key(&self) -> &Key {
        self.run.records()[0].key()
    }

    fn limit(&self) -> usize {
        self.calls
    }

    fn demand(&self, _call: usize) -> DemandType {
        DemandType::Normal
    }

    fn offset(&self, call: usize) -> Offset {
        self.run.records()[call].record().offset()
    }

    /// Every id of the run.
    fn known_ids(&self) -> impl Iterator<Item = Uuid> + Send + '_ {
        self.ids.iter().copied()
    }

    fn draining(&self) -> bool {
        *self.shutdown.borrow() >= ShutdownPhase::Draining
    }

    fn head(&self) -> (ConsumerRecord<P>, Uuid) {
        (self.run.records()[0].record().clone(), self.ids[0])
    }

    /// The next record, up to the first `calls` records.
    fn next(&mut self) -> impl Future<Output = Option<(ConsumerRecord<P>, Uuid)>> + Send {
        let index = self.given;
        let next = (index < self.calls).then(|| {
            self.given += 1;
            (self.run.records()[index].record().clone(), self.ids[index])
        });
        ready(next)
    }
}

impl<P> RunRecords<P> {
    /// The records of `run`, with the ids that `identity` derives. The source
    /// gives at most the first `calls` records, and always the head.
    pub(crate) fn new(
        run: Run<Source<P>>,
        calls: usize,
        identity: DedupIdentity<'_>,
        shutdown: watch::Receiver<ShutdownPhase>,
    ) -> Self
    where
        P: EventIdentity,
    {
        let records = run.records();
        let ids = records
            .iter()
            .map(|source| dedup_uuid_for_record(identity, source.record()))
            .collect();
        let calls = calls.clamp(1, records.len());
        Self {
            run,
            ids,
            calls,
            given: 1,
            shutdown,
        }
    }

    /// The records, in offset order.
    pub(crate) fn records(&self) -> &[Source<P>] {
        self.run.records()
    }

    /// The dedup ids, in offset order.
    pub(crate) fn ids(&self) -> &[Uuid] {
        &self.ids
    }

    /// The records, in offset order.
    pub(crate) fn into_run(self) -> Run<Source<P>> {
        self.run
    }

    /// The sources, in offset order.
    pub(crate) fn into_sources(self) -> RunBuf<Source<P>> {
        self.run.into_records()
    }

    /// The sources that settle after the run ended with `outputs` and
    /// `stop`, and the records after them. Pairs the head with the first
    /// output, and each later output with the next record. A run with fewer
    /// outputs than records and no stop reached its limit of calls, so its
    /// rest has the label of [`Cut::Failed`].
    pub(crate) fn settle<O, E>(
        self,
        outputs: Outputs<O>,
        stop: Option<Stop<E>>,
    ) -> (Many<Source<P>, O, E>, Option<Remaining<P>>) {
        let Outputs { first, rest } = outputs;
        let (mut sources, after) = self.run.cut(rest.len() + 1);
        // A run is never empty, so the cut keeps its head.
        let first = (sources.remove(0), first);
        let rest = sources.into_iter().zip(rest).collect();
        let (label, discarded) = match stop {
            None => (Cut::Failed.into(), None),
            Some(Stop::Cut(cut)) => (cut.into(), None),
            Some(Stop::Failed(error, _)) => ("discarded", Some(error)),
        };
        let remaining = after.map(|records| Remaining {
            label,
            failed: discarded.is_some().then(|| first_offset(&records)),
            rest: records,
        });
        let many = Many {
            first,
            rest,
            discarded,
        };
        (many, remaining)
    }
}

/// The offset of the first record of `rest`.
fn first_offset<P>(rest: &Rest<Source<P>>) -> Offset {
    match rest {
        Rest::One(source) => source.record().offset(),
        Rest::Run(run) => run.records()[0].record().offset(),
    }
}
