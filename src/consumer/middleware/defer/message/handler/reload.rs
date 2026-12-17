//! The source of a reload run: the head of a key's defer queue, and the
//! queued messages after it.
//!
//! The head loads before the source exists, and it is the only load that
//! waits for a loader permit. After the head's call, the first pull reads one
//! slice of the queue and starts the load of each entry, as one ordered
//! stream. Each later load takes a permit only when one is free. A failed or
//! refused load ends the run before its entry, which is then the head of the
//! next fire. The end of the run consumes the source, so every pending load
//! and every record that no call took drops with it.

use std::future::Future;

use futures::StreamExt;
use futures::stream::FuturesOrdered;
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::task::coop::{Coop, cooperative};
use tracing::debug;
use uuid::Uuid;

use crate::batch::CallDiscarded;
use crate::consumer::message::ConsumerRecord;
use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid_for_record};
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::run::{Fire, Outputs, RunSource};
use crate::consumer::partition::{RunBuf, ShutdownPhase};
use crate::consumer::{DemandType, Keyed};
use crate::error::{ClassifyError, ErrorCategory};
use crate::{EventIdentity, Key, Offset};

/// The message whose call failed in a fire with a transient error. It is not
/// `Clone`. Only [`ReloadRun`] makes it, from an outcome whose last call
/// failed, at the offset that it gave to that call. Only `back_off` spends it.
#[derive(Debug)]
pub(crate) struct FailedCall {
    offset: Offset,
}

/// The end of a shorter run: the offset of the message whose call failed in
/// the run attempt before it, and its [`FailedCall`] when the error was
/// transient. It is not `Clone`. Only [`ReloadRun::rerun`] makes it.
pub(crate) struct Before {
    offset: Offset,
    failed: Option<FailedCall>,
}

impl FailedCall {
    /// The offset of the message whose call failed.
    pub(super) fn offset(&self) -> Offset {
        self.offset
    }
}

/// The head of a key's defer queue, loaded, with its dedup id and the key's
/// retry count.
pub(super) struct Head<P> {
    pub(super) record: ConsumerRecord<P>,
    pub(super) id: Uuid,
    pub(super) retry_count: u32,
}

/// The records of a reload run, in queue order from the head.
///
/// It gives the head first. Its first pull reads at most `limit - 1` offsets
/// after the head, and it gives only the entries before the end of a shorter
/// run. It gives each record with the dedup id that a single reload of the
/// record derives. Each later load runs through `load`, which must take a
/// loader permit only when one is free.
pub(super) struct ReloadRun<'a, M, P, F, Fut>
where
    Fut: Future,
{
    key: &'a Key,
    store: &'a M,
    load: F,
    identity: DedupIdentity<'a>,
    head: Head<P>,
    limit: usize,
    before: Option<Before>,
    shutdown: watch::Receiver<ShutdownPhase>,
    /// The offsets after the head that the first pull read. `None` before
    /// it.
    slice: Option<RunBuf<Offset>>,
    /// The records that the source gave, the head included.
    given: usize,
    /// The pending loads. Only `&mut self` reaches them, so the lock is never
    /// taken. It makes the source `Sync`, because a load future is only
    /// `Send`.
    loads: Mutex<FuturesOrdered<Coop<Fut>>>,
}

impl<'a, M, P, F, Fut> ReloadRun<'a, M, P, F, Fut>
where
    Fut: Future,
{
    /// The source of one run attempt of `fire`, from its loaded `head`.
    pub(super) fn new(
        fire: Fire<'a>,
        head: Head<P>,
        store: &'a M,
        identity: DedupIdentity<'a>,
        load: F,
    ) -> Self {
        let Fire {
            trigger,
            limit,
            before,
            shutdown,
        } = fire;
        Self {
            key: &trigger.key,
            store,
            load,
            identity,
            head,
            limit,
            before,
            shutdown,
            slice: None,
            given: 1,
            loads: Mutex::new(FuturesOrdered::new()),
        }
    }

    /// The offset of the last call of `outputs`, which ended the run with no
    /// failure, and the [`FailedCall`] of the run attempt before it. A
    /// shorter run returns that value only when it completed every entry
    /// before the failed message. Otherwise the failed message runs again in
    /// a later run, and its failure record drops.
    pub(super) fn finish<O>(self, outputs: &Outputs<O>) -> (Offset, Option<FailedCall>) {
        let completed = outputs.rest.len() + 1;
        let through = self.call_offset(completed - 1);
        let following = self
            .slice
            .as_ref()
            .and_then(|slice| slice.get(completed - 1));
        let failed = self
            .before
            .filter(|before| following == Some(&before.offset))
            .and_then(|before| before.failed);
        (through, failed)
    }

    /// The offset of the last call of `outputs`, and the [`FailedCall`] of
    /// the call after it, which failed with `error` and was discarded. Only
    /// a transient error makes a failure record.
    pub(super) fn finish_failed<O, X: ClassifyError>(
        self,
        outputs: &Outputs<O>,
        error: &X,
        _: &CallDiscarded,
    ) -> (Offset, Option<FailedCall>) {
        let completed = outputs.rest.len() + 1;
        let failed = transient(error).then(|| FailedCall {
            offset: self.call_offset(completed),
        });
        (self.call_offset(completed - 1), failed)
    }

    /// The end of the shorter run after a run whose last call, of `results`,
    /// did not settle its event. Only a transient error makes a failure
    /// record. An output that does not settle makes none.
    pub(super) fn rerun<O, X: ClassifyError>(self, results: &[Result<O, X>]) -> Before {
        let offset = self.call_offset(results.len().saturating_sub(1));
        let failed = results
            .last()
            .is_some_and(|result| result.as_ref().is_err_and(transient))
            .then_some(FailedCall { offset });
        Before { offset, failed }
    }

    /// The count of records that the source gave, the head included.
    pub(super) fn given(&self) -> usize {
        self.given
    }

    /// The offset of call `call`, from zero, which the source gave.
    pub(super) fn call_offset(&self, call: usize) -> Offset {
        match (call, &self.slice) {
            (0, _) | (_, None) => self.head.record.offset(),
            (_, Some(slice)) => slice[call - 1],
        }
    }
}

impl<M, P, F, Fut> ReloadRun<'_, M, P, F, Fut>
where
    M: MessageDeferStore,
    F: Fn(Offset) -> Fut,
    Fut: Future,
{
    /// Reads the slice after the head, and starts the load of each entry
    /// before the end of a shorter run. A failed read starts none, so the run
    /// ends after the head.
    async fn start(&mut self) {
        let mut slice = RunBuf::new();
        let after = self.head.record.offset();
        let limit = self.limit.saturating_sub(1);
        if let Err(error) = self
            .store
            .offsets_after(self.key, after, limit, &mut slice)
            .await
        {
            debug!(
                key = %self.key,
                offset = after,
                "Prosody cannot read the deferred messages after the head: {error:#}. The run \
                 ends after the head."
            );
            slice.clear();
        }

        let bound = self
            .before
            .as_ref()
            .map_or(Offset::MAX, |before| before.offset);
        let loads = self.loads.get_mut();
        for &offset in slice.iter().take_while(|&&offset| offset < bound) {
            loads.push_back(cooperative((self.load)(offset)));
        }
        self.slice = Some(slice);
    }
}

impl<M, P, F, Fut, E> RunSource for ReloadRun<'_, M, P, F, Fut>
where
    M: MessageDeferStore,
    P: Send + Sync + 'static,
    F: Fn(Offset) -> Fut + Send + Sync,
    Fut: Future<Output = Result<ConsumerRecord<P>, E>> + Send,
    E: Send,
    P: EventIdentity,
{
    type Payload = P;

    fn key(&self) -> &Key {
        self.key
    }

    fn limit(&self) -> usize {
        self.limit
    }

    /// Call 1 has the demand of a single reload of the head. Each later call
    /// has the demand of a queued message that did not fail. Failure demand
    /// keeps a reload out of group flushes.
    fn demand(&self, call: usize) -> DemandType {
        let retries = match call {
            0 => self.head.retry_count.saturating_add(1),
            _ => 1,
        };
        DemandType::Normal.retried(retries)
    }

    fn offset(&self, call: usize) -> Offset {
        self.call_offset(call)
    }

    /// The source knows no later id before its first call.
    fn known_ids(&self) -> impl Iterator<Item = Uuid> + Send + '_ {
        [].into_iter()
    }

    fn draining(&self) -> bool {
        *self.shutdown.borrow() >= ShutdownPhase::Draining
    }

    fn head(&self) -> (ConsumerRecord<P>, Uuid) {
        (self.head.record.clone(), self.head.id)
    }

    /// The next loaded entry. A failed load, or a record of another key, ends
    /// the run and drops the loads after it.
    async fn next(&mut self) -> Option<(ConsumerRecord<P>, Uuid)> {
        if self.slice.is_none() {
            self.start().await;
        }
        let loads = self.loads.get_mut();
        let record = match loads.next().await? {
            Ok(record) if record.key() == self.key => record,
            Ok(_) | Err(_) => {
                loads.clear();
                return None;
            }
        };
        self.given += 1;
        let id = dedup_uuid_for_record(self.identity, &record);
        Some((record, id))
    }
}

/// Whether `error` is transient.
fn transient<X: ClassifyError>(error: &X) -> bool {
    error.classify_error() == ErrorCategory::Transient
}
