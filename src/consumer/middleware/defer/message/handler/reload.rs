//! A retry timer owns the source of a deferred run. Only its commit hook
//! can remove the prefix whose calls settled together.

use super::super::store::MessageDeferStore;
use super::{Completion, MessageDeferHandler, MessageDeferOutput};
use crate::consumer::Keyed;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid_for_record};
use crate::consumer::middleware::defer::{decider::DeferralDecider, error::DeferError};
use crate::consumer::middleware::run::{
    Outputs, RunHandler, RunOutcome, RunRecords, SplitCause, Tail,
};
use crate::consumer::middleware::{Many, One, abandon, abort, settle, split};
use crate::consumer::partition::ShutdownPhase;
use crate::coordinator::Transactional;
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::loader::MessageLoader;
use crate::state::descriptor::Registered;
use crate::state::session::{LifecycleAccess, sealed::StateLifecycle};
use crate::timers::UncommittedTimer;
use crate::{EventIdentity, Key, Offset};
use futures::{StreamExt, stream};
use tokio::sync::watch;
use tracing::{error, warn};

/// A run of a deferred key splits, so each message queues behind the key's
/// deferred messages alone.
impl<T, M, L, D> RunHandler for MessageDeferHandler<T, M, L, D>
where
    T: RunHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    L::Payload: EventIdentity,
{
    async fn on_run<C>(
        &self,
        context: C,
        run: &mut RunRecords<Self::Payload>,
        tail: impl Future<Output = Tail<Self::Payload>> + Send,
    ) -> RunOutcome<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        match self.store.is_deferred(run.key()).await {
            Ok(None) => {
                let ran = self.handler.on_run(context, run, tail).await;
                ran.map(MessageDeferOutput::Inner, DeferError::Handler)
            }
            _ => RunOutcome::Split(SplitCause::Deferred, Vec::new()),
        }
    }

    async fn reload<C, U>(
        &self,
        context: C,
        timer: U,
        limit: usize,
        shutdown: watch::Receiver<ShutdownPhase>,
    ) -> Option<U>
    where
        C: EventContext<Payload = T::Payload>,
        U: UncommittedTimer,
    {
        // The transaction decision for a timer can store only one reload id.
        let session = context.state(Registered::new(LifecycleAccess));
        if !session.is_ok_and(|session| !session.transactional().selected()) {
            return Some(timer);
        }

        let key = timer.key().clone();
        let (head, count, id) = match self.load_head(&context, &key).await {
            Ok(Some(head)) => head,
            Err(error) if error.classify_error() == ErrorCategory::Transient => {
                warn!(%key,"Prosody retries the head alone after a load error. {error:#}");
                return Some(timer);
            }
            Err(error) => {
                error!(%key,"Prosody could not load the deferred head. {error:#}");
                timer.abort().await;
                return None;
            }
            Ok(None) => {
                let (_, guard) = timer.into_inner();
                settle(self, context, One(guard, Ok(MessageDeferOutput::NoInner))).await;
                return None;
            }
        };
        let offset = head.offset();
        let mut run = RunRecords::deferred(head, id, count.saturating_add(1), limit, shutdown);
        let tail = tail(self, &key, offset, limit - 1, self.identity());
        let result = self.handler.on_run(context.clone(), &mut run, tail).await;

        context.uncancel();
        let results = match result {
            RunOutcome::Ended(outputs, _) => {
                let last = run.records[outputs.calls() - 1].offset();
                match self.schedule_retry_timer(&context, 0).await {
                    Ok(()) => {
                        let mut completion = Completion::new(key, offset);
                        completion.last = last;
                        let outputs = Outputs {
                            first: MessageDeferOutput::Reloaded(outputs.first, completion),
                            rest: outputs
                                .rest
                                .into_iter()
                                .map(MessageDeferOutput::Inner)
                                .collect(),
                            discarded: outputs.discarded.map(DeferError::Handler),
                        };
                        let (_, guard) = timer.into_inner();
                        settle(self, context, Many(guard, outputs)).await;
                        return None;
                    }
                    Err(error) => {
                        warn!(%key,offset,"Prosody cannot replace the retry timer: {error}. Prosody retries the head alone.");
                        outputs.results()
                    }
                }
            }
            RunOutcome::Split(SplitCause::CallFailed, mut calls) => {
                if let Some(Err(error)) = calls.pop() {
                    let result = self
                        .handle_retry_failure(&context, &key, offset, count, run.demand(0), error)
                        .await;
                    if matches!(result, Ok(_) | Err(DeferError::Handler(_))) {
                        let (_, guard) = timer.into_inner();
                        settle(self, context, One(guard, result)).await;
                        return None;
                    }
                }
                calls
            }
            RunOutcome::Split(_, calls) | RunOutcome::Rerun(calls) => calls,
            RunOutcome::Abandoned(calls) => {
                if let Some(Err(error)) = calls.last() {
                    error!(%key,offset,"Prosody abandoned a deferred run. {error:#}");
                }
                abandon(&self.handler, context, abort([timer], calls)).await;
                return None;
            }
        };
        let [timer] = split(&self.handler, context, [timer], results).await?;
        Some(timer)
    }

    fn abort_alert(&self) -> Option<&RetryAlert> {
        self.handler.abort_alert()
    }
}

/// A later load never waits for capacity. The first unavailable entry
/// ends the prefix and remains in the queue.
async fn tail<T, M, L, D>(
    handler: &MessageDeferHandler<T, M, L, D>,
    key: &Key,
    head: Offset,
    limit: usize,
    identity: DedupIdentity<'_>,
) -> Tail<L::Payload>
where
    M: MessageDeferStore,
    L: MessageLoader,
    D: DeferralDecider,
    L::Payload: EventIdentity,
{
    let mut records = Tail::new();
    let offsets = match handler.store.offsets_after(key, head, limit).await {
        Ok(offsets) => offsets,
        Err(error) => {
            warn!(%key,"Prosody cannot read later offsets: {error}. Prosody retries only the head.");
            return records;
        }
    };
    records.reserve_exact(offsets.len().min(limit));
    let mut loads = stream::iter(offsets.iter().copied().take(limit))
        .map(|offset| {
            handler
                .loader
                .try_load_message(handler.topic, handler.partition, offset)
        })
        .buffered(limit);
    while let Some(Ok(record)) = loads.next().await {
        if record.key() != key || record.offset() != offsets[records.len()] {
            break;
        }
        let id = dedup_uuid_for_record(identity, &record);
        records.push((record, id));
    }
    records
}
