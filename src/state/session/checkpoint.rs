//! Checkpoints: the stage and the promote of keyed state inside a handler
//! call.

use super::sealed::{Clean, Persisted, StageResult, StateLifecycle};
use super::stage::{new_evidence, stage};
use super::{KeyedStateSession, SessionInner};
use crate::batch::{self, EarlierCalls, Emptied, FlushError, holds_object};
use crate::coordinator::{Completes, Transactional, Unpublished, decide_and_promote};
use crate::error::{ErrorCategory, Release, RetryAlert, log_at};
use crate::state::StateBackend;
use crate::state::access::StateAccessError;
use crate::state::dirty::TouchedCollectionNames;
use crate::state::identity::CollectionId;
use crate::state::retry::Step;
use futures::future::join;
use std::mem::replace;
use std::panic::resume_unwind;
use tokio::{select, spawn};
use tracing::{Instrument, Level};

/// The stage step of a checkpoint.
const STAGE: Step<'static> = Step {
    action: "stage the changes of a checkpoint",
    key: None,
    collection: None,
    on_rejection: "The store rejected the changes. Prosody restores the touched collections and \
                   returns the error to the handler.",
};

/// The open Kafka transaction of the held sends of an attempt, from the serve
/// that prepares it to its end. One mutex of the session holds it.
///
/// A call that returns with a `Prepared` or `Taken` transaction fails its
/// attempt. No call can settle without its sends. A serve prepares only
/// into an idle slot. A whole commit takes the slot before the next serve.
/// A reset empties it. The end of the event closes it permanently.
pub(super) enum Publish<P> {
    /// No transaction is open.
    Idle,
    /// A serve prepared the transaction. Settle or a whole commit takes it.
    Prepared(P),
    /// A whole commit took the transaction. Its publish has not yet saved its
    /// decision, failed the attempt, or given the event to recovery.
    Taken,
    /// The event ended. A detached commit must not treat a cancelled
    /// transaction as a flush without sends.
    Terminated,
}

/// The collections that a checkpoint commits.
pub(super) enum Extent {
    /// Every collection that the attempt changed. The checkpoint completes
    /// the earlier messages of a run.
    Whole,
    /// One collection. The checkpoint completes no message, because the
    /// other collections of the earlier messages can hold changes.
    Collection(CollectionId),
}

impl<P> Publish<P> {
    /// Takes the prepared transaction for a whole commit. Only an idle slot
    /// permits a commit without sends. A terminated slot refuses the commit.
    pub(super) fn take(&mut self) -> Result<Option<P>, StateAccessError> {
        match self {
            Self::Idle => Ok(None),
            Self::Prepared(_) => {
                let prepared = self.end();
                *self = Self::Taken;
                Ok(prepared)
            }
            Self::Taken | Self::Terminated => Err(StateAccessError::Terminated),
        }
    }

    /// Empties the slot. Returns the transaction that no commit took.
    pub(super) fn end(&mut self) -> Option<P> {
        match replace(self, Self::Idle) {
            Self::Prepared(prepared) => Some(prepared),
            Self::Taken | Self::Idle => None,
            Self::Terminated => {
                *self = Self::Terminated;
                None
            }
        }
    }

    /// Whether a call that returns now fails its attempt.
    pub(super) fn open(&self) -> bool {
        matches!(self, Self::Prepared(_) | Self::Taken)
    }
}

/// Stages the collections of `extent` under a new stage id, promotes the
/// stage at once, and then drains them from both layers of the buffer.
/// Returns the messages that the checkpoint completed, and a `Persisted`
/// value.
///
/// Each checkpoint owns its stage result: it never fills the session's stage
/// slot, and it promotes its stage before it returns. The stage's event is
/// [`StageId::event`], and its markers name the messages that the
/// checkpoint completes. The `Emptied` value borrows the permit of its flush,
/// so no keyed-state change comes between the flush, the stage, and the
/// promote.
/// The drain runs only after the promote, so a failed checkpoint keeps the
/// buffer, and the end of the attempt stages the same changes again.
///
/// # Errors
///
/// The store's rejection of the stage, after a restore of the touched
/// collections. `Terminated` when shutdown stops a step.
///
/// [`StageId::event`]: crate::state::marker::StageId::event
pub(super) async fn checkpoint<B: StateBackend, L: Send + Sync>(
    inner: &SessionInner<B, L>,
    emptied: Emptied<'_>,
    extent: Extent,
) -> Result<Option<(Persisted, EarlierCalls)>, StateAccessError> {
    let (names, returned) = match extent {
        Extent::Whole => (
            inner
                .overlay
                .dirty()
                .touched_collections(&inner.state_key.key),
            emptied.returned,
        ),
        Extent::Collection(id) => (
            TouchedCollectionNames::from_iter([(id.state_type(), id.name().clone())]),
            None,
        ),
    };
    let alert = RetryAlert::default();
    let shutdown = || inner.termination.is_shutdown();
    let persisted = match stage_extent(inner, &names, returned.as_ref(), &alert).await {
        StageResult::Clean(clean) => Persisted::Clean(clean),
        StageResult::Staged(staged) => staged
            .promote(&alert, shutdown)
            .await
            .ok_or(StateAccessError::Terminated)?,
        StageResult::Rejected(rejection) => {
            let error = rejection.restore(&alert, shutdown).await;
            return Err(error.unwrap_or(StateAccessError::Terminated));
        }
        StageResult::Abandoned => return Err(StateAccessError::Terminated),
    };
    drain(inner, names);
    Ok(returned.map(|returned| (persisted, returned)))
}

/// Publishes `prepared`, the open transaction of the held sends that the
/// flush of a whole commit of `session` sent, as [`checkpoint`] commits the
/// whole attempt.
///
/// The decision is durable before the promote, and Kafka commits after it.
/// The decision names only the earlier calls of `emptied`, so the current
/// call can run again and recovery never retires it. Returns what
/// [`checkpoint`] returns, and the committed batch. Settle retires the batch
/// after the records of the completed calls.
///
/// The slot of `session` stays [`Publish::Taken`] until the decision is
/// durable or the attempt fails.
///
/// # Errors
///
/// The abort and the restore run first, and the attempt fails too:
///
/// - The store's rejection of the stage.
/// - `Terminated` when shutdown stops the stage.
/// - [`FlushError`] when the decision fails before its write.
///
/// `Terminated` when a step after the decision write fails, which gives the
/// event to recovery. After a release of the partition, a [`FlushError`] that
/// carries the release replaces each `Terminated`.
pub(super) async fn publish<B, L>(
    session: &KeyedStateSession<B, L>,
    prepared: <B::Transactional as Transactional>::Prepared,
    emptied: Emptied<'_>,
) -> Result<
    (
        Option<(Persisted, EarlierCalls)>,
        <B::Transactional as Transactional>::Committed,
    ),
    StateAccessError,
>
where
    B: StateBackend,
    L: Clone + Send + Sync + 'static,
{
    let inner = &*session.inner;
    let transactional = &inner.transactional;
    let names = (inner.overlay.dirty()).touched_collections(&inner.state_key.key);
    let returned = emptied.returned;
    let alert = RetryAlert::default();
    let shutdown = || inner.termination.is_shutdown();
    let staged = match stage_extent(inner, &names, returned.as_ref(), &alert).await {
        staged @ (StageResult::Staged(_) | StageResult::Clean(_)) => staged,
        StageResult::Rejected(rejection) => {
            let restore = rejection.restore(&alert, shutdown);
            let ((), error) = join(transactional.abort(prepared), restore).await;
            fail_attempt(session, ErrorCategory::Permanent, None);
            return Err(error.unwrap_or(StateAccessError::Terminated));
        }
        StageResult::Abandoned => {
            transactional.abort(prepared).await;
            fail_attempt(session, ErrorCategory::Terminal, transactional.released());
            return Err(terminated(transactional.released()));
        }
    };

    let completes = Completes::Commit(returned.as_ref());
    let decided = decide_and_promote(
        transactional,
        session,
        prepared,
        staged,
        completes,
        &alert,
        shutdown,
    );
    let (publishable, persisted) = match decided.await {
        Ok(decided) => decided,
        Err(Unpublished::Restored) => {
            fail_attempt(session, ErrorCategory::Transient, transactional.released());
            return Err(
                batch::unpublished(ErrorCategory::Transient, transactional.released()).into(),
            );
        }
        Err(Unpublished::Stopped) => return Err(to_recovery(session)),
    };
    // The decision is durable, so the call may return.
    let _ = inner.prepared.lock().end();
    let Some(committed) = transactional.commit(publishable).await else {
        return Err(to_recovery(session));
    };
    drain(inner, names);
    Ok((returned.map(|returned| (persisted, returned)), committed))
}

/// Stages the collections `names` under a new stage id, whose markers name
/// the calls of `returned`. A clean result when no collection changed.
async fn stage_extent<B: StateBackend, L: Send + Sync>(
    inner: &SessionInner<B, L>,
    names: &TouchedCollectionNames,
    returned: Option<&EarlierCalls>,
    alert: &RetryAlert,
) -> StageResult<B::Cell, B::Checks> {
    let (head, run) = returned.map(EarlierCalls::evidence).unzip();
    let run = run.unwrap_or_default();
    if names.is_empty() {
        return StageResult::Clean(Clean(run));
    }
    let evidence = new_evidence(inner, names, head, run);
    let event = evidence.stage.event();
    stage(inner, event, names, evidence, STAGE, alert).await
}

/// Drains the collections `names` from both layers of the buffer.
fn drain<B: StateBackend, L>(inner: &SessionInner<B, L>, names: TouchedCollectionNames) {
    let dirty = inner.overlay.dirty();
    for (state_type, name) in names {
        dirty.remove_collection(&CollectionId::new(
            inner.state_key.clone(),
            state_type,
            name,
        ));
    }
}

/// Fails the attempt of `session` after a whole commit aborted its Kafka
/// transaction before the decision, for a cause of `category`. `release` is the
/// release of the partition that caused it, if any. The abort and the restore
/// ran first. A handler that ignores the error of the commit still fails its
/// attempt, so no call settles without its sends.
///
/// The failure is recorded before the slot ends. A call that returns between
/// the two sees the slot, and a later call sees the failure.
fn fail_attempt<B, L>(
    session: &KeyedStateSession<B, L>,
    category: ErrorCategory,
    release: Option<Release>,
) where
    B: StateBackend,
    L: Clone + Send + Sync + 'static,
{
    session.attempt_view().abort_commit(category, release);
    let _ = session.inner.prepared.lock().end();
}

/// Gives the event of `session` to recovery after a failure that followed its
/// decision write. Returns the error for the handler.
fn to_recovery<B, L>(session: &KeyedStateSession<B, L>) -> StateAccessError
where
    B: StateBackend,
    L: Clone + Send + Sync + 'static,
{
    // The next owner of a released partition finishes the batch. Nothing failed.
    let release = session.inner.transactional.released();
    let level = Release::level(release, Level::ERROR);
    log_at!(
        level,
        key = %session.inner.state_key.key,
        "A context commit stopped after its decision. Prosody abandons the event and publishes no \
         other transactional batch until recovery finishes the batch."
    );
    session.give_to_recovery();
    let _ = session.inner.prepared.lock().end();
    terminated(release)
}

/// The error of a commit that stopped: `Terminated`, or an error of the same
/// category that carries the `release` of the partition.
fn terminated(release: Option<Release>) -> StateAccessError {
    release.map_or(StateAccessError::Terminated, |release| {
        batch::unpublished(ErrorCategory::Transient, Some(release)).into()
    })
}

/// Refuses a commit of `session` after recovery took its event. The batch of
/// an earlier commit is then decided, so no later commit of the call may
/// stage, promote, or record ids.
///
/// # Errors
///
/// `Terminated` when recovery owns the event.
pub(super) fn refuse_after_recovery<S: StateLifecycle>(
    session: &S,
) -> Result<(), StateAccessError> {
    if session.recovery_owns() {
        return Err(StateAccessError::Terminated);
    }
    Ok(())
}

/// Runs the steps of a checkpoint of `session` on their own task, and waits
/// for them.
///
/// A dropped checkpoint cancels only this wait: its steps run to their end,
/// or until the event of `session` ends. The steps hold the session gate, so
/// every later operation of the session, and the end of the attempt, waits
/// for them. A terminated event drops the steps at their next await, so only
/// a statement that the store already received can finish after the event. A
/// panic of the steps resumes here.
///
/// A checkpoint inside a batch access closure fails at once. Its flush would
/// wait for that closure. The check runs on the caller's task, before the
/// steps wait for the session gate.
///
/// # Errors
///
/// The error of the steps, or `Terminated` when the event or the runtime
/// ends first. [`FlushError::Reentered`] inside a batch access closure.
pub(crate) async fn run_to_end<S, T, F>(session: &S, steps: F) -> Result<T, StateAccessError>
where
    S: StateLifecycle,
    T: Send + 'static,
    F: Future<Output = Result<T, StateAccessError>> + Send + 'static,
{
    if holds_object() {
        return Err(FlushError::Reentered.into());
    }
    let session = session.clone();
    let steps = async move {
        select! {
            biased;
            () = session.ended() => Err(StateAccessError::Terminated),
            result = steps => result,
        }
    };
    match spawn(steps.in_current_span()).await {
        Ok(result) => result,
        Err(error) => match error.try_into_panic() {
            Ok(panic) => resume_unwind(panic),
            Err(_) => Err(StateAccessError::Terminated),
        },
    }
}
