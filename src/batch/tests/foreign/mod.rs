//! The batch of a language client. This module holds a fake client object
//! over a Rust batch, and the phase subject over it. Its tests check the
//! rules of client accesses and object shapes.

mod definitions;

use super::hold::PLAIN;
use super::phases::Subject;
use super::{
    Call, Context, Log, Make, OBJECTS, ProbeError, Steps, attempt, commit, context, drain,
};
use crate::batch::foreign::ForeignSet;
use crate::batch::set::Register;
use crate::batch::{
    BatchConfigurationError, Factory, Foreign, ForeignDefinition, ForeignError, ForeignFactory,
    ForeignHandle, HoldError, Holding, Layout, Merge, Methods, OpenError, Signal, foreign_handles,
    foreign_set, register,
};
use crate::consumer::event_context::{DynEventContext, ErasedCategory};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::StageVote;
use color_eyre::eyre::{Result, bail, ensure};
use futures::FutureExt;
use futures::future::{BoxFuture, join, pending, ready};
use parking_lot::Mutex as SyncMutex;
use std::any::Any;
use std::array::from_fn;
use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use thiserror::Error;
use tokio::select;
use tokio::sync::{Mutex, Notify};
use tokio::task::yield_now;

/// No option keys.
const NO_KEYS: [&str; 0] = [];

/// A client object over a Rust batch. Each method locks the batch, and
/// `post_flush` and `abort` take it. Those two yield once first, as a call
/// into another runtime does. A merge of an object that refuses fails.
pub(super) struct Fake<T> {
    batch: Arc<Mutex<Option<T>>>,
    methods: Methods,
    refuses: AtomicBool,
}

/// A factory that calls its closure.
pub(super) struct Maker<F>(pub(super) F);

/// The fake object had no batch to call, or a call held it.
#[derive(Debug, Error)]
#[error("the fake client object had no batch to call")]
struct Gone;

/// The phase subject through the batch of a language client. Definition 0
/// has every method but `merge`. Definition 1 has no `abort`. Definition 2
/// has no `post_flush`, and its factory opens its objects.
pub(super) struct Erased;

impl<T> Fake<T> {
    pub(super) fn new(batch: T, methods: Methods) -> Self {
        Self {
            batch: Arc::new(Mutex::new(Some(batch))),
            methods,
            refuses: AtomicBool::new(false),
        }
    }

    /// Makes each later merge of this object fail.
    pub(super) fn refuse(&self) {
        self.refuses.store(true, Ordering::Relaxed);
    }

    /// Runs `with` on the batch. `None` when a call holds it.
    pub(super) fn with<R, F: FnOnce(&mut T) -> R>(&self, with: F) -> Option<R> {
        let Ok(mut batch) = self.batch.try_lock() else {
            return None;
        };
        batch.as_mut().map(with)
    }
}

impl<T: Merge> Foreign for Fake<T> {
    fn methods(&self) -> Methods {
        self.methods
    }

    fn flush<'a>(&'a self, signal: Signal<'a>) -> BoxFuture<'a, Result<(), ForeignError>> {
        async move {
            let mut batch = self.batch.lock().await;
            let batch = batch.as_mut().ok_or_else(gone)?;
            batch.flush(signal).await.map_err(method)
        }
        .boxed()
    }

    fn pre_flush<'a>(&'a self, signal: Signal<'a>) -> BoxFuture<'a, Result<(), ForeignError>> {
        async move {
            let mut batch = self.batch.lock().await;
            let prepare = batch.as_mut().and_then(|batch| batch.pre_flush(signal));
            prepare.ok_or_else(gone)?.await.map_err(method)
        }
        .boxed()
    }

    fn should_flush(&self) -> bool {
        self.with(|batch| batch.should_flush()).unwrap_or(false)
    }

    fn merge(&self, other: &dyn Foreign) -> Result<(), ForeignError> {
        let other = (other as &dyn Any)
            .downcast_ref::<Self>()
            .filter(|other| !other.refuses.load(Ordering::Relaxed))
            .ok_or_else(gone)?;
        let Ok(other) = other.batch.try_lock() else {
            return Err(gone());
        };
        let other = other.as_ref().ok_or_else(gone)?;
        self.with(|batch| batch.merge(other)).ok_or_else(gone)
    }

    fn post_flush(&self) -> BoxFuture<'static, Result<(), ForeignError>> {
        let batch = Arc::clone(&self.batch);
        async move {
            yield_now().await;
            let batch = batch.lock().await.take().ok_or_else(gone)?;
            batch.post_flush().await.map_err(method)
        }
        .boxed()
    }

    fn abort(&self) -> BoxFuture<'static, Result<(), ForeignError>> {
        let batch = Arc::clone(&self.batch);
        async move {
            yield_now().await;
            let batch = batch.lock().await.take().ok_or_else(gone)?;
            batch.abort().await.map_err(method)
        }
        .boxed()
    }
}

impl<F> ForeignFactory for Maker<F>
where
    F: Fn() -> BoxFuture<'static, Result<Box<dyn Foreign>, ForeignError>> + Send + Sync + 'static,
{
    fn make(&self) -> BoxFuture<'static, Result<Box<dyn Foreign>, ForeignError>> {
        (self.0)()
    }
}

impl Subject for Erased {
    type Handles = (Vec<ForeignHandle>, [Make; OBJECTS]);
    type Tables = <ForeignSet as Register>::Tables;

    const DROP_ABORTS: bool = true;
    const TERMINAL: ErrorCategory = ErrorCategory::Transient;

    fn subscribe(
        steps: [Steps; OBJECTS],
        log: &Log,
    ) -> Result<(Self::Handles, Self::Tables), BatchConfigurationError> {
        let makes: [Make; OBJECTS] = from_fn(|id| Make {
            id,
            steps: steps[id],
            log: log.clone(),
        });
        let definitions = makes
            .iter()
            .map(|make| {
                let make = make.clone();
                let factory = Maker(move || ready(Ok(fake(&make))).boxed());
                ForeignDefinition::new(Box::new(factory), None, NO_KEYS, None)
            })
            .collect::<Result<_, _>>()?;
        let (handles, tables, _lanes) = register(foreign_set(definitions)?, Layout::alone(1))?;
        Ok(((foreign_handles(handles), makes), tables))
    }

    async fn access(
        context: &Holding<Context, ()>,
        (handles, makes): &Self::Handles,
        id: usize,
    ) -> Result<(), ProbeError> {
        let accessed = match id {
            2 => DynEventContext::batch_async(context, &handles[id]).await,
            _ => DynEventContext::batch(context, &handles[id], &mut || Ok(fake(&makes[id]))),
        };
        accessed
            .map(drop)
            .map_err(|_| ProbeError(ErrorCategory::Terminal))
    }

    fn has(id: usize, call: Call) -> bool {
        !matches!((id, call), (1, Call::Abort) | (2, Call::PostFlush))
    }
}

/// Two first opens in one attempt each make an object, and both get the
/// first one in the slot. The waiter's object comes second, so it finds the
/// slot locked by the holder's guard and waits for the guard's drop. Its
/// own object ends by its abort, and the attempt flushes only the other one.
#[tokio::test]
async fn concurrent_opens_share_one_object() -> Result<()> {
    let log = Log::default();
    let opened = AtomicUsize::new(0);
    let released = Arc::new(Notify::new());
    let factory = Maker({
        let (log, released) = (log.clone(), Arc::clone(&released));
        move || {
            let id = opened.fetch_add(1, Ordering::Relaxed);
            let make = Make {
                id,
                steps: PLAIN,
                log: log.clone(),
            };
            let released = Arc::clone(&released);
            async move {
                if id == 0 {
                    released.notified().await;
                }
                Ok(boxed(Fake::new(
                    make.make(),
                    Methods::FLUSH | Methods::ABORT,
                )))
            }
            .boxed()
        }
    });
    let definition = ForeignDefinition::new(Box::new(factory), None, NO_KEYS, None)?;
    let (handles, tables, _lanes) = register(foreign_set(vec![definition])?, Layout::alone(1))?;
    let (handles, released) = (&foreign_handles(handles), &released);
    let result = attempt(&tables, context(StageVote::Ready), |context| async move {
        let open = || DynEventContext::batch_async(&context, &handles[0]);
        let waiter = async { open().await.map(drop) };
        let holder = async {
            let guard = open().await?;
            released.notify_one();
            yield_now().await;
            drop(guard);
            Ok(())
        };
        let (second, first) = join(waiter, holder).await;
        second.and(first)
    })
    .await
    .map(drop);
    ensure!(result.is_ok(), "an open failed: {:?}", result.err());

    drain(&log).await;
    let flushed = [Call::Made, Call::Flush, Call::Dropped];
    let lost = [Call::Made, Call::Abort, Call::Dropped];
    ensure!(log.calls(1) == flushed, "the winner: {:?}", log.calls(1));
    ensure!(log.calls(0) == lost, "the loser: {:?}", log.calls(0));
    Ok(())
}

/// An async access that waits for the slot past the end of its attempt
/// gets no guard. The handler drops its guard while the access waits, and
/// returns before the access runs again. The access then fails
/// `Terminated`, and the object ends by its abort.
#[tokio::test]
async fn a_wait_past_the_attempt_fails() -> Result<()> {
    let log = Log::default();
    let ((handles, _), tables) = Erased::subscribe([PLAIN; OBJECTS], &log)?;
    let mut kept = None;
    let (handle, keep) = (&handles[2], &mut kept);
    let ended = attempt(&tables, context(StageVote::Ready), |context| async move {
        let guard = DynEventContext::batch_async(&context, handle).await?;
        let (context, handle) = (context.clone(), handle.clone());
        let mut waiting = Box::pin(async move {
            DynEventContext::batch_async(&context, &handle)
                .await
                .map(drop)
        });
        let early = (&mut waiting).now_or_never();
        drop(guard);
        *keep = Some((waiting, early.is_none()));
        Ok::<_, OpenError<ForeignError>>(())
    })
    .await;
    ensure!(ended.is_err(), "the attempt ended with a waiting access");

    let Some((waiting, waited)) = kept else {
        bail!("the handler kept no access");
    };
    ensure!(waited, "the access did not wait for the guard");
    let late = waiting.await;
    let terminated = matches!(late, Err(OpenError::Hold(HoldError::Terminated)));
    ensure!(terminated, "a late access gave {late:?}");
    drain(&log).await;
    let lost = [Call::Made, Call::Abort, Call::Dropped];
    ensure!(log.calls(2) == lost, "the object: {:?}", log.calls(2));
    Ok(())
}

/// The erased accessors refuse a handle of another subscription, and a use
/// after the handler returned. Neither makes an object.
#[tokio::test]
async fn foreign_accesses_outside_the_attempt_fail() -> Result<()> {
    let log = Log::default();
    let ((handles, makes), tables) = Erased::subscribe([PLAIN; OBJECTS], &log)?;
    let ((other, _), _) = Erased::subscribe([PLAIN; OBJECTS], &log)?;
    let refused = |context: &Holding<Context, ()>, handles: &[ForeignHandle]| {
        let mut make = || Ok(fake(&makes[0]));
        let held = DynEventContext::batch(context, &handles[0], &mut make).map(drop);
        let opened = DynEventContext::batch_async(context, &handles[2]).now_or_never();
        (held.err(), opened.map(|opened| opened.map(drop).err()))
    };
    let kept = attempt(&tables, context(StageVote::Ready), |context| async move {
        let refused = refused(&context, &other);
        Ok::<_, ProbeError>((context, refused))
    })
    .await;
    let (context, inside) = kept?.into_parts().0;

    let unregistered = |error: &Option<OpenError<ForeignError>>| {
        matches!(error, Some(OpenError::Hold(HoldError::Unregistered)))
    };
    ensure!(unregistered(&inside.0), "a sync access gave {:?}", inside.0);
    ensure!(
        inside.1.as_ref().is_some_and(unregistered),
        "an async access gave {:?}",
        inside.1
    );
    let (held, opened) = refused(&context, &handles);
    let terminated = |error: &Option<OpenError<ForeignError>>| {
        matches!(error, Some(OpenError::Hold(HoldError::Terminated)))
    };
    ensure!(terminated(&held), "a late sync access gave {held:?}");
    ensure!(
        opened.as_ref().is_some_and(terminated),
        "a late async access gave {opened:?}"
    );
    ensure!(log.entries().is_empty(), "an access made an object");
    Ok(())
}

/// A mid-handler commit flushes each object. When the attempt's future then
/// drops, an object that the handler accessed again after the commit aborts.
/// An object that the handler did not access again does not abort.
#[tokio::test]
async fn an_access_after_a_commit_owes_the_abort() -> Result<()> {
    let log = Log::default();
    let (handles, tables) = Erased::subscribe([PLAIN; OBJECTS], &log)?;
    let parked = Notify::new();
    let (handles, parked) = (&handles, &parked);
    let running = attempt(&tables, context(StageVote::Ready), |context| async move {
        Erased::access(&context, handles, 0).await?;
        Erased::access(&context, handles, 2).await?;
        commit(&context)
            .await
            .map_err(|_| ProbeError(ErrorCategory::Terminal))?;
        Erased::access(&context, handles, 0).await?;
        parked.notify_one();
        pending::<Result<(), ProbeError>>().await
    });
    select! {
        _ = running => bail!("the attempt ended"),
        () = parked.notified() => {}
    }

    drain(&log).await;
    let again = [Call::Made, Call::Flush, Call::Abort, Call::Dropped];
    let once = [Call::Made, Call::Flush, Call::Dropped];
    ensure!(log.calls(0) == again, "object 0: {:?}", log.calls(0));
    ensure!(log.calls(2) == once, "object 2: {:?}", log.calls(2));
    Ok(())
}

/// A factory that records `id` in `order`, and opens a fake over a plain
/// probe.
fn opener(order: &Arc<SyncMutex<Vec<usize>>>, id: usize) -> Box<dyn ForeignFactory> {
    let order = Arc::clone(order);
    let make = Make {
        id,
        steps: PLAIN,
        log: Log::default(),
    };
    Box::new(Maker(move || {
        order.lock().push(id);
        ready(Ok(boxed(Fake::new(make.make(), Methods::FLUSH)))).boxed()
    }))
}

/// A fake over a probe of `make`, with the methods of its definition in
/// [`Erased`].
fn fake(make: &Make) -> Box<dyn Foreign> {
    let id = make.id;
    let when = |has: bool, method| if has { method } else { Methods::default() };
    let methods = Methods::FLUSH
        | when(make.steps.prepares, Methods::PRE_FLUSH)
        | when(Erased::has(id, Call::Abort), Methods::ABORT)
        | when(Erased::has(id, Call::PostFlush), Methods::POST_FLUSH);
    boxed(Fake::new(make.make(), methods))
}

/// The fake as a client object.
fn boxed<T: Merge>(fake: Fake<T>) -> Box<dyn Foreign> {
    Box::new(fake)
}

fn gone() -> ForeignError {
    ForeignError::Method {
        category: ErasedCategory::Transient,
        source: Box::new(Gone),
    }
}

/// The error of a client method, with the category that a binding gives it.
/// A client error is never `Terminal`.
pub(super) fn method<E: ClassifyError + Error + Send + Sync + 'static>(error: E) -> ForeignError {
    let category = match error.classify_error() {
        ErrorCategory::Permanent => ErasedCategory::Permanent,
        ErrorCategory::Transient | ErrorCategory::Terminal => ErasedCategory::Transient,
    };
    ForeignError::Method {
        category,
        source: Box::new(error),
    }
}
