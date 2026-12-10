//! The batch of a language client. This module holds a fake client object
//! over a Rust batch, and the object subject over it. Its tests check the
//! rules of client accesses and object shapes.

mod definitions;

use super::probe::Probe;
use super::subject::{Subject, made};
use super::{Call, Context, Fault, Log, Make, OBJECTS, PLAIN, Script, attempt, context, drain};
use crate::batch::erased::ErasedSet;
use crate::batch::set::Register;
use crate::batch::{
    BatchAccessError, BatchAsyncError, BatchConfigurationError, BatchMethods, BatchSettings,
    CancelSignal, ErasedBatch, ErasedBatchError, ErasedDefinition, ErasedFactory, ErasedHandle,
    Factory, HoldingContext, Measure, Merge, erased_handles, erased_set, register,
};
use crate::consumer::event_context::{DynEventContext, ErasedCategory};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::StageStatus;
use color_eyre::eyre::{Result, bail, ensure};
use futures::FutureExt;
use futures::future::{BoxFuture, join, ready};
use parking_lot::Mutex as SyncMutex;
use std::any::Any;
use std::array::from_fn;
use std::error::Error;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use thiserror::Error;
use tokio::sync::{Mutex, Notify};
use tokio::task::yield_now;

/// No option keys.
const NO_KEYS: [&str; 0] = [];

/// The option keys of the limits.
pub(super) const LIMIT_KEYS: [&str; 2] = ["max_size", "max_messages"];

/// A client object over a Rust batch. Each method locks the batch, and
/// `post_flush` and `abort` take it. Those two yield once first, as a call
/// into another runtime does. A merge of an object that refuses fails.
pub(super) struct Fake<T> {
    batch: Arc<Mutex<Option<T>>>,
    methods: BatchMethods,
    refuses: AtomicBool,
}

/// A factory that calls its closure.
pub(super) struct Maker<F>(pub(super) F);

/// The fake object has no batch to call, or a call holds it.
#[derive(Debug, Error)]
#[error("the fake client object had no batch to call")]
struct Gone;

/// The phase subject through the batch of a language client. Definition 0
/// has every method but `merge`. Definition 1 has no `abort`. Definition 2
/// has no `post_flush`, and its factory opens its objects.
pub(super) struct Erased;

impl<T> Fake<T> {
    pub(super) fn new(batch: T, methods: BatchMethods) -> Self {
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

impl<T: Merge + Measure> ErasedBatch for Fake<T> {
    fn methods(&self) -> BatchMethods {
        self.methods
    }

    fn flush<'a>(
        &'a self,
        signal: CancelSignal<'a>,
    ) -> BoxFuture<'a, Result<(), ErasedBatchError>> {
        async move {
            let mut batch = self.batch.lock().await;
            let batch = batch.as_mut().ok_or_else(gone)?;
            batch.flush(signal).await.map_err(method)
        }
        .boxed()
    }

    fn pre_flush<'a>(
        &'a self,
        signal: CancelSignal<'a>,
    ) -> BoxFuture<'a, Result<(), ErasedBatchError>> {
        async move {
            let mut batch = self.batch.lock().await;
            let pre_flush = batch.as_mut().and_then(|batch| batch.pre_flush(signal));
            pre_flush.ok_or_else(gone)?.await.map_err(method)
        }
        .boxed()
    }

    fn size(&self) -> usize {
        self.with(|batch| batch.size()).unwrap_or_default()
    }

    fn merge(&self, other: &dyn ErasedBatch) -> Result<(), ErasedBatchError> {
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

    fn post_flush(&self) -> BoxFuture<'static, Result<(), ErasedBatchError>> {
        let batch = Arc::clone(&self.batch);
        async move {
            yield_now().await;
            let batch = batch.lock().await.take().ok_or_else(gone)?;
            batch.post_flush().await.map_err(method)
        }
        .boxed()
    }

    fn abort(&self) -> BoxFuture<'static, Result<(), ErasedBatchError>> {
        let batch = Arc::clone(&self.batch);
        async move {
            yield_now().await;
            let batch = batch.lock().await.take().ok_or_else(gone)?;
            batch.abort().await.map_err(method)
        }
        .boxed()
    }
}

impl<F> ErasedFactory for Maker<F>
where
    F: Fn() -> BoxFuture<'static, Result<Box<dyn ErasedBatch>, ErasedBatchError>>
        + Send
        + Sync
        + 'static,
{
    fn make(&self) -> BoxFuture<'static, Result<Box<dyn ErasedBatch>, ErasedBatchError>> {
        (self.0)()
    }
}

impl Subject for Erased {
    type Handles = (Vec<ErasedHandle>, [Make; OBJECTS]);
    type Tables = <ErasedSet as Register>::Tables;

    const DROP_ABORTS: bool = true;
    const TERMINAL: ErrorCategory = ErrorCategory::Transient;

    fn subscribe(
        scripts: [Script; OBJECTS],
        log: &Log,
    ) -> Result<(Self::Handles, Self::Tables), BatchConfigurationError> {
        let makes: [Make; OBJECTS] = from_fn(|id| Make::new(id, scripts[id], log));
        let definitions = makes
            .iter()
            .map(|make| {
                let (max_size, max_messages) = limits(make.script);
                let make = make.clone();
                let factory = Maker(move || ready(Ok(fake(&make))).boxed());
                let factory = Box::new(factory);
                ErasedDefinition::new(factory, None, LIMIT_KEYS, None, max_size, max_messages)
            })
            .collect::<Result<_, _>>()?;
        let (handles, tables, _mergers) =
            register(erased_set(definitions)?, BatchSettings::without_groups(1))?;
        Ok(((erased_handles(handles), makes), tables))
    }

    async fn hold(
        context: &HoldingContext<Context, ()>,
        (handles, makes): &Self::Handles,
        id: usize,
        record: usize,
        fault: Fault,
    ) -> Result<(), Option<BatchAccessError>> {
        let mut output = None;
        let mut hold = |object: &dyn ErasedBatch| {
            let fake = (object as &dyn Any).downcast_ref::<Fake<Probe>>();
            output = fake.and_then(|fake| fake.with(|probe| probe.hold(record, fault)));
        };
        let mut factory = || Ok(fake(&makes[id]));
        made(match id {
            2 => DynEventContext::batch_async(context, &handles[id], &mut hold).await,
            _ => DynEventContext::batch(context, &handles[id], &mut factory, &mut hold),
        })?;
        output.ok_or(None)
    }

    fn has(id: usize, call: Call) -> bool {
        !matches!((id, call), (1, Call::Abort) | (2, Call::PostFlush))
    }
}

/// Two first accesses in one attempt each make an object, and both get the
/// first one in the slot. The factory of the first access waits until the
/// second access ends, so the second object reaches the slot first. The first
/// object ends by abort. The attempt flushes only the second object.
#[tokio::test]
async fn concurrent_makes_share_one_object() -> Result<()> {
    let log = Log::default();
    let opened = AtomicUsize::new(0);
    let released = Arc::new(Notify::new());
    let factory = Maker({
        let (log, released) = (log.clone(), Arc::clone(&released));
        move || {
            let id = opened.fetch_add(1, Ordering::Relaxed);
            let make = Make::new(id, PLAIN, &log);
            let released = Arc::clone(&released);
            async move {
                if id == 0 {
                    released.notified().await;
                }
                Ok(boxed(Fake::new(
                    make.make(),
                    BatchMethods::FLUSH | BatchMethods::ABORT,
                )))
            }
            .boxed()
        }
    });
    let definition = ErasedDefinition::new(Box::new(factory), None, NO_KEYS, None, None, None)?;
    let (handles, tables, _mergers) = register(
        erased_set(vec![definition])?,
        BatchSettings::without_groups(1),
    )?;
    let (handles, released) = (&erased_handles(handles), &released);
    let result = attempt(&tables, context(StageStatus::Ready), |context| async move {
        let access =
            || async { DynEventContext::batch_async(&context, &handles[0], &mut |_| ()).await };
        let waiter = access();
        let first = async {
            let accessed = access().await;
            released.notify_one();
            accessed
        };
        let (second, first) = join(waiter, first).await;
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

/// An async access whose factory returns after the end of its attempt never
/// runs its closure. The handler returns while the factory waits. The access
/// then fails `Terminated`, and the made object ends by its abort.
#[tokio::test]
async fn a_make_past_the_attempt_fails() -> Result<()> {
    let log = Log::default();
    let released = Arc::new(Notify::new());
    let factory = Maker({
        let (make, released) = (Make::new(0, PLAIN, &log), Arc::clone(&released));
        move || {
            let (make, released) = (make.clone(), Arc::clone(&released));
            async move {
                released.notified().await;
                Ok(boxed(Fake::new(
                    make.make(),
                    BatchMethods::FLUSH | BatchMethods::ABORT,
                )))
            }
            .boxed()
        }
    });
    let definition = ErasedDefinition::new(Box::new(factory), None, NO_KEYS, None, None, None)?;
    let (handles, tables, _mergers) = register(
        erased_set(vec![definition])?,
        BatchSettings::without_groups(1),
    )?;
    let (handles, mut kept) = (erased_handles(handles), None);
    let (handle, keep) = (&handles[0], &mut kept);
    let ended = attempt(&tables, context(StageStatus::Ready), |context| async move {
        let (context, handle) = (context.clone(), handle.clone());
        let mut waiting = Box::pin(async move {
            let mut ran = false;
            let accessed =
                DynEventContext::batch_async(&context, &handle, &mut |_| ran = true).await;
            (accessed, ran)
        });
        let early = (&mut waiting).now_or_never();
        *keep = Some((waiting, early.is_none()));
        Ok::<_, BatchAsyncError<ErasedBatchError>>(())
    })
    .await;
    ensure!(ended.is_ok(), "the attempt failed: {:?}", ended.err());

    let Some((waiting, waited)) = kept else {
        bail!("the handler kept no access");
    };
    ensure!(waited, "the access did not wait for its factory");
    released.notify_one();
    let (late, ran) = waiting.await;
    let terminated = matches!(
        late,
        Err(BatchAsyncError::Access(BatchAccessError::Terminated))
    );
    ensure!(terminated && !ran, "a late access gave {late:?}, ran {ran}");
    drain(&log).await;
    let lost = [Call::Made, Call::Abort, Call::Dropped];
    ensure!(log.calls(0) == lost, "the object: {:?}", log.calls(0));
    Ok(())
}

/// A factory that records `id` in `order`, and opens a fake over a plain
/// probe.
fn opener(order: &Arc<SyncMutex<Vec<usize>>>, id: usize) -> Box<dyn ErasedFactory> {
    let order = Arc::clone(order);
    let make = Make::new(id, PLAIN, &Log::default());
    Box::new(Maker(move || {
        order.lock().push(id);
        ready(Ok(boxed(Fake::new(make.make(), BatchMethods::FLUSH)))).boxed()
    }))
}

/// A fake over a probe of `make`, with the methods of its definition in
/// [`Erased`].
fn fake(make: &Make) -> Box<dyn ErasedBatch> {
    // Do not derive the methods from `Erased::has`. The model reads `has`,
    // so the fake must not share it.
    let ends = match make.def {
        0 => BatchMethods::ABORT | BatchMethods::POST_FLUSH,
        1 => BatchMethods::POST_FLUSH,
        _ => BatchMethods::ABORT,
    };
    boxed(Fake::new(
        make.make(),
        BatchMethods::FLUSH | ends | scripted(make.script),
    ))
}

/// The methods that `script` gives a fake object: `pre_flush` when its
/// objects have a pre-flush, and `size` when its limit is a `max_size`.
pub(super) fn scripted(script: Script) -> BatchMethods {
    let pre_flush = if script.pre_flushes {
        BatchMethods::PRE_FLUSH
    } else {
        BatchMethods::default()
    };
    if script.max_size.is_some() {
        pre_flush | BatchMethods::SIZE
    } else {
        pre_flush
    }
}

/// The `max_size` and the `max_messages` of a definition of `script`.
pub(super) fn limits(script: Script) -> (Option<usize>, Option<usize>) {
    let get = |limit: Option<NonZeroUsize>| limit.map(NonZeroUsize::get);
    (get(script.max_size), get(script.max_messages))
}

/// The fake as a client object.
fn boxed<T: Merge + Measure>(fake: Fake<T>) -> Box<dyn ErasedBatch> {
    Box::new(fake)
}

fn gone() -> ErasedBatchError {
    ErasedBatchError::Method {
        category: ErasedCategory::Transient,
        source: Box::new(Gone),
    }
}

/// The error of a client method, with the category that a binding gives it.
/// A client error is never `Terminal`.
pub(super) fn method<E: ClassifyError + Error + Send + Sync + 'static>(
    error: E,
) -> ErasedBatchError {
    let category = match error.classify_error() {
        ErrorCategory::Permanent => ErasedCategory::Permanent,
        ErrorCategory::Transient | ErrorCategory::Terminal => ErasedCategory::Transient,
    };
    ErasedBatchError::Method {
        category,
        source: Box::new(error),
    }
}
