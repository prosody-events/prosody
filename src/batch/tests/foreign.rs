//! The batch of a language client: a fake client object over a Rust batch,
//! the phase subject over it, and the rules of client definitions, accesses,
//! and object shapes.

use super::hold::PLAIN;
use super::phases::Subject;
use super::{
    Call, Context, Log, Make, OBJECTS, ProbeError, Steps, attempt, commit, context, drain,
};
use crate::batch::foreign::ForeignSet;
use crate::batch::set::{MAX_DEFINITIONS, Register};
use crate::batch::{
    AttemptError, BatchConfigurationError, Factory, Foreign, ForeignDefinition, ForeignError,
    ForeignFactory, ForeignHandle, HoldError, Holding, Layout, Merge, Methods, MissingMethod,
    OpenError, Signal, foreign_handles, foreign_set, register,
};
use crate::consumer::event_context::{DynEventContext, ErasedCategory};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::StageVote;
use crate::test_util::capture_events;
use color_eyre::eyre::{Result, bail, ensure};
use futures::FutureExt;
use futures::future::{BoxFuture, join, pending, ready};
use parking_lot::Mutex as SyncMutex;
use quickcheck::{QuickCheck, TestResult};
use std::any::Any;
use std::array::from_fn;
use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::scope;
use std::time::Duration;
use thiserror::Error;
use tokio::runtime::Builder;
use tokio::select;
use tokio::sync::{Mutex, Notify};
use tokio::task::yield_now;
use tracing::Level;

/// No option keys.
const NO_KEYS: [&str; 0] = [];

/// The option keys that a generated definition draws from.
const KEYS: [&str; 4] = ["linger", "lingerMs", "", "LINGER"];

/// The methods, in the order of the bits of a generated class.
const METHODS: [Methods; 5] = [
    Methods::FLUSH,
    Methods::MERGE,
    Methods::PRE_FLUSH,
    Methods::POST_FLUSH,
    Methods::ABORT,
];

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

/// A definition passes exactly when each key is `linger` and its class, when
/// it has one, has the methods that it needs. The first unknown key fails
/// it. Then a class without `flush` fails it. Then a class of a definition
/// with a linger fails it when the class has no `merge`.
#[test]
fn prop_foreign_definitions() {
    fn property(class: Option<u8>, keys: Vec<u8>, lingers: bool) -> TestResult {
        let keys: Vec<&str> = keys
            .into_iter()
            .map(|key| KEYS[usize::from(key) % KEYS.len()])
            .collect();
        let class = class.map(|bits| bits % (1 << METHODS.len()));
        let methods = class.map(|bits| {
            (0..METHODS.len())
                .filter(|bit| bits & (1 << bit) != 0)
                .fold(Methods::default(), |methods, bit| methods | METHODS[bit])
        });
        let expected = if let Some(key) = keys.iter().find(|key| **key != "linger") {
            Err(BatchConfigurationError::UnknownOption {
                key: (*key).to_owned(),
            })
        } else {
            match class {
                Some(bits) if bits & 1 == 0 => Err(MissingMethod::Flush),
                Some(bits) if lingers && bits & 2 == 0 => Err(MissingMethod::Merge),
                _ => Ok(()),
            }
            .map_err(BatchConfigurationError::Methods)
        };
        let linger = lingers.then_some(Duration::ZERO);
        let made = ForeignDefinition::new(opener(&Arc::default(), 0), methods, keys, linger);
        let made = made.map(drop);
        if made == expected {
            TestResult::passed()
        } else {
            TestResult::error(format!("{made:?}, oracle {expected:?}"))
        }
    }
    QuickCheck::new().quickcheck(property as fn(Option<u8>, Vec<u8>, bool) -> TestResult);
}

/// A subscription takes at most [`MAX_DEFINITIONS`] definitions, and gives
/// their handles in their order.
#[test]
fn foreign_handles_keep_the_order_of_their_definitions() -> Result<()> {
    (0..=MAX_DEFINITIONS + 1).try_for_each(handed)
}

/// An object that lacks a method that its definition needs fails its
/// attempt `Transient` with the shape error, and ends by its abort. One
/// object lacks `flush`. One object of a definition with a linger lacks
/// `merge`. The first such object of the definition logs at error, and each
/// later one at warn.
#[tokio::test]
async fn misshaped_objects_fail_transient_and_alert_once() -> Result<()> {
    let shapes = [
        (None, Methods::ABORT, MissingMethod::Flush),
        (
            Some(Duration::ZERO),
            Methods::FLUSH | Methods::ABORT,
            MissingMethod::Merge,
        ),
    ];
    for (linger, methods, missing) in shapes {
        let log = Log::default();
        let make = Make {
            id: 0,
            steps: PLAIN,
            log: log.clone(),
        };
        let definition = ForeignDefinition::new(opener(&Arc::default(), 0), None, NO_KEYS, linger)?;
        let (handles, tables, _lanes) = register(foreign_set(vec![definition])?, Layout::alone(1))?;
        let (handles, make) = (&foreign_handles(handles), &make);

        for (level, logs) in [(Level::ERROR, 1), (Level::ERROR, 0), (Level::WARN, 1)] {
            let (events, _guard) = capture_events(level);
            let result = attempt(&tables, context(StageVote::Ready), |context| async move {
                let mut make = || Ok(boxed(Fake::new(make.make(), methods)));
                DynEventContext::batch(&context, &handles[0], &mut make).map(drop)
            })
            .await;
            let misshaped = matches!(
                &result,
                Err(error @ AttemptError::Handler(OpenError::Open(ForeignError::Shape(found))))
                    if *found == missing && error.classify_error() == ErrorCategory::Transient
            );
            ensure!(
                misshaped,
                "an object without {missing:?} gave {:?}",
                result.err()
            );
            drain(&log).await;
            let count = events.count("lacks a method");
            ensure!(
                count == logs,
                "{missing:?}: {count} logs at {level}, not {logs}"
            );
        }

        let ended = [Call::Made, Call::Abort, Call::Dropped];
        ensure!(log.calls(0) == ended.repeat(3), "calls {:?}", log.calls(0));
    }
    Ok(())
}

/// A misshaped object that drops on a thread outside the runtime, as on the
/// thread of a language client, still ends by its abort.
#[tokio::test]
async fn a_misshaped_object_aborts_off_the_runtime() -> Result<()> {
    let log = Log::default();
    let make = Make {
        id: 0,
        steps: PLAIN,
        log: log.clone(),
    };
    let definition = ForeignDefinition::new(opener(&Arc::default(), 0), None, NO_KEYS, None)?;
    let (handles, tables, _lanes) = register(foreign_set(vec![definition])?, Layout::alone(1))?;
    let (handles, make) = (&foreign_handles(handles), &make);
    let result = attempt(&tables, context(StageVote::Ready), |context| async move {
        let mut misshaped = || Ok(boxed(Fake::new(make.make(), Methods::ABORT)));
        let access = || DynEventContext::batch(&context, &handles[0], &mut misshaped).map(drop);
        let accessed = scope(|scope| scope.spawn(access).join());
        accessed.unwrap_or(Err(OpenError::Hold(HoldError::Terminated)))
    })
    .await;
    ensure!(result.is_err(), "a misshaped object served its attempt");

    drain(&log).await;
    let ended = [Call::Made, Call::Abort, Call::Dropped];
    ensure!(log.calls(0) == ended, "calls {:?}", log.calls(0));
    Ok(())
}

/// Two concurrent first opens in one attempt each make an object and both
/// get the first one in the slot. The other one ends by its abort, and the
/// attempt flushes only the first one.
#[tokio::test]
async fn concurrent_opens_share_one_object() -> Result<()> {
    let log = Log::default();
    let opened = Arc::new(AtomicUsize::new(0));
    let factory = Maker({
        let log = log.clone();
        move || {
            let make = Make {
                id: opened.fetch_add(1, Ordering::Relaxed),
                steps: PLAIN,
                log: log.clone(),
            };
            async move {
                yield_now().await;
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
    let handles = &foreign_handles(handles);
    let result = attempt(&tables, context(StageVote::Ready), |context| async move {
        let open = || async {
            DynEventContext::batch_async(&context, &handles[0])
                .await
                .map(drop)
        };
        let (first, second) = join(open(), open()).await;
        first.and(second)
    })
    .await
    .map(drop);
    ensure!(result.is_ok(), "an open failed: {:?}", result.err());

    drain(&log).await;
    let flushed = [Call::Made, Call::Flush, Call::Dropped];
    let lost = [Call::Made, Call::Abort, Call::Dropped];
    ensure!(log.calls(0) == flushed, "the winner: {:?}", log.calls(0));
    ensure!(log.calls(1) == lost, "the loser: {:?}", log.calls(1));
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
/// drops, an object that the handler accessed again after the commit aborts,
/// and one that it did not access again does not.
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

/// Registers `count` definitions in one subscription. Checks that more than
/// [`MAX_DEFINITIONS`] fail, and that each handle opens an object of its own
/// definition.
fn handed(count: usize) -> Result<()> {
    let order = Arc::new(SyncMutex::new(Vec::with_capacity(count)));
    let definitions = (0..count)
        .map(|id| ForeignDefinition::new(opener(&order, id), None, NO_KEYS, None))
        .collect::<Result<_, _>>()?;
    let set = foreign_set(definitions);
    if count > MAX_DEFINITIONS {
        let refused =
            matches!(set, Err(BatchConfigurationError::TooMany { count: found }) if found == count);
        ensure!(refused, "{count} definitions passed");
        return Ok(());
    }
    let runtime = Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(async {
        let (handles, tables, _lanes) = register(set?, Layout::alone(1))?;
        let handles = foreign_handles(handles);
        ensure!(handles.len() == count, "{} handles", handles.len());
        let opened = attempt(&tables, context(StageVote::Ready), |context| async move {
            for handle in &handles {
                drop(DynEventContext::batch_async(&context, handle).await?);
            }
            Ok::<_, OpenError<ForeignError>>(())
        })
        .await;
        ensure!(opened.is_ok(), "an access failed");
        Ok(())
    })?;
    let order = order.lock().clone();
    ensure!(order == (0..count).collect::<Vec<_>>(), "opened {order:?}");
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
