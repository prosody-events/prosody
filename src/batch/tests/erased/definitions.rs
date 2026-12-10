//! The rules of client definitions: their option keys, the methods of
//! their classes and objects, and the order of their handles.

use super::{Fake, NO_KEYS, boxed, definition, opener};
use crate::batch::erased::{BatchMethods, ErasedBatchError, ErasedDefinition};
use crate::batch::set::MAX_DEFINITIONS;
use crate::batch::tests::{Call, Log, Make, PLAIN, attempt, context, drain};
use crate::batch::{
    AttemptError, BatchAccessError, BatchConfigurationError, BatchSettings, Factory, MissingMethod,
    erased_handles, erased_set, register,
};
use crate::consumer::event_context::DynEventContext;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::StageStatus;
use crate::test_util::capture_events;
use color_eyre::eyre::{Result, ensure};
use parking_lot::Mutex as SyncMutex;
use quickcheck::QuickCheck;
use std::sync::Arc;
use std::thread::scope;
use std::time::Duration;
use tracing::Level;

/// The option keys that a generated definition draws from. The first three
/// are the known keys.
const KEYS: [&str; 8] = [
    "max_wait",
    "max_size",
    "max_messages",
    "maxWait",
    "",
    "MAX_SIZE",
    "wait",
    "limit",
];

/// The methods, in the order of the bits of a generated class.
const METHODS: [BatchMethods; 6] = [
    BatchMethods::FLUSH,
    BatchMethods::MERGE,
    BatchMethods::PRE_FLUSH,
    BatchMethods::POST_FLUSH,
    BatchMethods::ABORT,
    BatchMethods::SIZE,
];

/// A definition passes exactly when every rule holds:
/// - Each key is `max_wait`, `max_size`, or `max_messages`.
/// - No limit is zero.
/// - A class has `flush`. It has `merge` when the definition has a `max_wait`,
///   and `size` when the definition has a `max_size`.
///
/// The first failed rule in that order decides the error. Each case checks
/// every class, with and without a `max_wait`. When `unknown` is false, each
/// key is known, so the limit and the class checks decide the cases.
#[test]
fn prop_erased_definitions() {
    fn property(
        keys: Vec<u8>,
        unknown: bool,
        (max_size, max_messages): (Option<u8>, Option<u8>),
    ) -> Result<bool> {
        let known = |key: &&str| KEYS[..3].contains(key);
        let keys: Vec<&str> = keys
            .into_iter()
            .map(|key| KEYS[usize::from(key) % KEYS.len()])
            .filter(|key| unknown || known(key))
            .collect();
        let unknown = keys.iter().find(|key| !known(key));
        let limit = |limit: Option<u8>| limit.map(|limit| usize::from(limit % 4));
        let (max_size, max_messages) = (limit(max_size), limit(max_messages));
        let classes = (0..1 << METHODS.len()).map(Some).chain([None]);
        for (class, grouped) in classes.flat_map(|class| [(class, false), (class, true)]) {
            let methods = class.map(|bits: u8| {
                (0..METHODS.len())
                    .filter(|bit| bits & (1 << bit) != 0)
                    .fold(BatchMethods::default(), |methods, bit| {
                        methods | METHODS[bit]
                    })
            });
            let expected = if let Some(key) = unknown {
                Err(BatchConfigurationError::UnknownOption {
                    key: (*key).to_owned(),
                })
            } else if max_size == Some(0) || max_messages == Some(0) {
                Err(BatchConfigurationError::ZeroLimit)
            } else {
                match class {
                    Some(bits) if bits & 1 == 0 => Err(MissingMethod::Flush),
                    Some(bits) if grouped && bits & 2 == 0 => Err(MissingMethod::Merge),
                    Some(bits) if max_size.is_some() && bits & 32 == 0 => Err(MissingMethod::Size),
                    _ => Ok(()),
                }
                .map_err(BatchConfigurationError::MissingMethod)
            };
            let max_wait = grouped.then_some(Duration::ZERO);
            let opener = opener(&Arc::default(), 0);
            let made = ErasedDefinition::new(
                "rows",
                opener,
                methods,
                &keys,
                max_wait,
                max_size,
                max_messages,
            )
            .map(drop);
            ensure!(
                made == expected,
                "class {class:?}, max_wait {grouped}, limits {max_size:?} {max_messages:?}: \
                 {made:?}, oracle {expected:?}"
            );
        }
        Ok(true)
    }
    QuickCheck::new()
        .quickcheck(property as fn(Vec<u8>, bool, (Option<u8>, Option<u8>)) -> Result<bool>);
}

/// A subscription takes at most [`MAX_DEFINITIONS`] definitions, and gives
/// their handles in their order. Each handle makes one object of its own
/// definition for two accesses.
#[tokio::test]
async fn erased_handles_keep_the_order_of_their_definitions() -> Result<()> {
    for count in 0..=MAX_DEFINITIONS + 1 {
        let order = Arc::new(SyncMutex::new(Vec::with_capacity(count)));
        let definitions = (0..count)
            .map(|id| definition(opener(&order, id)))
            .collect::<Result<_, _>>()?;
        let set = erased_set(definitions);
        if count > MAX_DEFINITIONS {
            let refused = Err(BatchConfigurationError::TooManyDefinitions { count });
            ensure!(set.map(drop) == refused, "{count} definitions passed");
            continue;
        }
        let (handles, tables, _mergers) = register(set?, BatchSettings::without_groups(1))?;
        let handles = erased_handles(handles);
        ensure!(handles.len() == count, "{} handles", handles.len());
        let accessed = attempt(&tables, context(StageStatus::Ready), |context| async move {
            for handle in handles.iter().flat_map(|handle| [handle, handle]) {
                DynEventContext::batch_async(&context, handle, &mut |_| ()).await?;
            }
            Ok::<_, ErasedBatchError>(())
        })
        .await;
        ensure!(accessed.is_ok(), "an access failed");
        let order = order.lock().clone();
        ensure!(order == (0..count).collect::<Vec<_>>(), "made {order:?}");
    }
    Ok(())
}

/// An object that lacks a needed method fails its attempt `Transient` with the
/// shape error. The object then aborts. One object lacks `flush`. One object
/// of a definition with a `max_wait` lacks `merge`. One object of a definition
/// with a `max_size` lacks `size`. The first such object of the definition
/// logs at error, and each later one at warn.
#[tokio::test]
async fn misshaped_objects_fail_transient_and_alert_once() -> Result<()> {
    let both = BatchMethods::FLUSH | BatchMethods::ABORT;
    let shapes = [
        (None, None, BatchMethods::ABORT, MissingMethod::Flush),
        (Some(Duration::ZERO), None, both, MissingMethod::Merge),
        (None, Some(1), both, MissingMethod::Size),
    ];
    for (max_wait, max_size, methods, missing) in shapes {
        let log = Log::default();
        let make = Make::new(0, PLAIN, &log);
        let opener = opener(&Arc::default(), 0);
        let definition =
            ErasedDefinition::new("rows", opener, None, NO_KEYS, max_wait, max_size, None)?;
        let settings = BatchSettings {
            capacity: 2,
            ..BatchSettings::without_groups(1)
        };
        let (handles, tables, _mergers) = register(erased_set(vec![definition])?, settings)?;
        let (handles, make) = (&erased_handles(handles), &make);

        for (level, logs) in [(Level::ERROR, 1), (Level::ERROR, 0), (Level::WARN, 1)] {
            let (events, _guard) = capture_events(level);
            let result = attempt(&tables, context(StageStatus::Ready), |context| async move {
                let mut make = || Ok(boxed(Fake::new(make.make(), methods)));
                DynEventContext::batch(&context, &handles[0], &mut make, &mut |_| ())
            })
            .await;
            let misshaped = matches!(
                &result,
                Err(error @ AttemptError::Handler(ErasedBatchError::MissingMethod(found)))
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
    let make = Make::new(0, PLAIN, &log);
    let opener = opener(&Arc::default(), 0);
    let definition = definition(opener)?;
    let (handles, tables, _mergers) = register(
        erased_set(vec![definition])?,
        BatchSettings::without_groups(1),
    )?;
    let (handles, make) = (&erased_handles(handles), &make);
    let result = attempt(&tables, context(StageStatus::Ready), |context| async move {
        let mut misshaped = || Ok(boxed(Fake::new(make.make(), BatchMethods::ABORT)));
        let access = || DynEventContext::batch(&context, &handles[0], &mut misshaped, &mut |_| ());
        let accessed = scope(|scope| scope.spawn(access).join());
        accessed.unwrap_or(Err(ErasedBatchError::Access(BatchAccessError::Terminated)))
    })
    .await;
    ensure!(result.is_err(), "a misshaped object served its attempt");

    drain(&log).await;
    let ended = [Call::Made, Call::Abort, Call::Dropped];
    ensure!(log.calls(0) == ended, "calls {:?}", log.calls(0));
    Ok(())
}
