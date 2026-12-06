//! The rules of client definitions: their option keys, the methods of
//! their classes and objects, and the order of their handles.

use super::{Fake, NO_KEYS, boxed, opener};
use crate::batch::set::MAX_DEFINITIONS;
use crate::batch::tests::hold::PLAIN;
use crate::batch::tests::{Call, Log, Make, attempt, context, drain};
use crate::batch::{
    AttemptError, BatchConfigurationError, Factory, ForeignDefinition, ForeignError, HoldError,
    Layout, Methods, MissingMethod, OpenError, foreign_handles, foreign_set, register,
};
use crate::consumer::event_context::DynEventContext;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::StageVote;
use crate::test_util::capture_events;
use color_eyre::eyre::{Result, ensure};
use parking_lot::Mutex as SyncMutex;
use quickcheck::{QuickCheck, TestResult};
use std::sync::Arc;
use std::thread::scope;
use std::time::Duration;
use tokio::runtime::Builder;
use tracing::Level;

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

/// A definition passes exactly when each key is `linger` and its class, when
/// it has one, has the methods that it needs. The first unknown key fails
/// it. Then a class without `flush` fails it. Then a class of a definition
/// with a linger fails it when the class has no `merge`. Each case checks
/// every class, with and without a linger. When `unknown` is false, each key
/// is `linger`, so the class checks decide half of the cases.
#[test]
fn prop_foreign_definitions() {
    fn property(keys: Vec<u8>, unknown: bool) -> TestResult {
        let keys: Vec<&str> = keys
            .into_iter()
            .map(|key| KEYS[usize::from(key) % KEYS.len()])
            .filter(|key| unknown || *key == "linger")
            .collect();
        let unknown = keys.iter().find(|key| **key != "linger");
        let classes = (0..1 << METHODS.len()).map(Some).chain([None]);
        for (class, lingers) in classes.flat_map(|class| [(class, false), (class, true)]) {
            let methods = class.map(|bits: u8| {
                (0..METHODS.len())
                    .filter(|bit| bits & (1 << bit) != 0)
                    .fold(Methods::default(), |methods, bit| methods | METHODS[bit])
            });
            let expected = if let Some(key) = unknown {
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
            let made = ForeignDefinition::new(opener(&Arc::default(), 0), methods, &keys, linger);
            let made = made.map(drop);
            if made != expected {
                let case = format!("class {class:?}, linger {lingers}");
                return TestResult::error(format!("{case}: {made:?}, oracle {expected:?}"));
            }
        }
        TestResult::passed()
    }
    QuickCheck::new().quickcheck(property as fn(Vec<u8>, bool) -> TestResult);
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

/// Registers `count` definitions in one subscription. Checks that more than
/// [`MAX_DEFINITIONS`] fail, and that each handle opens one object of its own
/// definition for two accesses.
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
            for handle in handles.iter().flat_map(|handle| [handle, handle]) {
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
