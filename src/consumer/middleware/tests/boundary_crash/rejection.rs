//! A rejected stage restores state before the source commits. A rejected
//! promote repeats until it succeeds or shutdown stops it.

use super::*;
use tokio::join;
use tokio::runtime::Builder;
use tokio::time::sleep;

/// The paused time after which mode 3 stops a promote that never heals. It
/// exceeds three retry delays, so modes 1 and 2 finish before it.
const STOP_AFTER: Duration = Duration::from_secs(10);

/// Fails every proof removal. A failed removal must not change the settled
/// outcome.
#[derive(Clone)]
struct RejectedUnmark;

impl AdmissionChecks for RejectedUnmark {
    type Error = TestError;

    fn contains(&self, _key: &crate::Key) -> impl Future<Output = Result<bool, Self::Error>> {
        ready(Ok(false))
    }

    fn mark(&self, _key: &crate::Key) -> impl Future<Output = Result<(), Self::Error>> {
        ready(Ok(()))
    }

    fn unmark(&self, _key: &crate::Key) -> impl Future<Output = Result<(), Self::Error>> {
        ready(Err(TestError(ErrorCategory::Transient, "unmark")))
    }
}

/// After admission, the event is committed with its dedup id, or it is not
/// committed and has no dedup id.
async fn check_outcome(
    raw: &MemoryCellStore,
    dedup: &MemoryDeduplicationStore,
    key: &StateKey,
    id: Uuid,
    names: &[StateName],
    committed: bool,
) -> Result<()> {
    use crate::state::tests::cell_suite::value_cell;

    ensure!(
        dedup.exists(id).await? == committed,
        "the dedup record does not match the outcome"
    );
    for name in names {
        let collection = CollectionId::new(key.clone(), StateType::Application, name.clone());
        ensure!(raw.marker_state(&collection).await?.staged.is_none());
        ensure!(
            CellRead::<Values>::read(raw, &collection, value_cell().as_ref())
                .await?
                .0
                .get()
                .is_some()
                == committed,
            "the committed state does not match the outcome"
        );
    }
    Ok(())
}

/// A rejected stage restores its collections, commits the source, and records
/// no dedup id. A rejected promote repeats until the store accepts it, then
/// commits every collection and records the dedup id. A promote that shutdown
/// stops abandons the source, and admission completes it from the Committed
/// row of its sibling.
///
/// Modes: 0 rejects the stage; 1 rejects the promote of the only collection
/// a few times; 2 does the same beside a healthy sibling; 3 rejects the
/// promote until shutdown, beside a healthy sibling. Each case runs on its
/// own paused runtime, so each one-second retry delay costs nothing.
#[test]
fn prop_boundary_permanent_rejection() {
    async fn run(mode: u8, value: u8) -> Result<bool> {
        use crate::codec::JsonCodec;
        use crate::state::descriptor::value_state;
        use crate::state::tests::cell_suite::{FailingCellStore, Poison};

        let mode = mode % 4;
        let raw = MemoryCellStore::new(MemoryCells::new());
        let cell = FailingCellStore::with_handle(raw.clone(), Arc::default());
        let dedup = MemoryDeduplicationStore::new();
        let mut registry = CollectionDefRegistry::default();
        let names = [StateName::try_new("cart")?, StateName::try_new("sibling")?];
        for name in &names {
            registry.register(
                &value_state::<JsonCodec>(name.as_str()),
                CollectionDef::new(None),
            )?;
        }
        let key = StateKey::new(Uuid::new_v4(), Arc::from("user-1"));
        let manager = test_manager(
            cell.clone(),
            dedup.clone(),
            Arc::new(registry),
            key.segment_id,
            RejectedUnmark,
            MemoryLoader::<Value>::new(),
        );
        let (_stream, timers, shutdown) = setup_timer_manager().await?;
        let (_cancel, cancel) = channel(false);
        let (stop, stopped) = channel(ShutdownPhase::default());
        let id = Uuid::new_v4();
        let scope = manager.session(
            key.key.clone(),
            EventRef::Message { dedup_id: id },
            TerminationWatch::new(stopped, cancel),
        );
        let context = MockEventContext::new().with_session(scope.handle());
        let count = if mode == 1 { 1 } else { 2 };
        for name in &names[..count] {
            context
                .state(Registered::new(value_state::<JsonCodec>(name.as_str())))?
                .set(json!(value))
                .await?;
        }
        let failures = 1 + u32::from(value % 3);
        cell.set_poison(Some(match mode {
            0 => Poison::WriteProvisional(names[0].clone(), ErrorCategory::Permanent),
            3 => Poison::Collection(names[0].clone(), ErrorCategory::Permanent),
            _ => Poison::Limited(
                Box::new(Poison::Collection(
                    names[0].clone(),
                    ErrorCategory::Permanent,
                )),
                failures,
            ),
        }));

        // The stopper bounds every mode. Only mode 3 needs it before settle
        // returns.
        let (guard, committed, aborted) = RecordingGuard::new();
        let partition = context.clone();
        let attempt = async {
            end_attempt(&context).await;
            settle(&ProbeHandler::ok(0), context, guard, Ok(0)).await;
        };
        join!(attempt, async {
            sleep(STOP_AFTER).await;
            partition.request_shutdown();
            stop.send_replace(ShutdownPhase::Cancelling);
        });
        ensure!(committed.load(Ordering::SeqCst) == usize::from(mode != 3));
        ensure!(aborted.load(Ordering::SeqCst) == usize::from(mode == 3));
        if mode != 3 {
            for name in &names[..count] {
                let collection =
                    CollectionId::new(key.clone(), StateType::Application, name.clone());
                ensure!(
                    raw.marker_state(&collection).await?.staged.is_none(),
                    "a settled event retained residue"
                );
            }
        }

        cell.set_poison(None);
        ensure!(
            manager
                .admit(key.key.clone(), &timers, &shutdown.subscribe())
                .await
                == Admission::Fresh
        );
        check_outcome(&raw, &dedup, &key, id, &names[..count], mode != 0).await?;
        shutdown.send_replace(ShutdownPhase::Cancelling);
        Ok(true)
    }
    fn property(mode: u8, value: u8) -> Result<bool> {
        Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(run(mode, value))
    }
    QuickCheck::new().quickcheck(property as fn(u8, u8) -> Result<bool>);
}
