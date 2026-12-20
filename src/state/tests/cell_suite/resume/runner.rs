//! Backend-generic runners for decided-stage recovery.

use super::*;

/// Interrupted promotion, then an interrupted recovery, then a finished
/// recovery equals the model of an uninterrupted promote.
///
/// Each `make_store` call models a new owner over the same durable state.
/// Every store must wrap a [`FailingCellStore`] on the handle it receives.
/// A finished stage stays unchanged, a clean run reads nothing, and
/// admission afterwards keeps the committed state.
pub(crate) async fn run_resume_equivalence<S, F, P>(
    make_store: F,
    case: ResumeCase,
    probe: &P,
) -> Result<bool>
where
    S: CellStore,
    F: Fn(&PoisonHandle) -> Result<S>,
    P: ShapeProbe,
{
    let handle = PoisonHandle::default();
    let store = make_store(&handle)?;
    let fixture = DecidedFixture::seed(&store, &case).await?;
    fixture.interrupt(&store, &handle, case.first).await?;

    // A new owner recovers, and a second crash stops the recovery. Each
    // collection that the first promote did not finish is pending.
    let store = make_store(&handle)?;
    let stage = fixture.inspect(&store).await?;
    arm_cuts(&handle, fixture.refs(), case.again);
    let interrupted = stage.finish(&store).await.is_err();
    let pending = case.first.iter().filter(|cut| !matches!(cut, Cut::End));
    let taken = 2 - disarm_cuts(&handle);
    ensure!(
        taken == pending.count() && interrupted == (taken > 0),
        "recovery did not promote exactly the unfinished collections"
    );

    let store = make_store(&handle)?;
    fixture.inspect(&store).await?.finish(&store).await?;
    fixture.check(&store, probe).await?;

    let counted = CountingCellStore::new(store.clone());
    fixture.inspect(&counted).await?.finish(&counted).await?;
    ensure!(counted.durable_writes() == 0, "a finished stage changed");
    counted.reset();
    fixture
        .inspect_clean(&counted)
        .await?
        .finish(&counted)
        .await?;
    ensure!(
        counted.durable_reads() + counted.marker_reads() + counted.durable_writes() == 0,
        "a clean run used the store"
    );

    let dedup = MemoryDeduplicationStore::default();
    ensure!(admit_registered(&store, &dedup, fixture.refs()).await? == Admission::Fresh);
    fixture.check(&store, probe).await?;

    // A later stage over a finished collection is residue that admission
    // owns. Recovery still finds the decided stage finished.
    fixture.seed_fault(&store, Fault::Conflict(0)).await?;
    let counted = CountingCellStore::new(store.clone());
    fixture.inspect(&counted).await?.finish(&counted).await?;
    ensure!(
        counted.durable_writes() == 0,
        "a later stage reopened a finished stage"
    );
    Ok(true)
}

/// Recovery stops on state that contradicts the decision and changes
/// nothing. The other collection can be at any cut of its first promote.
pub(crate) async fn run_resume_stops<S, F>(
    make_store: F,
    case: ResumeCase,
    fault: Fault,
) -> Result<bool>
where
    S: CellStore,
    F: Fn(&PoisonHandle) -> Result<S>,
{
    let handle = PoisonHandle::default();
    let store = make_store(&handle)?;
    let fixture = DecidedFixture::seed(&store, &case).await?;
    let mut cuts = case.first;
    cuts[fault.target()] = Cut::Start;
    fixture.interrupt(&store, &handle, cuts).await?;
    let (collection, expected) = fixture.seed_fault(&store, fault).await?;

    let counted = CountingCellStore::new(make_store(&handle)?);
    match fixture.inspect(&counted).await {
        Err(ResumeError::Stopped {
            collection: name,
            stop,
        }) => {
            ensure!(name == collection, "recovery stopped the wrong collection");
            ensure!(
                stop == expected,
                "recovery reported {stop:?}, not {expected:?}"
            );
        }
        Err(ResumeError::Store(error)) => return Err(eyre!("store failed: {error}")),
        Ok(_) => return Err(eyre!("recovery accepted {fault:?}")),
    }
    ensure!(
        counted.durable_writes() == 0,
        "a stopped recovery changed state"
    );
    Ok(true)
}
