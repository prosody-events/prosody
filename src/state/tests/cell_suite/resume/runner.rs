//! Backend-generic runners for decided-stage recovery.

use super::*;

/// Interrupted promotion, then an interrupted recovery, then a finished
/// recovery equals the model of an uninterrupted promote.
///
/// Each `make_store` call models a new owner over the same durable state.
/// Every store must wrap a [`FailingCellStore`] on the handle it receives.
/// Each recovery reads each listed cell of an unfinished collection once,
/// and promotes only the unfinished collections. A finished stage stays
/// unchanged, a clean run reads nothing, and admission afterwards keeps the
/// committed state.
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
    let counted = CountingCellStore::new(make_store(&handle)?);
    let stage = fixture.inspect(&counted, Intent::Resend).await?;
    arm_cuts(&handle, fixture.refs(), case.again);
    let interrupted = stage.finish(&counted).await.is_err();
    let open = case.first.map(|cut| !matches!(cut, Cut::End));
    let taken = 2 - disarm_cuts(&handle);
    ensure!(
        taken == open.into_iter().filter(|&pending| pending).count() && interrupted == (taken > 0),
        "recovery did not promote exactly the unfinished collections"
    );
    cost(&counted, &fixture, open)?;

    // The last recovery retries only the collections that neither earlier
    // promote finished.
    // The decision and staged cells survive the TTL of the commit evidence.
    let mut counted = CountingCellStore::new(make_store(&handle)?);
    counted.expired = true;
    fixture
        .inspect(&counted, Intent::Resend)
        .await?
        .finish(&counted)
        .await?;
    let again = case.again.map(|cut| !matches!(cut, Cut::End));
    cost(
        &counted,
        &fixture,
        [open[0] && again[0], open[1] && again[1]],
    )?;
    let store = make_store(&handle)?;
    fixture.check(&store, probe).await?;

    let counted = CountingCellStore::new(store.clone());
    fixture
        .inspect(&counted, Intent::Resend)
        .await?
        .finish(&counted)
        .await?;
    cost(&counted, &fixture, [false; 2])?;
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
    fixture
        .inspect(&counted, Intent::Resend)
        .await?
        .finish(&counted)
        .await?;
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
    let mut case = case;
    // Without older evidence these two traces also describe a valid
    // promotion whose commit evidence expired.
    if matches!(fault, Fault::Neither(_) | Fault::Missing(_)) {
        case.old_commit = true;
    }
    let fixture = DecidedFixture::seed(&store, &case).await?;
    let mut cuts = case.first;
    cuts[fault.target()] = Cut::Start;
    fixture.interrupt(&store, &handle, cuts).await?;
    let (collection, expected) = fixture.seed_fault(&store, fault).await?;

    let counted = CountingCellStore::new(make_store(&handle)?);
    match fixture.inspect(&counted, Intent::Resend).await {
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

    // After Kafka removes every output, a later stage can own the key.
    // Only the matching sibling can still need promotion.
    if matches!(fault, Fault::Conflict(_) | Fault::Neither(_)) {
        let target = fault.target();
        let id = fixture.refs()[target].id();
        let before = store.marker_state(id).await?;
        fixture
            .inspect(&counted, Intent::Retire)
            .await?
            .finish(&counted)
            .await?;
        ensure!(
            store.marker_state(id).await? == before,
            "recovery changed an unrelated marker"
        );
        let pending = !matches!(cuts[1 - target], Cut::End);
        ensure!(
            counted.promotions() == usize::from(pending),
            "incorrect promotion count"
        );
    }
    Ok(true)
}

/// Checks what one recovery through `counted` cost. It reads the marker rows
/// of each collection once, and each listed cell of each `open` collection
/// once. It reads nothing else. It promotes each open collection once, and
/// writes nothing to a finished collection.
fn cost<S>(
    counted: &CountingCellStore<S>,
    fixture: &DecidedFixture,
    open: [bool; 2],
) -> Result<()> {
    let cells: usize = (0..2)
        .filter(|&index| open[index])
        .map(|index| fixture.listed(index))
        .sum();
    let promotes = open.into_iter().filter(|&pending| pending).count();
    let markers = counted.marker_reads();
    let other =
        counted.durable_reads() - markers - counted.raw_batch_reads() - counted.raw_point_reads();
    ensure!(
        markers == 2 && other == 0,
        "recovery read {markers} marker rows and {other} other rows, not 2 marker rows"
    );
    let read = counted.provisional_cells();
    ensure!(
        read == cells,
        "recovery read {read} listed cells, not {cells}"
    );
    let writes = counted.durable_writes();
    ensure!(
        writes == promotes,
        "recovery wrote {writes} times, not once for each of {promotes} unfinished collections"
    );
    Ok(())
}
