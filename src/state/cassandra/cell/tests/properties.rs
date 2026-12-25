use super::*;
use crate::cassandra::encoding::encode;
use crate::state::EventRef;
use crate::state::cassandra::cell::TABLE_KEYED_STATE_CELL;
use crate::state::cell::Values;
use crate::state::marker::{MarkerRow, encode_committed_payload};
use crate::state::store::CellRead;
use crate::state::tests::support::{evidence, listed, run_admit_soundness};
use color_eyre::eyre::ensure;
use std::time::{SystemTime, UNIX_EPOCH};

/// Proves recovery parity for the production Cassandra cache.
///
/// Each simulated crash creates a new cache over the same durable rows.
#[test]
fn prop_cassandra_cell_crash_equivalence() {
    async fn run(trace: Trace) -> Result<bool> {
        let fx = fixture().await?;
        let dedup = MemoryDeduplicationStore::default();
        // Each `make` is a crash: a cold fjall cache over the same durable
        // Cassandra rows, with the runner's lower fault seam between them.
        // `cold_cache` clears the shared `cassandra_crash` keyspace, which
        // costs no keyspace-creation fsync. Distinct v4 segments per iteration
        // keep the shared keyspace disjoint.
        let make = |handle: &PoisonHandle| -> Result<FaultyBottom> {
            let cache = test_db::cold_cache("cassandra_crash")?;
            Ok(Cached::new(
                cache,
                FailingCellStore::with_handle(fx.bottom_store(), handle.clone()),
            ))
        };
        let probe = CassandraShapeProbe {
            session: fx.cassandra.clone(),
        };
        run_crash_equivalence_trace(make, dedup.clone(), trace, &probe).await
    }

    init_test_logging();
    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(ModelProperty(|trace| TEST_RUNTIME.block_on(run(trace))));
}

/// Posture-parity test over the bare live store: a blind `write_resolved`
/// leaves an unsettled clears-FREE marker unsettled.
#[test]
fn cassandra_blind_write_leaves_clears_free_marker() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let fx = fixture().await?;
        let store = fx.bottom_store();
        let probe = CassandraShapeProbe {
            session: fx.cassandra.clone(),
        };
        run_blind_write_leaves_clears_free_marker(store, &probe).await
    })
}

/// Apply idempotence over the bare live store: any generated interleaving of
/// marker resolution, verdict-matching settle re-applies, and per-cell
/// reads over one staged set with durable section clears converges to
/// the verdict state — no marker, no provisional residue, exact row shape.
#[test]
fn prop_cassandra_apply_idempotence() {
    async fn run(input: ApplyTrace) -> Result<bool> {
        let fx = fixture().await?;
        let probe = CassandraShapeProbe {
            session: fx.cassandra.clone(),
        };
        run_apply_idempotence(fx.bottom_store(), input, &probe).await
    }

    init_test_logging();
    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(ModelProperty(|input| TEST_RUNTIME.block_on(run(input))));
}

/// Implicit-overwrite soundness over `Cached<CassandraStore>`: each overwrite
/// resolves prior residue through admission before the next stage.
#[test]
fn prop_cassandra_cell_implicit_overwrite() {
    async fn run(trace: OverwriteTrace) -> Result<bool> {
        let fx = fixture().await?;
        let dedup = MemoryDeduplicationStore::default();
        // Each op reads its committed base through a fresh COLD store, so
        // `make` clears the shared `cassandra_overwrite` keyspace (no
        // keyspace-creation fsync); distinct v4 segments per iteration keep it
        // disjoint.
        let make = || -> Result<Bottom> {
            let cache = test_db::cold_cache("cassandra_overwrite")?;
            Ok(Cached::new(cache, fx.bottom_store()))
        };
        run_overwrite_trace(make, dedup.clone(), trace).await
    }

    init_test_logging();
    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(ModelProperty(|trace| TEST_RUNTIME.block_on(run(trace))));
}

/// A single `Cached<CassandraStore>` over the shared `cassandra_overlay`
/// fjall keyspace (warm-reuse; distinct v4 segments keep iterations
/// disjoint).
fn assembly(fx: &Fixture) -> Result<Bottom> {
    Ok(Cached::new(
        test_db::cache("cassandra_overlay")?,
        fx.bottom_store(),
    ))
}

/// Checks `Overlay<Cached<CassandraStore>>` against the sorted-map oracle.
/// The trace mixes point reads, range scans, dirty writes, and committed
/// writes. Scans vary bounds, direction, and early stops.
#[test]
fn prop_cassandra_overlay_view() {
    async fn run(trace: OverlayTrace) -> Result<bool> {
        let fx = fixture().await?;
        // Box the future: the assembly + trace exceed clippy's large-future
        // threshold on the stack.
        Box::pin(run_overlay_trace(assembly(fx)?, trace)).await
    }

    init_test_logging();
    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(ModelProperty(|trace| TEST_RUNTIME.block_on(run(trace))));
}

/// Both Cassandra scan projections match the committed model across bounds and
/// section clears.
#[test]
fn prop_cassandra_bottom_scan() {
    async fn run(trace: ScanTrace) -> Result<bool> {
        let fx = fixture().await?;
        let probe = CassandraShapeProbe {
            session: fx.cassandra.clone(),
        };
        Box::pin(run_bottom_scan_trace(fx.bottom_store(), trace, &probe)).await
    }

    init_test_logging();
    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(ModelProperty(|trace| TEST_RUNTIME.block_on(run(trace))));
}

/// `TTL(data)` surfacing for the co-expiry stamp (no cluster needed — pure
/// boundary cases). A NULL means the cell has no TTL → never expires (`None`).
/// A present value is the whole remaining seconds and must round-trip —
/// crucially `0` (sub-second remaining) maps to an *immediate* expiry, never
/// `None`, or a fjall entry would outlive a durable row that dies within the
/// second.
#[test]
fn ttl_seconds_surfacing_distinguishes_no_ttl_from_sub_second() {
    use super::ttl_seconds_to_duration;
    use crate::timers::duration::CompactDuration;

    assert_eq!(ttl_seconds_to_duration(None), None, "NULL ⇒ no TTL (never)");
    assert_eq!(
        ttl_seconds_to_duration(Some(0_i32)),
        Some(CompactDuration::new(0)),
        "0 ⇒ sub-second remaining, an immediate expiry — never None"
    );
    assert_eq!(
        ttl_seconds_to_duration(Some(42_i32)),
        Some(CompactDuration::new(42))
    );
    assert_eq!(
        ttl_seconds_to_duration(Some(-1_i32)),
        Some(CompactDuration::new(0)),
        "a defensive negative also stamps an immediate expiry, not never"
    );
}

#[test]
fn prop_cassandra_admit_soundness() {
    fn property((value, committed): (u8, bool)) -> Result<bool> {
        TEST_RUNTIME.block_on(async {
            let fx = fixture().await?;
            let dedup = MemoryDeduplicationStore::new();
            let store = fx.bottom_store();
            let c = collection("corrupt-admission")?;
            let id = c.id();
            let corrupt = format!(
                "INSERT INTO {TEST_KEYSPACE}.{TABLE_KEYED_STATE_CELL} (segment_id, key, \
                 state_type, name, kind, section, coordinate, version) VALUES (?, ?, ?, ?, 1, 0, \
                 0x02, 99)"
            );
            fx.cassandra
                .session()
                .query_unpaged(
                    corrupt,
                    (
                        id.state_key().segment_id,
                        id.state_key().key.as_ref(),
                        id.state_type(),
                        id.name().as_str(),
                    ),
                )
                .await?;
            ensure!(store.marker_state(id).await.is_err());
            ensure!(
                admit_collection(&store, &dedup, &c).await?,
                "corrupt marker blocked admission"
            );
            run_admit_soundness(store, dedup, value, committed).await
        })
    }
    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(ModelProperty(property));
}

/// Commit evidence that becomes visible after admission restored its stage
/// cannot retire the source of the event.
///
/// The late write carries the timestamp of the promote that the earlier owner
/// sent, as a write does that reaches a replica late. Only a test that plays
/// that owner can set a timestamp. The last write wins, so the evidence
/// write of this admission hides it. The evidence of an `earlier` event stays.
#[tokio::test]
async fn late_evidence_loses_to_a_restore() -> Result<()> {
    init_test_logging();
    for earlier in [false, true] {
        late_evidence(earlier).await?;
    }
    Ok(())
}

async fn late_evidence(earlier: bool) -> Result<()> {
    let fx = fixture().await?;
    let store = fx.bottom_store();
    let dedup = MemoryDeduplicationStore::new();
    let c = collection("late-evidence")?;
    let dedup_id = Uuid::new_v4();
    let event = EventRef::Message { dedup_id };
    let writes = [(
        value_cell(),
        ProvisionalWrite::new(Some(bytes(2)), Committed::new(Some(bytes(1))), event),
    )];
    let touched: Arc<[_]> = [(c.id().state_type(), c.id().name().clone())].into();
    let old = EventRef::Message {
        dedup_id: Uuid::new_v4(),
    };
    if earlier {
        let marker = EventMarker::frozen(old, &[], Vec::new(), &evidence(touched.clone(), None));
        store.commit_provisional(&c, &marker, &[]).await?;
    }
    let evidence = evidence(touched, Some(dedup_id));
    let marker = EventMarker::frozen(event, &writes, Vec::new(), &evidence);
    store
        .write_provisional(&c, listed(&marker, &writes)?)
        .await?;
    let sent = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros();

    ensure!(admit_collection(&store, &dedup, &c).await?);
    let blob = encode(&encode_committed_payload(&marker)?)?;
    let mut statement = fx.queries.cells.marker_write.clone();
    statement.set_timestamp(Some(i64::try_from(sent)?));
    let row = MarkerWriteRow {
        ttl: 3_600,
        payload: blob.as_ref(),
        encoding: blob.encoding(),
        event,
        run: marker.run(),
        addr: CellAddr::marker(Pk::of(c.id()), MarkerRow::Committed),
    };
    fx.cassandra
        .session()
        .execute_unpaged(&statement, row)
        .await?;

    ensure!(admit_collection(&store, &dedup, &c).await?);
    ensure!(
        !dedup.exists(dedup_id).await?,
        "late evidence retired the message of a restored stage"
    );
    let kept = store.marker_state(c.id()).await?.committed;
    ensure!(
        kept.map(|kept| kept.event) == earlier.then_some(old),
        "the restore kept the wrong evidence"
    );
    let (value, _) = CellRead::<Values>::read(&store, c.id(), value_cell().as_ref()).await?;
    ensure!(value.get() == Some(&bytes(1)), "the restore lost its value");
    Ok(())
}
