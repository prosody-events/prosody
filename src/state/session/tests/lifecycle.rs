//! The value lifecycle property: session operations across successive
//! events match an independent value model.

use super::{Fixture, Session, TestStore, message, promote_staged, stage_one};
use crate::consumer::middleware::DispatchProof;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::state::cell::Values;
use crate::state::cell_key::Section;
use crate::state::marker::{EventEvidence, EventMarker, LaterIds};
use crate::state::session::StageResult;
use crate::state::session::sealed::StateLifecycle;
use crate::state::tests::cell_suite::value_cell;
use crate::state::tests::support::assert_no_settlement_residue;
use crate::state::{EventRef, StateName, StateType, StoreOutcome};
use crate::test_util::TEST_RUNTIME;
use crate::timers::duration::CompactDuration;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck};

/// Cap on ops per event: enough for commit/rollback/mutate interleavings,
/// small enough that a failing trace stays readable.
const MAX_EVENT_OPS: usize = 4;

/// One event in the Value lifecycle trace: a short op list and a terminal
/// outcome. An empty op list is the skip event.
#[derive(Clone, Debug)]
struct ValueEvent {
    ops: Vec<ValueOp>,
    outcome: Outcome,
}

#[derive(Clone, Copy, Debug)]
enum ValueOp {
    Set(u8),
    Clear,
    /// The section-clear marker leg: buffers a dirty clear of the value's
    /// section, so the stage carries a durable marker with clears — a lone
    /// `ClearSection` produces a clears-only stage with an empty write set.
    ClearSection,
    /// The checkpoint: everything buffered so far becomes
    /// durable immediately and survives every non-commit outcome.
    Commit,
    /// The mid-handler discard: everything buffered since the last `Commit`
    /// (or event start) vanishes; reads revert to the commit floor.
    Rollback,
}

#[derive(Clone, Copy, Debug)]
enum Outcome {
    /// The success path: stage, record, and promote.
    Commit,
    Abort,
    /// The attempt boundary (retry between attempts): the attempt stage stages, and
    /// `reset` restores the stage and discards the buffer.
    Reset,
    /// The handler-error path: the event ends with no attempt stage and no discard.
    /// The buffered write must neither commit nor linger. Only the end of
    /// the scope clears it.
    Failed,
}

impl Arbitrary for ValueOp {
    fn arbitrary(g: &mut Gen) -> Self {
        // Sets weighted up so state actually accumulates between commits.
        match u8::arbitrary(g) % 7 {
            0..=2 => Self::Set(u8::arbitrary(g)),
            3 => Self::Clear,
            4 => Self::ClearSection,
            5 => Self::Commit,
            _ => Self::Rollback,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        match *self {
            Self::Set(b) => Box::new(b.shrink().map(Self::Set)),
            Self::Clear | Self::ClearSection | Self::Commit | Self::Rollback => {
                quickcheck::empty_shrinker()
            }
        }
    }
}

impl Arbitrary for ValueEvent {
    fn arbitrary(g: &mut Gen) -> Self {
        let mut ops: Vec<ValueOp> = Vec::<ValueOp>::arbitrary(g)
            .into_iter()
            .take(MAX_EVENT_OPS)
            .collect();
        // Precondition steering: roughly a quarter of events open with a
        // Rollback on a provably empty buffer (event start), pinning the NoOp
        // arm; the unconditioned draws above place Rollback after Set/Clear for
        // the Applied arm.
        if ops.len() < MAX_EVENT_OPS && u8::arbitrary(g) % 4 == 0 {
            ops.insert(0, ValueOp::Rollback);
        }
        let outcome = match u8::arbitrary(g) % 5 {
            0 => Outcome::Reset,
            1 => Outcome::Abort,
            2 => Outcome::Failed,
            _ => Outcome::Commit,
        };
        Self { ops, outcome }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let outcome = self.outcome;
        Box::new(self.ops.shrink().map(move |ops| Self { ops, outcome }))
    }
}

/// A shrinkable trace of Value events over one key.
#[derive(Clone, Debug)]
struct Trace {
    events: Vec<ValueEvent>,
}

impl Arbitrary for Trace {
    fn arbitrary(g: &mut Gen) -> Self {
        Self {
            events: Vec::<ValueEvent>::arbitrary(g)
                .into_iter()
                .take(40)
                .collect(),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        Box::new(self.events.shrink().map(|events| Self { events }))
    }
}

/// The scratch as of the last checkpoint (`commit()`) this event. It is durable
/// regardless of the event's outcome.
#[derive(Clone)]
enum Floor {
    /// No `commit()` landed this event; a rollback or non-commit outcome falls
    /// through to the pre-event committed value.
    Unset,
    /// The value the last `commit()` made durable.
    Committed(Option<Bytes>),
}

impl Floor {
    /// The durable value this floor tests, or `pre_event` when no `commit()`
    /// landed this event.
    fn resolve(&self, pre_event: Option<Bytes>) -> Option<Bytes> {
        match self {
            Self::Unset => pre_event,
            Self::Committed(value) => value.clone(),
        }
    }
}

/// The per-event projection the property tracks in lockstep with the session:
/// the running read (`scratch`), the last checkpoint snapshot (`floor`), and
/// whether anything is buffered since the last checkpoint or rollback.
struct EventModel {
    scratch: Option<Bytes>,
    floor: Floor,
    buffered: bool,
}

/// The `Applied`/`NoOp` contract of a checkpoint and a rollback: `Applied`
/// iff the buffer held anything since the last of either.
fn expected_outcome(buffered: bool) -> StoreOutcome {
    if buffered {
        StoreOutcome::Applied
    } else {
        StoreOutcome::NoOp
    }
}

/// Applies one op to the session and `model`, returning `false` on a divergence
/// (a wrong `Applied`/`NoOp` outcome, or a session read that no longer tracks
/// the scratch model). `pre_event` is the committed value the event opened on —
/// the rollback fallback when no `commit()` landed this event.
async fn apply_value_op(
    session: &Session,
    name: &StateName,
    op: ValueOp,
    pre_event: Option<Bytes>,
    model: &mut EventModel,
) -> Result<bool> {
    match op {
        ValueOp::Set(byte) => {
            session
                .seed(StateType::Application, name, &value_cell(), Some(&[byte]))
                .await;
            model.scratch = Some(Bytes::copy_from_slice(&[byte]));
            model.buffered = true;
        }
        ValueOp::Clear => {
            session
                .seed(StateType::Application, name, &value_cell(), None)
                .await;
            model.scratch = None;
            model.buffered = true;
        }
        ValueOp::ClearSection => {
            // The value cell lives in section 0, so the dirty clear marker
            // masks it to absent within the event.
            session
                .seed_section_clear(StateType::Application, name, Section::new(0))
                .await;
            model.scratch = None;
            model.buffered = true;
        }
        ValueOp::Commit => {
            let outcome = session.commit(StateType::Application, name).await?;
            if outcome != expected_outcome(model.buffered) {
                return Ok(false);
            }
            model.floor = Floor::Committed(model.scratch.clone());
            model.buffered = false;
        }
        ValueOp::Rollback => {
            let outcome = session.rollback(StateType::Application, name).await;
            if outcome != expected_outcome(model.buffered) {
                return Ok(false);
            }
            // Reads revert to the commit floor, or the pre-event committed
            // value if no commit() landed this event.
            model.scratch = model.floor.resolve(pre_event);
            model.buffered = false;
        }
    }
    // Equivalence after every operation: the session's own overlay read tracks
    // the scratch model, so a missed rollback discard or a lost buffered write
    // surfaces at the op that caused it.
    let read = session
        .get::<Values>(StateType::Application, name, value_cell().as_ref())
        .await?;
    Ok(read == model.scratch)
}

/// Clause of the central property. The attempt stage stores `Clean` if and only if
/// nothing was buffered since the last drain of the event. A `Staged` result
/// holds frozen records that equal the durable event marker of the stage. Both
/// sides freeze through [`EventMarker::frozen`]. The crash-equivalence suite
/// in `state::tests::cell_suite` owns the semantics of survivors.
async fn stage_matches_model(
    fx: &Fixture,
    event: EventRef,
    stage: &StageResult<TestStore, ()>,
    buffered: bool,
) -> Option<&'static str> {
    match stage {
        StageResult::Clean(_) if buffered => {
            Some("the attempt stage stored Clean over a buffered op")
        }
        StageResult::Staged(_) if !buffered => Some("the attempt stage staged a drained buffer"),
        StageResult::Clean(_) => None,
        StageResult::Staged(staged) => {
            let [collection] = staged.collections.as_slice() else {
                return Some("the single-collection trace staged more than one record");
            };
            let expected = EventMarker::frozen(
                event,
                collection.stage.writes(),
                collection.stage.marker().clears().to_vec(),
                &EventEvidence {
                    touched: vec![(StateType::Application, fx.value_id().name().clone())].into(),
                    evidence_ttl: CompactDuration::new(30),
                    dedup: collection.stage.marker().dedup(),
                    run: LaterIds::default(),
                    stage: collection.stage.marker().stage(),
                },
            );
            (fx.cells.unsettled_marker_of(&fx.value_id()).await != Some(expected)).then_some(
                "the stage result's frozen records diverge from the durable event marker",
            )
        }
        StageResult::Rejected(_) | StageResult::Abandoned => {
            Some("the attempt stage failed on a healthy store")
        }
    }
}

/// Stages the event and checks that the attempt stage stores `Clean` only when nothing
/// was buffered, and that the result matches the durable marker
/// ([`stage_matches_model`]). The take empties the slot, so a second take finds
/// nothing. Yields the stage result. A divergence is an error.
async fn checked_stage(
    fx: &Fixture,
    session: &Session,
    event: EventRef,
    buffered: bool,
) -> Result<StageResult<TestStore, ()>> {
    let stage = stage_one(session).await?;
    if let Some(reason) = stage_matches_model(fx, event, &stage, buffered).await {
        bail!("{reason}");
    }
    let permit = session.close_state().await;
    ensure!(
        session.take_stage(&permit).is_none(),
        "the slot kept a stage result after `take_stage`"
    );
    drop(permit);
    Ok(stage)
}

/// Drives the trace through the real session lifecycle. The module doc lists
/// the clauses of the central property.
///
/// - The read of the session equals a plain `Option<Bytes>` model after every
///   operation.
/// - The attempt stage stores `Clean` only when nothing was buffered.
/// - The frozen records of the result match the durable marker.
/// - The slot is empty after `take_stage`.
/// - The overlay and committed projections equal the model after every event.
///
/// An error carries the reason of the divergence. `Ok(())` means the trace
/// upholds the property.
///
/// A mid-event `commit()` snapshots the scratch model as durable. On a commit,
/// the full scratch model wins.
///
/// On every other outcome, the durable state must equal the last checkpoint
/// snapshot. Ops after the checkpoint roll back, and
/// ops that the checkpoint made durable survive. This is the at-least-once
/// contract of `commit()`. A `Rollback` reverts the scratch model to the last
/// checkpoint, or to the pre-event committed value. It must report `Applied`
/// if and only if anything was buffered.
async fn run(trace: Trace) -> Result<()> {
    let fx = Fixture::new()?;
    let mut model: Option<Bytes> = None;
    let key = fx.state_key.key.clone();

    for (index, ev) in trace.events.into_iter().enumerate() {
        let (event, dedup_id) = message(index as u128 + 1);
        // The per-event projection, tracked in lockstep with the session.
        let mut ev_model = EventModel {
            scratch: model.clone(),
            floor: Floor::Unset,
            buffered: false,
        };
        let scope = fx.session(event);
        let session = scope.handle();

        for op in &ev.ops {
            if !apply_value_op(&session, &fx.value_name, *op, model.clone(), &mut ev_model).await? {
                bail!("an op outcome or read diverged from the model");
            }
        }

        match ev.outcome {
            Outcome::Commit => {
                let stage = checked_stage(&fx, &session, event, ev_model.buffered).await?;
                // The driver simulates the marker record of the settle
                // boundary with a direct dedup write after the stage. The
                // session exposes no marker write, because the real one is
                // private to the settlement module.
                fx.dedup.insert(dedup_id).await?;
                if let StageResult::Staged(staged) = stage {
                    promote_staged(&fx, staged).await?;
                }
                // Commit advances the model (last-writer-wins).
                model = ev_model.scratch;
            }
            Outcome::Abort => {
                if let StageResult::Staged(staged) =
                    checked_stage(&fx, &session, event, ev_model.buffered).await?
                {
                    drop(staged);
                    // Admission probes the raw cells. The reads at the end of
                    // the loop would hide a rollback that skipped its store
                    // call.
                    fx.admit_value().await?;
                }
                // Ops after the checkpoint roll back to their `prev`. The
                // stage captured `prev` after the `commit()` was durable.
                // That is the checkpoint snapshot.
                model = ev_model.floor.resolve(model);
            }
            Outcome::Reset => {
                let _ = session.stage_attempt(LaterIds::default()).await;
                // Reset restores the stage. Probe the raw cells before the
                // admission at the end of the loop, which would repair a
                // skipped restore.
                session.reset(DispatchProof::for_test()).await;
                assert_no_settlement_residue(&fx.cells, &fx.value_id()).await?;
                model = ev_model.floor.resolve(model);
            }
            // Handler-error path: no attempt stage, no `reset`. Only the end of
            // the scope clears the buffered write. A `commit()` already
            // wrote its snapshot through, and it must survive.
            Outcome::Failed => {
                model = ev_model.floor.resolve(model);
            }
        }
        // The scope ends after the outcome, as in production. Its end clears
        // the shared dirty store.
        scope.end().await;

        fx.admit_value().await?;

        // The shared dirty store holds no cell of the key after the event.
        ensure!(
            fx.dirty.touched_collections(&key).is_empty(),
            "the shared dirty store kept cells after the event"
        );
        // A fresh overlay read (the dirty short-circuit path) tracks the model:
        // a dirty cell left behind would surface here as an uncommitted read.
        ensure!(
            fx.overlay_value().await? == model,
            "the overlay read diverged from the model"
        );
        // The committed projection still tracks the model.
        ensure!(
            fx.committed(&fx.value_id(), &value_cell()).await? == model,
            "the committed projection diverged from the model"
        );
    }
    Ok(())
}

/// The central settlement property: the Value session lifecycle is sound over
/// random mixed-outcome traces — the module doc lists the clauses.
#[test]
fn prop_value_lifecycle_equivalence() {
    fn prop(trace: Trace) -> Result<()> {
        TEST_RUNTIME.block_on(run(trace))
    }
    QuickCheck::new().quickcheck(prop as fn(Trace) -> Result<()>);
}
