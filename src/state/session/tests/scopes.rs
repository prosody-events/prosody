//! A state handle works only in its scope.

use crate::batch::{AttemptError, attempt, end_run, run_call};
use crate::codec::{JsonCodec, JsonCodecError};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::run::RunIds;
use crate::consumer::middleware::tests::test_support::{MockEventContext, committed_value, paused};
use crate::consumer::middleware::{next_attempt, next_call};
use crate::loader::MemoryLoader;
use crate::state::descriptor::tests::{TestSession, test_session_parts};
use crate::state::descriptor::{CellStateError, Registered, ValueHandle, value_state};
use crate::state::marker::LaterIds;
use crate::state::memory::MemoryCellStore;
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{LifecycleAccess, StageResult};
use crate::state::tests::support::promote_fully;
use crate::state::{CollectionId, StateAccessError, StateKey, StateName, StateType};
use color_eyre::eyre::{Report, Result, bail, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

/// One value collection for each handle. A trace makes at most eight handles.
const NAMES: [&str; 8] = ["h0", "h1", "h2", "h3", "h4", "h5", "h6", "h7"];

type Ctx = MockEventContext<Value, TestSession>;
type Handle = ValueHandle<TestSession, JsonCodec>;

/// A point of the timeline where the trace uses handles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Point {
    /// The start of attempt `a`, before its first call.
    Start(usize),
    /// Inside call `k` of attempt `a`.
    InCall(usize, usize),
    /// After call `k` of attempt `a` returned, before the state closes.
    AfterReturn(usize, usize),
    /// After the end of the last attempt closed the state.
    AfterClose,
    /// After the end of the event.
    AfterEnd,
}

/// Where a handle came from.
#[derive(Clone, Copy, Debug)]
enum Origin {
    /// The handler's context in call `k` of attempt `a`.
    Call(usize, usize),
    /// The middleware context of attempt `a`.
    Middleware(usize),
}

/// The result of one handle operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Done,
    Closed,
    Terminated,
}

/// One use of a handle: a write or a read, at a point.
#[derive(Clone, Copy, Debug)]
struct Op {
    point: u8,
    handle: u8,
    write: bool,
}

/// The attempts of one event and the handle uses along them.
#[derive(Clone, Debug)]
struct ScopeTrace {
    /// The attempts that fail. Each entry says whether the attempt reached
    /// the handler, whose one call then fails.
    failed: Vec<bool>,
    /// The calls of the last attempt, which succeeds. Two or more make a run.
    calls: u8,
    ops: Vec<Op>,
}

/// The handles of a trace and the model of the values that settle.
struct Model<'a> {
    trace: &'a ScopeTrace,
    points: Vec<Point>,
    handles: Vec<(Origin, Handle)>,
    /// The point of the last admitted write of the last attempt, for each
    /// collection.
    settled: [Option<usize>; 8],
}

impl Arbitrary for Op {
    fn arbitrary(g: &mut Gen) -> Self {
        Self {
            point: u8::arbitrary(g),
            handle: u8::arbitrary(g),
            write: bool::arbitrary(g),
        }
    }
}

impl Arbitrary for ScopeTrace {
    fn arbitrary(g: &mut Gen) -> Self {
        Self {
            failed: (0..u8::arbitrary(g) % 3)
                .map(|_| bool::arbitrary(g))
                .collect(),
            calls: u8::arbitrary(g) % 3 + 1,
            ops: (0..usize::arbitrary(g) % 24)
                .map(|_| Op::arbitrary(g))
                .collect(),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let parts = (self.ops.clone(), self.failed.clone(), self.calls);
        Box::new(
            parts
                .shrink()
                .filter(|&(_, _, calls)| calls >= 1)
                .map(|(ops, failed, calls)| Self { failed, calls, ops }),
        )
    }
}

impl ScopeTrace {
    /// The index of the last attempt.
    fn last(&self) -> usize {
        self.failed.len()
    }

    /// The points of the trace, in time order.
    fn points(&self) -> Vec<Point> {
        let mut points = Vec::new();
        for (a, &called) in self.failed.iter().enumerate() {
            points.push(Point::Start(a));
            if called {
                points.extend([Point::InCall(a, 0), Point::AfterReturn(a, 0)]);
            }
        }
        let last = self.last();
        points.push(Point::Start(last));
        for k in 0..usize::from(self.calls) {
            points.push(Point::InCall(last, k));
            if self.calls > 1 {
                points.push(Point::AfterReturn(last, k));
            }
        }
        points.extend([Point::AfterClose, Point::AfterEnd]);
        points
    }

    /// The oracle: what a use of a handle from `origin` gives at `point`.
    fn expected(&self, origin: Origin, point: Point, write: bool) -> Outcome {
        match (origin, point) {
            (Origin::Call(a, k), Point::InCall(b, j)) if (a, k) == (b, j) => Outcome::Done,
            (
                Origin::Middleware(a),
                Point::Start(b) | Point::InCall(b, _) | Point::AfterReturn(b, _),
            ) if a == b => Outcome::Done,
            (Origin::Middleware(a), Point::AfterClose) if a == self.last() => {
                if write {
                    Outcome::Closed
                } else {
                    Outcome::Done
                }
            }
            _ => Outcome::Terminated,
        }
    }
}

impl<'a> Model<'a> {
    fn new(trace: &'a ScopeTrace) -> Self {
        Self {
            trace,
            points: trace.points(),
            handles: Vec::with_capacity(NAMES.len()),
            settled: [None; 8],
        }
    }

    /// Binds a handle of `origin` from `context`, on the next free
    /// collection.
    fn mint<C: EventContext<State = TestSession>>(
        &mut self,
        origin: Origin,
        context: &C,
    ) -> Result<()> {
        let name = NAMES[self.handles.len()];
        let handle = context.state(Registered::new(value_state::<JsonCodec>(name)))?;
        self.handles.push((origin, handle));
        Ok(())
    }

    /// Runs the ops of `point`, and checks each result against the oracle.
    async fn at(&mut self, point: Point) -> Result<()> {
        let Some(index) = self.points.iter().position(|&p| p == point) else {
            bail!("{point:?} is not a point of the trace");
        };
        let count = self.points.len();
        let ops = self.trace.ops.iter();
        for op in ops.filter(|op| usize::from(op.point) % count == index) {
            if self.handles.is_empty() {
                continue;
            }
            let slot = usize::from(op.handle) % self.handles.len();
            let (origin, handle) = &self.handles[slot];
            let got = if op.write {
                outcome(handle.set(json!(index)).await)?
            } else {
                outcome(handle.get().await.map(drop))?
            };
            let want = self.trace.expected(*origin, point, op.write);
            ensure!(
                got == want,
                "at {point:?}, a {} of the handle from {origin:?} gave {got:?}, expected {want:?}",
                if op.write { "write" } else { "read" },
            );
            let last = self.trace.last();
            let settles = matches!(
                point,
                Point::Start(a) | Point::InCall(a, _) | Point::AfterReturn(a, _) if a == last
            );
            if op.write && got == Outcome::Done && settles {
                self.settled[slot] = Some(index);
            }
        }
        Ok(())
    }

    /// One handler call of attempt `a`: mints the call's handle and runs the
    /// ops inside the call. `Err(None)` is the failure that the trace asks
    /// for.
    async fn call<C: EventContext<State = TestSession>>(
        &mut self,
        (a, k): (usize, usize),
        context: &C,
        fails: bool,
    ) -> Result<(), Option<Report>> {
        self.mint(Origin::Call(a, k), context).map_err(Some)?;
        self.at(Point::InCall(a, k)).await.map_err(Some)?;
        if fails { Err(None) } else { Ok(()) }
    }

    /// Checks the committed value of each collection against the model.
    async fn check_settled(&self, cells: &MemoryCellStore, key: &StateKey) -> Result<()> {
        for (name, settled) in NAMES.iter().zip(self.settled) {
            let id = CollectionId::new(
                key.clone(),
                StateType::Application,
                StateName::try_new(name)?,
            );
            let got = committed_value(cells, &id).await?;
            let want = settled
                .map(|index| serde_json::to_vec(&json!(index)))
                .transpose()?;
            ensure!(
                got.as_deref() == want.as_deref(),
                "{name} settled {got:?}, expected {want:?}"
            );
        }
        Ok(())
    }
}

/// A handle from the handler's context works only during its call. A handle
/// from a middleware's context works until the state closes, and then only
/// reads. A handle of an earlier attempt, or after the end of the event,
/// fails `Terminated`. A refused write leaves no trace in durable state.
#[test]
fn prop_handles_work_only_in_their_scope() {
    QuickCheck::new().quickcheck(
        (|trace: ScopeTrace| match paused(check(&trace)) {
            Ok(()) => TestResult::passed(),
            Err(error) => TestResult::error(format!("{error:?}")),
        }) as fn(ScopeTrace) -> TestResult,
    );
}

/// Runs `trace` through the leaf, the resets, and the end of the event.
async fn check(trace: &ScopeTrace) -> Result<()> {
    let mut registry = CollectionDefRegistry::default();
    for name in NAMES {
        registry.register(&value_state::<JsonCodec>(name), CollectionDef::new(None))?;
    }
    let key = StateKey::new(Uuid::new_v4(), Arc::from("user-1"));
    let (session, cells) = test_session_parts(MemoryLoader::new(), registry, key.clone());
    let mut context: Ctx = MockEventContext::new().with_session(session);
    let mut model = Model::new(trace);

    for (a, &called) in trace.failed.iter().enumerate() {
        model.mint(Origin::Middleware(a), &context)?;
        model.at(Point::Start(a)).await?;
        if called {
            let calling = &mut model;
            let result = attempt(
                &(),
                &(),
                Duration::ZERO,
                false,
                context.clone(),
                |holding| async move { calling.call((a, 0), &holding, true).await },
            )
            .await;
            handler_failed(result)?;
            model.at(Point::AfterReturn(a, 0)).await?;
        }
        context = next_attempt(context).await;
    }

    let last = trace.last();
    model.mint(Origin::Middleware(last), &context)?;
    model.at(Point::Start(last)).await?;
    if trace.calls == 1 {
        let calling = &mut model;
        let result = attempt(
            &(),
            &(),
            Duration::ZERO,
            false,
            context.clone(),
            |holding| async move { calling.call((last, 0), &holding, false).await },
        )
        .await;
        ensure!(result.is_ok(), "the last attempt failed");
    } else {
        let session = context.state(Registered::new(LifecycleAccess))?;
        session
            .attempt_view()
            .run_view()
            .open_run(&RunIds::for_test());
        for k in 0..usize::from(trace.calls) {
            if k > 0 {
                next_call(&context).await;
            }
            let calling = &mut model;
            let result = run_call(&(), &(), context.clone(), None, |holding| async move {
                calling.call((last, k), &holding, false).await
            })
            .await;
            ensure!(result.is_ok(), "call {k} of the run failed");
            model.at(Point::AfterReturn(last, k)).await?;
        }
        let ended = end_run::<_, _, _, (), Option<Report>>(
            &(),
            &(),
            Duration::ZERO,
            false,
            context.clone(),
            LaterIds::default(),
            (),
        )
        .await;
        ensure!(ended.is_ok(), "the end of the run failed");
    }
    model.at(Point::AfterClose).await?;

    let session = context.state(Registered::new(LifecycleAccess))?;
    let permit = session.close_state().await;
    let stage = session.take_stage(&permit);
    drop(permit);
    match stage {
        Some(StageResult::Staged(staged)) => promote_fully(staged).await?,
        Some(StageResult::Clean(_)) => {}
        _ => bail!("the last attempt did not stage"),
    }
    session.terminate();
    // A detached commit can reach the slot after its flush and the end of the
    // event.
    ensure!(
        matches!(
            session.inner.prepared.lock().take(),
            Err(StateAccessError::Terminated)
        ),
        "a detached commit could promote state after the event ended"
    );
    model.at(Point::AfterEnd).await?;
    model.check_settled(&cells, &key).await
}

/// Checks that a failed attempt failed in its handler, as the trace asked.
fn handler_failed<O, P, F>(result: Result<O, AttemptError<Option<Report>, P, F>>) -> Result<()> {
    match result {
        Err(AttemptError::Handler(None)) => Ok(()),
        Err(AttemptError::Handler(Some(report))) => Err(report),
        Ok(_) | Err(AttemptError::Phase { .. } | AttemptError::Released { .. }) => {
            bail!("the failed attempt ended another way")
        }
    }
}

/// The outcome of one handle operation.
fn outcome(result: Result<(), CellStateError<JsonCodecError>>) -> Result<Outcome> {
    match result {
        Ok(()) => Ok(Outcome::Done),
        Err(CellStateError::Access(StateAccessError::SessionClosed)) => Ok(Outcome::Closed),
        Err(CellStateError::Access(StateAccessError::Terminated)) => Ok(Outcome::Terminated),
        Err(error) => bail!("a handle operation failed: {error}"),
    }
}
