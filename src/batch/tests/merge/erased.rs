//! The merger probes as the batch objects of a language client, over fake
//! client objects with every method.

use super::script::{Attempt, Case, Key, Kind, Route};
use super::subject::Subject;
use super::{Context, FAILED, GROUP_CAPACITY, MAX_WAIT, fault, in_groups, isolation};
use crate::batch::erased::ErasedSet;
use crate::batch::erased::{BatchMethods, DynBatch, DynFactory, ErasedDefinition, ErasedHandle};
use crate::batch::set::Register;
use crate::batch::tests;
use crate::batch::tests::erased::{Fake, Maker, limits, method, scripted};
use crate::batch::tests::guarded;
use crate::batch::tests::probe::{
    Call, HANDLER, Log, Make, Open, PLAIN, Probe, ProbeError, Script, Step,
};
use crate::batch::{
    AsyncFactory, BatchConfigurationError, BatchSettings, Factory, Mergers, erased_handles,
    erased_set, register,
};
use crate::consumer::event_context::{DynEventContext, EventContext};
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::StageStatus;
use crate::state::session::sealed::StateLifecycle;
use color_eyre::eyre::{Result, ensure};
use futures::FutureExt;
use futures::future::{join, ready};
use std::any::Any;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

/// The merger subject through the batch of a language client. Definition 0
/// makes its objects without waiting, and definition 1 opens them. A poisoned
/// object also fails its merge into a group, because a merge is a step of a
/// client object.
pub(super) struct Erased;

impl Subject for Erased {
    type Handles = Vec<ErasedHandle>;
    type Tables = <ErasedSet as Register>::Tables;

    const DROP_ABORTS: bool = true;

    fn register(
        case: &Case,
        log: &Log,
        settings: BatchSettings,
    ) -> Result<(Self::Handles, Self::Tables, Mergers), BatchConfigurationError> {
        let make = |def| Make::new(def, case.defs[def], log);
        let first = make(0);
        let at_once = Maker(move || ready(Ok(fake(first.make(), &first))).boxed());
        let open = Arc::new(Open(make(1)));
        // Prosody runs the factory on a task of its own. The probe learns its
        // scope from the caller, as a binding learns its context.
        let opens = Maker(move || {
            let open = Arc::clone(&open);
            let own = HANDLER.try_with(|()| ()).is_ok();
            async move {
                let opening = open.make();
                let probe = if own {
                    HANDLER.scope((), opening).await
                } else {
                    opening.await
                };
                Ok(fake(probe.map_err(method)?, &open.0))
            }
            .boxed()
        });
        let definitions = [Box::new(at_once) as Box<dyn DynFactory>, Box::new(opens)]
            .into_iter()
            .zip(case.defs.iter().zip(case.max_waits))
            .map(|(factory, (script, max_wait))| {
                let (max_size, max_messages) = limits(*script);
                let keys = ["max_wait", "max_size", "max_messages"];
                let max_wait = Some(max_wait);
                ErasedDefinition::new(
                    "rows",
                    factory,
                    None,
                    keys,
                    max_wait,
                    max_size,
                    max_messages,
                )
            })
            .collect::<Result<_, _>>()?;
        let (handles, tables, mergers) = register(erased_set(definitions)?, settings)?;
        Ok((erased_handles(handles), tables, mergers))
    }

    /// Leases the object as [`DynEventContext::batch`] does, because a
    /// handler of any context reaches it.
    async fn hold<C: EventContext>(
        holding: &C,
        handles: &Self::Handles,
        def: usize,
        id: usize,
        poison: bool,
    ) -> Result<(), ProbeError> {
        let session = (holding.state(Registered::new(LifecycleAccess))).map_err(|_| FAILED)?;
        let lease = handles[def.min(1)]
            .lease(&session.attempt_view())
            .await
            .map_err(|_| FAILED)?;
        let fake = (lease.object() as &dyn Any).downcast_ref::<Fake<Probe>>();
        if poison && let Some(fake) = fake {
            fake.refuse();
        }
        let output = fake.and_then(|fake| fake.with(|probe| probe.hold(id, fault(poison))));
        output.ok_or(FAILED)
    }
}

/// A failed merge fails only its own group. The group fails at its first
/// step, so no group step reaches the client object. Each member then runs
/// alone, and only the refused one fails. The second member refuses its merge.
#[tokio::test(start_paused = true)]
async fn a_failed_merge_fails_only_its_group() -> Result<()> {
    let case = Case {
        defs: [PLAIN; 2],
        max_waits: [MAX_WAIT; 2],
        capacity: GROUP_CAPACITY,
        keys: Vec::new(),
        close: None,
        revoke: None,
        joins: false,
    };
    let log = Log::default();
    let (handles, tables, mergers) = Erased::register(&case, &log, in_groups(2))?;
    let (handles, tables) = (&handles, &tables);
    let attempt = |id: usize| {
        tests::attempt(tables, Context::new(), move |holding| {
            HANDLER.scope((), async move {
                Erased::hold(&holding, handles, 0, id, id == 1).await
            })
        })
    };
    let (kept, refused) = Box::pin(join(attempt(0), attempt(1))).await;
    mergers.close().await;

    let entries = log.entries();
    let merged = entries.iter().any(|entry| entry.call == Call::Merged);
    ensure!(merged, "no group formed");
    let stepped =
        (entries.iter()).find(|entry| entry.call == Call::Flush && !entry.members.is_empty());
    ensure!(stepped.is_none(), "the failed group flushed: {stepped:?}");
    ensure!(
        kept.is_ok() && refused.is_err(),
        "the kept member gave {}, and the refused one {}",
        kept.is_ok(),
        refused.is_ok()
    );
    Ok(())
}

/// A client merge that never returns stops at the cancel signal of its group.
/// The group step then fails, and each member flushes alone. The second
/// member stalls its merge into the group object.
#[tokio::test(start_paused = true)]
async fn a_stalled_merge_stops_at_the_group_signal() -> Result<()> {
    let case = Case {
        defs: [PLAIN; 2],
        max_waits: [MAX_WAIT; 2],
        capacity: GROUP_CAPACITY,
        keys: Vec::new(),
        close: None,
        revoke: None,
        joins: false,
    };
    let log = Log::default();
    let (handles, tables, mergers) = Erased::register(&case, &log, in_groups(2))?;
    let (handles, tables) = (&handles, &tables);
    let attempt = |id: usize| {
        tests::attempt(tables, Context::new(), move |holding| {
            HANDLER.scope((), async move {
                let lease = DynEventContext::batch(&holding, &handles[0]).await;
                let lease = lease.map_err(|_| FAILED)?;
                let fake = (lease.object() as &dyn Any).downcast_ref::<Fake<Probe>>();
                if id == 1
                    && let Some(fake) = fake
                {
                    fake.stall();
                }
                let held = fake.and_then(|fake| fake.with(|probe| probe.hold(id, fault(false))));
                held.ok_or(FAILED)
            })
        })
    };
    let (first, second) = guarded(join(attempt(0), attempt(1))).await?;
    mergers.close().await;

    ensure!(
        first.is_ok() && second.is_ok(),
        "the members gave {} and {}",
        first.is_ok(),
        second.is_ok()
    );
    let alone = (log.entries().into_iter())
        .filter(|entry| entry.call == Call::Flush && entry.members.is_empty())
        .count();
    ensure!(alone == 2, "{alone} members flushed alone");
    Ok(())
}

/// A failed group make of an async factory fails no attempt that makes its
/// own object. The attempt makes its object with the same factory, on the
/// task that Prosody spawns for the make. This case is a shrunk failure of
/// the isolation property, which reaches it with two definitions, one key,
/// and a failed open step.
#[test]
fn an_own_make_survives_a_failing_group_make() {
    let script = |pre_flushes, size, fails, late| Script {
        pre_flushes,
        max_size: NonZeroUsize::new(size),
        max_messages: NonZeroUsize::new(size.min(3)),
        fails,
        late,
    };
    let case = Case {
        defs: [
            script(false, 4, None, false),
            script(true, 6, Some(Step::Open), true),
        ],
        max_waits: [Duration::from_millis(50), Duration::from_millis(250)],
        capacity: GROUP_CAPACITY,
        keys: vec![Key {
            partition: 2,
            attempts: vec![Attempt {
                uses: [false, true],
                poison: [false; 2],
                fails: false,
                calls: 1,
                work: Duration::from_millis(150),
                stage: Duration::from_millis(150),
                status: StageStatus::Ready,
                route: Route::Normal,
                kind: Kind::Message,
                drop: None,
            }],
        }],
        close: None,
        revoke: None,
        joins: false,
    };
    assert!(!isolation::<Erased>(case).is_failure());
}

/// A fake client object over `probe`, with `flush`, `merge`, `post_flush`, and
/// `abort`, and the methods that the script of `make` adds.
fn fake(probe: Probe, make: &Make) -> Box<dyn DynBatch> {
    let methods =
        BatchMethods::FLUSH | BatchMethods::MERGE | BatchMethods::POST_FLUSH | BatchMethods::ABORT;
    Box::new(Fake::new(probe, methods | scripted(make.script)))
}
