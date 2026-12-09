//! The merger probes as the batch objects of a language client, over fake
//! client objects with every method.

use super::script::Case;
use super::subject::Subject;
use super::{Context, FAILED, LINGER, PLACES, fault, joined, shared};
use crate::batch::erased::ErasedSet;
use crate::batch::set::Register;
use crate::batch::tests::erased::{Fake, Maker, method, scripted};
use crate::batch::tests::probe::{Call, HANDLER, Log, Make, Open, PLAIN, Probe, ProbeError};
use crate::batch::{
    AsyncFactory, BatchConfigurationError, BatchMethods, BatchSettings, ErasedBatch,
    ErasedDefinition, ErasedFactory, ErasedHandle, Factory, HoldingContext, Mergers,
    erased_handles, erased_set, register,
};
use crate::consumer::event_context::DynEventContext;
use color_eyre::eyre::{Result, ensure};
use futures::FutureExt;
use futures::future::{join, ready};
use std::any::Any;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// The merger subject through the batch of a language client. Definition 0
/// makes its objects without waiting, and definition 1 opens them. A poisoned object
/// also fails its merge into a group, because a merge is a step of a client
/// object.
pub(super) struct Erased;

impl Subject for Erased {
    type Handles = (Vec<ErasedHandle>, Make);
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
        let opens = Maker(move || {
            let open = Arc::clone(&open);
            async move { Ok(fake(open.open().await.map_err(method)?, &open.0)) }.boxed()
        });
        let definitions = [Box::new(at_once) as Box<dyn ErasedFactory>, Box::new(opens)]
            .into_iter()
            .zip(case.defs.iter().zip(case.lingers))
            .map(|(factory, (script, linger))| {
                let limit = script.limit.map(NonZeroUsize::get);
                ErasedDefinition::new(factory, None, ["linger", "limit"], Some(linger), limit)
            })
            .collect::<Result<_, _>>()?;
        let (handles, tables, mergers) = register(erased_set(definitions)?, settings)?;
        Ok(((erased_handles(handles), make(0)), tables, mergers))
    }

    async fn hold(
        holding: &HoldingContext<Context, ()>,
        (handles, make): &Self::Handles,
        def: usize,
        id: usize,
        poison: bool,
    ) -> Result<(), ProbeError> {
        let guard = match def {
            0 => DynEventContext::batch(holding, &handles[0], &mut || Ok(fake(make.make(), make))),
            _ => DynEventContext::batch_async(holding, &handles[1]).await,
        };
        let guard = guard.map_err(|_| FAILED)?;
        let fake = (&*guard as &dyn Any)
            .downcast_ref::<Fake<Probe>>()
            .ok_or(FAILED)?;
        if poison {
            fake.refuse();
        }
        fake.with(|probe| probe.hold(id, fault(poison)))
            .ok_or(FAILED)
    }
}

/// A failed merge fails only its own group. The group fails at its first
/// step, so no group step reaches the client object. Each member then runs
/// alone, and only the refused one fails. The second member refuses its merge.
#[tokio::test(start_paused = true)]
async fn a_failed_merge_fails_only_its_group() -> Result<()> {
    let case = Case {
        defs: [PLAIN; 2],
        lingers: [LINGER; 2],
        places: PLACES,
        keys: Vec::new(),
        close: None,
        revoke: None,
        shares: false,
    };
    let log = Log::default();
    let (handles, tables, mergers) = Erased::register(&case, &log, shared(2))?;
    let (handles, tables) = (&handles, &tables);
    let attempt = |id: usize| {
        joined(tables, move |holding| {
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

/// A fake client object over `probe`, with `flush`, `merge`, `post_flush`, and
/// `abort`, and the methods that the script of `make` adds.
fn fake(probe: Probe, make: &Make) -> Box<dyn ErasedBatch> {
    let methods =
        BatchMethods::FLUSH | BatchMethods::MERGE | BatchMethods::POST_FLUSH | BatchMethods::ABORT;
    Box::new(Fake::new(probe, methods | scripted(make.script)))
}
