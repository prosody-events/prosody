//! The lane probes as the batch objects of a language client, over fake
//! client objects with every method.

use super::Context;
use super::probe::{Call, HANDLER, Make, Open, ProbeError, Script, Trace, Work};
use super::script::Case;
use super::subject::Subject;
use crate::batch::foreign::ForeignSet;
use crate::batch::set::Register;
use crate::batch::tests::foreign::{Fake, Maker, method};
use crate::batch::{
    AsyncFactory, BatchConfigurationError, Factory, Foreign, ForeignDefinition, ForeignFactory,
    ForeignHandle, Holding, Lanes, Layout, Methods, foreign_handles, foreign_set, register, run,
};
use crate::consumer::event_context::DynEventContext;
use color_eyre::eyre::{Result, ensure};
use futures::FutureExt;
use futures::future::{join, ready};
use std::any::Any;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// The lane subject through the batch of a language client. Definition 0
/// makes its objects at once, and definition 1 opens them. A poisoned object
/// also fails its merge into a group, because a merge is a step of a client
/// object.
pub(super) struct Erased;

impl Subject for Erased {
    type Handles = (Vec<ForeignHandle>, Make);
    type Tables = <ForeignSet as Register>::Tables;

    const DROP_ABORTS: bool = true;

    fn register(
        case: &Case,
        trace: &Trace,
        layout: Layout,
    ) -> Result<(Self::Handles, Self::Tables, Lanes), BatchConfigurationError> {
        let make = |def| Make {
            def,
            script: case.defs[def],
            trace: trace.clone(),
        };
        let first = make(0);
        let at_once = Maker(move || ready(Ok(fake(first.make(), &first))).boxed());
        let open = Arc::new(Open(make(1)));
        let opens = Maker(move || {
            let open = Arc::clone(&open);
            async move { Ok(fake(open.open().await.map_err(method)?, &open.0)) }.boxed()
        });
        let definitions = [
            Box::new(at_once) as Box<dyn ForeignFactory>,
            Box::new(opens),
        ]
        .into_iter()
        .zip(case.defs)
        .map(|(factory, script)| {
            ForeignDefinition::new(factory, None, ["linger"], Some(script.linger))
        })
        .collect::<Result<_, _>>()?;
        let (handles, tables, lanes) = register(foreign_set(definitions)?, layout)?;
        Ok(((foreign_handles(handles), make(0)), tables, lanes))
    }

    async fn hold(
        holding: &Holding<Context, ()>,
        (handles, make): &Self::Handles,
        def: usize,
        id: usize,
        poison: bool,
    ) -> Result<(), ProbeError> {
        let guard = match def {
            0 => DynEventContext::batch(holding, &handles[0], &mut || Ok(fake(make.make(), make))),
            _ => DynEventContext::batch_async(holding, &handles[1]).await,
        };
        let guard = guard.map_err(|_| ProbeError)?;
        let fake = (&*guard as &dyn Any)
            .downcast_ref::<Fake<Work>>()
            .ok_or(ProbeError)?;
        if poison {
            fake.refuse();
        }
        fake.with(|work| work.hold(id, poison)).ok_or(ProbeError)
    }
}

/// A failed merge closes its gathering at once, so no member waits for the
/// linger of a group that cannot land. The second member refuses its merge.
/// Each member then runs alone, and only the refused one fails.
#[tokio::test(start_paused = true)]
async fn a_failed_merge_closes_its_gathering() -> Result<()> {
    let linger = Duration::from_millis(100);
    let script = Script {
        prepares: false,
        threshold: 8,
        fails: None,
        late: false,
        linger,
    };
    let case = Case {
        defs: [script; 2],
        places: 128,
        keys: Vec::new(),
        close: None,
        revoke: None,
    };
    let layout = Layout {
        places: 128,
        ..Layout::alone(2)
    };
    let trace = Trace::default();
    let (handles, tables, lanes) = Erased::register(&case, &trace, layout)?;
    let (handles, tables) = (&handles, &tables);
    let attempt = |id: usize| {
        run(
            tables,
            &(),
            Duration::ZERO,
            true,
            Context::new(),
            move |holding| {
                HANDLER.scope((), async move {
                    Erased::hold(&holding, handles, 0, id, id == 1).await
                })
            },
        )
    };
    let begun = Instant::now();
    let (kept, refused) = Box::pin(join(attempt(0), attempt(1))).await;
    let took = begun.elapsed();
    lanes.close().await;

    let merged = trace
        .entries()
        .iter()
        .any(|entry| entry.call == Call::Merged);
    ensure!(merged, "no group formed");
    ensure!(
        took < linger,
        "the members waited {took:?} for a failed group"
    );
    ensure!(
        kept.is_ok() && refused.is_err(),
        "the kept member gave {}, and the refused one {}",
        kept.is_ok(),
        refused.is_ok()
    );
    Ok(())
}

/// A fake client object over `work`, with every method that the script of
/// `make` gives it.
fn fake(work: Work, make: &Make) -> Box<dyn Foreign> {
    let prepares = if make.script.prepares {
        Methods::PRE_FLUSH
    } else {
        Methods::default()
    };
    let methods = Methods::FLUSH | Methods::MERGE | Methods::POST_FLUSH | Methods::ABORT;
    Box::new(Fake::new(work, methods | prepares))
}
