//! The paths from a handler to the lane probes: a Rust batch, or the batch
//! of a language client.

use super::Context;
use super::probe::{Make, Open, ProbeError, Trace};
use super::script::Case;
use crate::batch::set::sealed::Register;
use crate::batch::{
    BatchConfigurationError, Definition, Holding, Lanes, Layout, Lingers, Now, Opens, Tables,
    batch, batch_async, register,
};
use crate::consumer::event_context::EventContext;

/// The definitions of the property: one that makes its objects, and one that
/// opens them.
type Definitions = (
    Definition<Lingers<Now<Make>>>,
    Definition<Lingers<Opens<Open>>>,
);
/// The path from a handler to the lane probes: a Rust batch, or the batch of
/// a language client over a fake client object.
pub(super) trait Subject {
    /// The handles of the two definitions.
    type Handles;

    /// The tables of the two definitions.
    type Tables: Tables;

    /// Whether the drop of an object that no landed flush covers runs its
    /// abort.
    const DROP_ABORTS: bool;

    /// Registers the two definitions of `case`.
    fn register(
        case: &Case,
        trace: &Trace,
        layout: Layout,
    ) -> Result<(Self::Handles, Self::Tables, Lanes), BatchConfigurationError>;

    /// Adds the record of attempt `id` to its object of definition `def`.
    async fn hold(
        holding: &Holding<Context, ()>,
        handles: &Self::Handles,
        def: usize,
        id: usize,
        poison: bool,
    ) -> Result<(), ProbeError>;
}

/// The lane probes as Rust batches.
pub(super) struct Typed;

impl Subject for Typed {
    type Handles = <Definitions as Register>::Handles;
    type Tables = <Definitions as Register>::Tables;

    const DROP_ABORTS: bool = false;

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
        let definitions = (
            batch(make(0)).linger(case.defs[0].linger),
            batch_async(Open(make(1))).linger(case.defs[1].linger),
        );
        register(definitions, layout)
    }

    async fn hold(
        holding: &Holding<Context, ()>,
        (a, b): &Self::Handles,
        def: usize,
        id: usize,
        poison: bool,
    ) -> Result<(), ProbeError> {
        if def == 0 {
            holding.batch(a).map_err(|_| ProbeError)?.hold(id, poison);
        } else {
            let mut object = holding.batch_async(b).await.map_err(|_| ProbeError)?;
            object.hold(id, poison);
        }
        Ok(())
    }
}
