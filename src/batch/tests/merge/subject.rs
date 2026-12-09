//! The paths from a handler to the merger probes: a Rust batch, or the batch
//! of a language client.

use super::script::Case;
use super::{Context, FAILED, fault};
use crate::batch::set::Register;
use crate::batch::tests::probe::{Log, Make, Open, ProbeError, limited};
use crate::batch::{
    BatchConfigurationError, BatchSettings, Definition, HoldingContext, Made, Mergers, Opened,
    Shared, Tables, batch, batch_async, register,
};
use crate::consumer::event_context::EventContext;

/// The definitions of the property: one that makes its objects, and one that
/// opens them.
type Definitions = (
    Definition<Shared<Made<Make>>>,
    Definition<Shared<Opened<Open>>>,
);
/// The path from a handler to the merger probes: a Rust batch, or the batch of
/// a language client over a fake client object.
pub(super) trait Subject {
    /// The handles of the two definitions.
    type Handles;

    /// The tables of the two definitions.
    type Tables: Tables;

    /// Whether the drop of an object that no successful flush covers runs its
    /// abort.
    const DROP_ABORTS: bool;

    /// Registers the two definitions of `case`.
    fn register(
        case: &Case,
        log: &Log,
        settings: BatchSettings,
    ) -> Result<(Self::Handles, Self::Tables, Mergers), BatchConfigurationError>;

    /// Adds the record of attempt `id` to its object of definition `def`.
    async fn hold(
        holding: &HoldingContext<Context, ()>,
        handles: &Self::Handles,
        def: usize,
        id: usize,
        poison: bool,
    ) -> Result<(), ProbeError>;
}

/// The merger probes as Rust batches.
pub(super) struct Typed;

impl Subject for Typed {
    type Handles = <Definitions as Register>::Handles;
    type Tables = <Definitions as Register>::Tables;

    const DROP_ABORTS: bool = false;

    fn register(
        case: &Case,
        log: &Log,
        settings: BatchSettings,
    ) -> Result<(Self::Handles, Self::Tables, Mergers), BatchConfigurationError> {
        let make = |def| Make::new(def, case.defs[def], log);
        let definitions = (
            limited(case.defs[0], batch(make(0))).linger(case.lingers[0]),
            limited(case.defs[1], batch_async(Open(make(1)))).linger(case.lingers[1]),
        );
        register(definitions, settings)
    }

    async fn hold(
        holding: &HoldingContext<Context, ()>,
        (a, b): &Self::Handles,
        def: usize,
        id: usize,
        poison: bool,
    ) -> Result<(), ProbeError> {
        if def == 0 {
            holding
                .batch(a)
                .map_err(|_| FAILED)?
                .hold(id, fault(poison));
        } else {
            let mut object = holding.batch_async(b).await.map_err(|_| FAILED)?;
            object.hold(id, fault(poison));
        }
        Ok(())
    }
}
