//! The paths from a handler to the merger probes: a Rust batch, or the batch
//! of a language client.

use super::script::Case;
use super::{FAILED, fault};
use crate::batch::set::Register;
use crate::batch::tests::probe::{Log, Make, Open, Probe, ProbeError, limited};
use crate::batch::{
    BatchConfigurationError, BatchSettings, Definition, FromAsyncFactory, FromFactory, Grouped,
    Mergers, Tables, batch, batch_async, register,
};
use crate::consumer::event_context::EventContext;

/// The definitions of the property: one that makes its objects, and one that
/// opens them.
type Definitions = (
    Definition<Grouped<FromFactory<Make>>>,
    Definition<Grouped<FromAsyncFactory<Open>>>,
);
/// The path from a handler to the merger probes: a Rust batch, or the batch of
/// a language client over a fake client object.
pub(super) trait Subject: 'static {
    /// The handles of the two definitions.
    type Handles: Clone + Send + Sync + 'static;

    /// The tables of the two definitions.
    type Tables: Tables;

    /// Whether the drop of an object that no completed flush covers runs its
    /// abort.
    const DROP_ABORTS: bool;

    /// Registers the two definitions of `case`.
    fn register(
        case: &Case,
        log: &Log,
        settings: BatchSettings,
    ) -> Result<(Self::Handles, Self::Tables, Mergers), BatchConfigurationError>;

    /// Adds the record of attempt `id` to its object of definition `def`.
    fn hold<C: EventContext>(
        holding: &C,
        handles: &Self::Handles,
        def: usize,
        id: usize,
        poison: bool,
    ) -> impl Future<Output = Result<(), ProbeError>> + Send;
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
            limited(case.defs[0], batch(make(0))).max_wait(case.max_waits[0]),
            limited(case.defs[1], batch_async(Open(make(1)))).max_wait(case.max_waits[1]),
        );
        register(definitions, settings)
    }

    async fn hold<C: EventContext>(
        holding: &C,
        (a, b): &Self::Handles,
        def: usize,
        id: usize,
        poison: bool,
    ) -> Result<(), ProbeError> {
        let hold = |probe: &mut Probe| probe.hold(id, fault(poison));
        if def == 0 {
            holding.batch(a, hold).map_err(|_| FAILED)
        } else {
            let output = holding.batch_async(b, async |probe| hold(probe)).await;
            output.map_err(|_| FAILED)
        }
    }
}
