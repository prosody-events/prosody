//! The paths from a handler to the probe objects of a subscription: a Rust
//! batch, or the batch of a language client. Each twin property runs one
//! generic body over both.

use super::{Call, Context, Fault, Handles, Log, OBJECTS, ProbeError, Script, subscribe};
use crate::batch::tables::Tables;
use crate::batch::{BatchAccessError, BatchConfigurationError, BatchOpenError, HoldingContext};
use crate::consumer::event_context::EventContext;
use crate::error::ErrorCategory;
use futures::FutureExt;

/// The path from a handler to the probe objects: a Rust batch, or the batch
/// of a language client over a fake client object. It stays apart from the
/// merger `Subject`. The two register different definitions and give different
/// handles, so one trait would still keep both registrations in each impl.
pub(super) trait Subject {
    /// The handles of a probe subscription.
    type Handles;

    /// The tables of a probe subscription.
    type Tables: Tables;

    /// The category that a `Terminal` failure of a step reports.
    const TERMINAL: ErrorCategory;

    /// Whether the drop of an object that no successful flush covers runs its
    /// abort.
    const DROP_ABORTS: bool;

    /// Registers one probe subscription with one row.
    fn subscribe(
        scripts: [Script; OBJECTS],
        log: &Log,
    ) -> Result<(Self::Handles, Self::Tables), BatchConfigurationError>;

    /// Adds record `record` with `fault` to the object of definition `id`,
    /// and drops the guard. Fails with the hold error of a refused access,
    /// and with `None` for any other failure.
    async fn hold(
        context: &HoldingContext<Context, ()>,
        handles: &Self::Handles,
        id: usize,
        record: usize,
        fault: Fault,
    ) -> Result<(), Option<BatchAccessError>>;

    /// The hold error of an access to the object of definition `id`, and
    /// `None` for an access that held a record, failed otherwise, or waits.
    fn refusal(
        context: &HoldingContext<Context, ()>,
        handles: &Self::Handles,
        id: usize,
    ) -> Option<BatchAccessError> {
        Self::hold(context, handles, id, 0, Fault::default())
            .now_or_never()?
            .err()?
    }

    /// Whether the objects of definition `id` have the method of `call`.
    fn has(id: usize, call: Call) -> bool;
}

/// The probe objects as Rust batches.
pub(super) struct Typed;

impl Subject for Typed {
    type Handles = Handles;
    type Tables = super::Tables;

    const DROP_ABORTS: bool = false;
    const TERMINAL: ErrorCategory = ErrorCategory::Terminal;

    fn subscribe(
        scripts: [Script; OBJECTS],
        log: &Log,
    ) -> Result<(Handles, super::Tables), BatchConfigurationError> {
        subscribe(scripts, log)
    }

    async fn hold(
        context: &HoldingContext<Context, ()>,
        (a, b, c): &Handles,
        id: usize,
        record: usize,
        fault: Fault,
    ) -> Result<(), Option<BatchAccessError>> {
        match id {
            0 => context.batch(a)?.hold(record, fault),
            1 => context.batch(b)?.hold(record, fault),
            _ => opened(context.batch_async(c).await)?.hold(record, fault),
        }
        Ok(())
    }

    fn has(_id: usize, _call: Call) -> bool {
        true
    }
}

/// A failed access fails the handler `Terminal`.
impl From<Option<BatchAccessError>> for ProbeError {
    fn from(_: Option<BatchAccessError>) -> Self {
        Self(ErrorCategory::Terminal)
    }
}

/// The guard of an access that can fail to open its object. Fails with the
/// hold error of a refused access, and with `None` for a failed open.
pub(super) fn opened<G, E>(
    opened: Result<G, BatchOpenError<E>>,
) -> Result<G, Option<BatchAccessError>> {
    opened.map_err(|error| match error {
        BatchOpenError::Hold(error) => Some(error),
        BatchOpenError::Open(_) => None,
    })
}
