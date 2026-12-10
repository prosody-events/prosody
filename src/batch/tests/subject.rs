//! The paths from a handler to the probe objects of a subscription: a Rust
//! batch, or the batch of a language client. Each property runs one generic
//! body for both paths.

use super::{Call, Context, Fault, Handles, Log, OBJECTS, Probe, ProbeError, Script, subscribe};
use crate::batch::tables::Tables;
use crate::batch::{BatchAccessError, BatchAsyncError, BatchConfigurationError, HoldingContext};
use crate::consumer::event_context::EventContext;
use crate::error::ErrorCategory;
use futures::FutureExt;

/// The path from a handler to the probe objects: a Rust batch, or the batch
/// of a language client over a fake client object. Do not merge this trait
/// with the merger `Subject`: the two register different definitions and give
/// different handles.
pub(super) trait Subject {
    /// The handles of a probe subscription.
    type Handles;

    /// The tables of a probe subscription.
    type Tables: Tables;

    /// The category that a `Terminal` failure of a step reports.
    const TERMINAL: ErrorCategory;

    /// Whether the drop of an object that no completed flush covers runs its
    /// abort.
    const DROP_ABORTS: bool;

    /// Registers one probe subscription with one row.
    fn subscribe(
        scripts: [Script; OBJECTS],
        log: &Log,
    ) -> Result<(Self::Handles, Self::Tables), BatchConfigurationError>;

    /// Adds record `record` with `fault` to the object of definition `id`.
    /// Fails with the access error of a refused access, and with `None` for
    /// any other failure.
    async fn hold(
        context: &HoldingContext<Context, ()>,
        handles: &Self::Handles,
        id: usize,
        record: usize,
        fault: Fault,
    ) -> Result<(), Option<BatchAccessError>>;

    /// The access error of an access to the object of definition `id`, and
    /// `None` for an access that holds a record, fails otherwise, or waits.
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
        let hold = |probe: &mut Probe| probe.hold(record, fault);
        match id {
            0 => Ok(context.batch(a, hold)?),
            1 => Ok(context.batch(b, hold)?),
            _ => made(context.batch_async(c, async |probe| hold(probe)).await),
        }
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

/// The output of an access that can fail to make its object. Fails with the
/// access error of a refused access, and with `None` for a failed make.
pub(super) fn made<R, E>(
    output: Result<R, BatchAsyncError<E>>,
) -> Result<R, Option<BatchAccessError>> {
    output.map_err(|error| match error {
        BatchAsyncError::Access(error) => Some(error),
        BatchAsyncError::Make(_) => None,
    })
}
