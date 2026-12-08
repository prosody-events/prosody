//! The paths from a handler to the probe objects of a subscription: a Rust
//! batch, or the batch of a language client. Each twin property runs one
//! generic body over both.

use super::{Call, Context, Fault, Handles, Log, OBJECTS, ProbeError, Script, subscribe};
use crate::batch::tables::Tables;
use crate::batch::{BatchConfigurationError, HoldError, Holding, OpenError};
use crate::consumer::event_context::EventContext;
use crate::error::ErrorCategory;
use futures::FutureExt;

/// The path from a handler to the probe objects: a Rust batch, or the batch
/// of a language client over a fake client object. It stays apart from the
/// lane `Subject`. The two register different definitions and give different
/// handles, so one trait would still keep both registrations in each impl.
pub(super) trait Subject {
    /// The handles of a probe subscription.
    type Handles;

    /// The tables of a probe subscription.
    type Tables: Tables;

    /// The category that a `Terminal` failure of a step reports.
    const TERMINAL: ErrorCategory;

    /// Whether the drop of an object that no landed flush covers runs its
    /// abort.
    const DROP_ABORTS: bool;

    /// Registers one probe subscription with one row.
    fn subscribe(
        scripts: [Script; OBJECTS],
        log: &Log,
    ) -> Result<(Self::Handles, Self::Tables), BatchConfigurationError>;

    /// Adds record `record` with `fault` to the object of definition `id`,
    /// and drops the guard.
    async fn hold(
        context: &Holding<Context, ()>,
        handles: &Self::Handles,
        id: usize,
        record: usize,
        fault: Fault,
    ) -> Result<(), ProbeError>;

    /// Accesses the object of definition `id`, and drops the guard. Gives the
    /// hold error of a refused access, and `None` for an access that returned
    /// an object, failed to open, or waits.
    fn refusal(
        context: &Holding<Context, ()>,
        handles: &Self::Handles,
        id: usize,
    ) -> Option<HoldError>;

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
        context: &Holding<Context, ()>,
        (a, b, c): &Handles,
        id: usize,
        record: usize,
        fault: Fault,
    ) -> Result<(), ProbeError> {
        let terminal = ProbeError(ErrorCategory::Terminal);
        match id {
            0 => context.batch(a).map_err(|_| terminal)?.hold(record, fault),
            1 => context.batch(b).map_err(|_| terminal)?.hold(record, fault),
            _ => context
                .batch_async(c)
                .await
                .map_err(|_| terminal)?
                .hold(record, fault),
        }
        Ok(())
    }

    fn refusal(
        context: &Holding<Context, ()>,
        (a, b, c): &Handles,
        id: usize,
    ) -> Option<HoldError> {
        match id {
            0 => context.batch(a).err(),
            1 => context.batch(b).err(),
            _ => refused(context.batch_async(c).now_or_never()),
        }
    }

    fn has(_id: usize, _call: Call) -> bool {
        true
    }
}

/// The hold error of an access that `opened` gives, and `None` for an access
/// that returned an object, failed to open, or waits.
pub(super) fn refused<G, E>(opened: Option<Result<G, OpenError<E>>>) -> Option<HoldError> {
    match opened?.err()? {
        OpenError::Hold(error) => Some(error),
        OpenError::Open(_) => None,
    }
}
