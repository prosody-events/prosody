//! The definitions and handles of client batches, and the erased definition
//! set of one subscription.

use super::{Foreign, ForeignBatch, ForeignError, ForeignFactory, ForeignGuard, Methods};
use crate::batch::error::BatchConfigurationError;
use crate::batch::hold::Holds;
use crate::batch::set::{Kind, MAX_DEFINITIONS, Register, Setup, Single};
use crate::batch::step::Scope;
use crate::batch::table::Table;
use crate::batch::{BatchGuard, Definition, Limit, Lingers, OpenError};
use crate::error::{RetryAlert, log_at};
use std::array::from_fn;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::OwnedMutexGuard;

/// The erased definitions of one subscription: the client's definitions in
/// order, then `None`.
pub(crate) type ForeignSet = (
    Option<ForeignDefinition>,
    Option<ForeignDefinition>,
    Option<ForeignDefinition>,
    Option<ForeignDefinition>,
    Option<ForeignDefinition>,
    Option<ForeignDefinition>,
    Option<ForeignDefinition>,
    Option<ForeignDefinition>,
);

/// A batch definition of a language client: its factory, its linger, and its
/// size limit.
/// The erased client's `subscribe_with` takes it by value, so no
/// subscription can register one definition twice.
pub struct ForeignDefinition {
    factory: Box<dyn ForeignFactory>,
    linger: Option<Duration>,
    limit: Limit,
}

/// How a client definition makes its objects, and checks each one. It stays
/// `pub`, because the sealed definition traits name it in an associated type.
pub struct ForeignKind {
    factory: Box<dyn ForeignFactory>,
    lingers: bool,
    /// The member places of the subscription: the most members of a group.
    places: usize,
    alert: RetryAlert,
    /// The runtime that registered the definition. It runs the abort of
    /// each object, so registration runs on the runtime, as a lane does.
    runtime: Handle,
}

/// Proof that a subscription registered a client definition. Only the
/// erased client's `subscribe_with` makes it.
#[derive(Clone)]
pub struct ForeignHandle(Arc<Table<ForeignKind, ForeignBatch>>);

impl ForeignDefinition {
    /// A definition whose `factory` makes the group objects of its lane and
    /// the objects of its async accesses. `keys` are the option keys that
    /// the user gave, and `linger` and `limit` are the values of those keys.
    ///
    /// `class` is the method set of a class factory, and Prosody checks it
    /// here. A function factory passes `None`, and Prosody checks each object
    /// that it makes.
    ///
    /// # Errors
    ///
    /// [`BatchConfigurationError::UnknownOption`] for a key other than
    /// `linger` and `limit`, [`BatchConfigurationError::Limit`] for a limit of
    /// zero, and [`BatchConfigurationError::Methods`] for a class that lacks a
    /// method that the definition needs.
    pub fn new<I>(
        factory: Box<dyn ForeignFactory>,
        class: Option<Methods>,
        keys: I,
        linger: Option<Duration>,
        limit: Option<usize>,
    ) -> Result<Self, BatchConfigurationError>
    where
        I: IntoIterator<Item: AsRef<str>>,
    {
        let known = |key: &I::Item| matches!(key.as_ref(), "linger" | "limit");
        if let Some(key) = keys.into_iter().find(|key| !known(key)) {
            let key = key.as_ref().to_owned();
            return Err(BatchConfigurationError::UnknownOption { key });
        }
        let limit = (limit.map(NonZeroUsize::new))
            .map(|limit| limit.ok_or(BatchConfigurationError::Limit))
            .transpose()?;
        if let Some(class) = class {
            class.check(linger.is_some())?;
        }
        Ok(Self {
            factory,
            linger,
            limit: Limit(limit),
        })
    }
}

impl ForeignKind {
    /// Wraps an object that the definition made in `scope`. An object that
    /// lacks a method that the definition needs fails `Transient`. It then
    /// ends by the rule of [`Foreign::abort`]. The first such attempt
    /// object of the definition logs at error, and each later one at warn.
    /// The lane logs the error of a group object.
    fn wrap(
        &self,
        made: Result<Box<dyn Foreign>, ForeignError>,
        scope: Scope,
    ) -> Result<ForeignBatch, ForeignError> {
        let batch = ForeignBatch::new(made?, scope, self.places, self.runtime.clone());
        batch.held.methods.check(self.lingers).map_err(|error| {
            if scope == Scope::Attempt {
                log_at!(
                    self.alert.once(),
                    %error,
                    "A batch object of a language client lacks a method that its definition \
                     needs, so its event fails and Prosody retries it. Add the method to each \
                     object that the factory returns."
                );
            }
            ForeignError::Shape(error)
        })?;
        Ok(batch)
    }
}

impl Kind for ForeignKind {
    type Batch = ForeignBatch;
    type Handle = ForeignHandle;

    fn handle(table: &Arc<Table<Self, ForeignBatch>>) -> ForeignHandle {
        ForeignHandle(Arc::clone(table))
    }

    async fn make(&self) -> Result<ForeignBatch, ForeignError> {
        self.wrap(self.factory.make().await, Scope::Group)
    }
}

impl ForeignHandle {
    /// The attempt's object. `make` makes it at the first access.
    pub(crate) fn get<'a>(
        &self,
        holds: &Holds<'_>,
        make: &mut dyn FnMut() -> Result<Box<dyn Foreign>, ForeignError>,
    ) -> Result<ForeignGuard<'a>, OpenError<ForeignError>> {
        let mut slot = self.0.hold(holds)?;
        let object = match slot.take() {
            Some(object) => object,
            None => (self.0.kind())
                .wrap(make(), Scope::Attempt)
                .map_err(OpenError::Open)?,
        };
        Ok(guard(slot, object))
    }

    /// The attempt's object. The definition's factory opens it at the first
    /// access, outside the gate mutex and outside the slot's lock. So
    /// concurrent first accesses can each open an object. The first one in
    /// the slot wins, and each other one drops. An access waits while
    /// another task of the attempt holds the slot.
    pub(crate) async fn open<'a>(
        &self,
        holds: &Holds<'_>,
    ) -> Result<ForeignGuard<'a>, OpenError<ForeignError>> {
        let kind = self.0.kind();
        let mut made = None;
        loop {
            let mut slot = self.0.wait(holds).await?;
            if let Some(object) = slot.take().or_else(|| made.take()) {
                return Ok(guard(slot, object));
            }
            drop(slot);
            let opened = kind.wrap(kind.factory.make().await, Scope::Attempt);
            made = Some(opened.map_err(OpenError::Open)?);
        }
    }
}

impl Single for Option<ForeignDefinition> {
    type Handle = Option<ForeignHandle>;
    type Table = Option<Arc<Table<ForeignKind, ForeignBatch>>>;

    fn register(
        self,
        setup: &mut Setup,
        bit: u8,
    ) -> Result<(Self::Handle, Self::Table), BatchConfigurationError> {
        let Some(ForeignDefinition {
            factory,
            linger,
            limit,
        }) = self
        else {
            return Ok((None, None));
        };
        let kind = ForeignKind {
            factory,
            lingers: linger.is_some(),
            places: setup.places(),
            alert: RetryAlert::default(),
            runtime: Handle::current(),
        };
        let (handle, table) = match linger {
            None => Single::register(Definition { kind, limit }, setup, bit)?,
            Some(linger) => {
                let kind = Lingers { kind, linger };
                Single::register(Definition { kind, limit }, setup, bit)?
            }
        };
        Ok((Some(handle), Some(table)))
    }
}

/// The set of a client's `definitions`.
///
/// # Errors
///
/// [`BatchConfigurationError::TooMany`] for more definitions than an attempt
/// can mark.
pub(crate) fn set(
    definitions: Vec<ForeignDefinition>,
) -> Result<ForeignSet, BatchConfigurationError> {
    let count = definitions.len();
    if count > MAX_DEFINITIONS {
        return Err(BatchConfigurationError::TooMany { count });
    }
    let mut definitions = definitions.into_iter();
    let [d0, d1, d2, d3, d4, d5, d6, d7] = from_fn(|_| definitions.next());
    Ok((d0, d1, d2, d3, d4, d5, d6, d7))
}

/// The handles of a registered [`ForeignSet`], in the order of its
/// definitions.
pub(crate) fn handles(handles: <ForeignSet as Register>::Handles) -> Vec<ForeignHandle> {
    let (h0, h1, h2, h3, h4, h5, h6, h7) = handles;
    [h0, h1, h2, h3, h4, h5, h6, h7]
        .into_iter()
        .flatten()
        .collect()
}

/// The guard of an accessed object. An access can add work that no flush
/// covers yet, so the object owes its abort again.
fn guard<'a>(
    slot: OwnedMutexGuard<Option<ForeignBatch>>,
    object: ForeignBatch,
) -> ForeignGuard<'a> {
    object.held.owe();
    ForeignGuard(BatchGuard::new(OwnedMutexGuard::map(slot, |slot| {
        slot.insert(object)
    })))
}
