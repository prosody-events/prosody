//! The definitions and handles of client batches, and the erased definition
//! set of one subscription.

use super::{BatchMethods, ClientBatch, ErasedBatch, ErasedBatchError, ErasedFactory, ErasedGuard};
use crate::batch::error::BatchConfigurationError;
use crate::batch::gate::AttemptView;
use crate::batch::method::Scope;
use crate::batch::set::{Kind, MAX_DEFINITIONS, Register, Setup, Single};
use crate::batch::table::Table;
use crate::batch::{BatchGuard, BatchOpenError, Definition, Limit};
use crate::error::{RetryAlert, log_at};
use std::array::from_fn;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::OwnedMutexGuard;

/// The erased definitions of one subscription: the client's definitions in
/// order, then `None`.
pub(crate) type ErasedSet = (
    Option<ErasedDefinition>,
    Option<ErasedDefinition>,
    Option<ErasedDefinition>,
    Option<ErasedDefinition>,
    Option<ErasedDefinition>,
    Option<ErasedDefinition>,
    Option<ErasedDefinition>,
    Option<ErasedDefinition>,
);

/// A batch definition of a language client: its factory, its linger, and its
/// size limit.
/// The erased client's `subscribe_with` takes it by value, so no
/// subscription can register one definition twice.
pub struct ErasedDefinition {
    factory: Box<dyn ErasedFactory>,
    linger: Option<Duration>,
    limit: Limit,
}

/// How a client definition makes its objects, and checks each one. It stays
/// `pub`, because the sealed definition traits name it in an associated type.
pub struct ErasedKind {
    factory: Box<dyn ErasedFactory>,
    lingers: bool,
    /// The member places of the subscription: the most members of a group.
    places: usize,
    alert: RetryAlert,
    /// The runtime that registered the definition. It runs the abort of
    /// each object, so registration runs on the runtime, as a merger does.
    runtime: Handle,
}

/// Proof that a subscription registered a client definition. Only the
/// erased client's `subscribe_with` makes it.
#[derive(Clone)]
pub struct ErasedHandle(Arc<Table<ErasedKind, ClientBatch>>);

impl ErasedDefinition {
    /// A definition whose `factory` makes the group objects of its merger and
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
    /// `linger` and `limit`, [`BatchConfigurationError::ZeroLimit`] for a limit of
    /// zero, and [`BatchConfigurationError::MissingMethod`] for a class that lacks a
    /// method that the definition needs.
    pub fn new<I>(
        factory: Box<dyn ErasedFactory>,
        class: Option<BatchMethods>,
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
        let limit = limit
            .map(|limit| NonZeroUsize::new(limit).ok_or(BatchConfigurationError::ZeroLimit))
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

impl ErasedKind {
    /// Wraps an object that the definition made in `scope`. An object that
    /// lacks a method that the definition needs fails `Transient`. It then
    /// ends by the rule of [`ErasedBatch::abort`]. The first such attempt
    /// object of the definition logs at error, and each later one at warn.
    /// The merger logs the error of a group object.
    fn wrap(
        &self,
        made: Result<Box<dyn ErasedBatch>, ErasedBatchError>,
        scope: Scope,
    ) -> Result<ClientBatch, ErasedBatchError> {
        let batch = ClientBatch::new(made?, scope, self.places, self.runtime.clone());
        batch.held.methods.check(self.lingers).map_err(|error| {
            if scope == Scope::Own {
                log_at!(
                    self.alert.once(),
                    %error,
                    "A batch object of a language client lacks a method that its definition \
                     needs, so its event fails and Prosody retries it. Add the method to each \
                     object that the factory returns."
                );
            }
            ErasedBatchError::Shape(error)
        })?;
        Ok(batch)
    }
}

impl Kind for ErasedKind {
    type Batch = ClientBatch;
    type Handle = ErasedHandle;

    fn handle(table: &Arc<Table<Self, ClientBatch>>) -> ErasedHandle {
        ErasedHandle(Arc::clone(table))
    }

    async fn make(&self) -> Result<ClientBatch, ErasedBatchError> {
        self.wrap(self.factory.make().await, Scope::Group)
    }
}

impl ErasedHandle {
    /// The attempt's object. `make` makes it at the first access.
    pub(crate) fn get<'a>(
        &self,
        holds: &AttemptView<'_>,
        make: &mut dyn FnMut() -> Result<Box<dyn ErasedBatch>, ErasedBatchError>,
    ) -> Result<ErasedGuard<'a>, BatchOpenError<ErasedBatchError>> {
        let mut slot = self.0.hold(holds)?;
        let object = match slot.take() {
            Some(object) => object,
            None => (self.0.kind())
                .wrap(make(), Scope::Own)
                .map_err(BatchOpenError::Open)?,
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
        holds: &AttemptView<'_>,
    ) -> Result<ErasedGuard<'a>, BatchOpenError<ErasedBatchError>> {
        let kind = self.0.kind();
        let mut made = None;
        loop {
            let mut slot = self.0.wait(holds).await?;
            if let Some(object) = slot.take().or_else(|| made.take()) {
                return Ok(guard(slot, object));
            }
            drop(slot);
            let opened = kind.wrap(kind.factory.make().await, Scope::Own);
            made = Some(opened.map_err(BatchOpenError::Open)?);
        }
    }
}

impl Single for Option<ErasedDefinition> {
    type Handle = Option<ErasedHandle>;
    type Table = Option<Arc<Table<ErasedKind, ClientBatch>>>;

    fn register(
        self,
        setup: &mut Setup,
        bit: u8,
    ) -> Result<(Self::Handle, Self::Table), BatchConfigurationError> {
        let Some(ErasedDefinition {
            factory,
            linger,
            limit,
        }) = self
        else {
            return Ok((None, None));
        };
        let kind = ErasedKind {
            factory,
            lingers: linger.is_some(),
            places: setup.places(),
            alert: RetryAlert::default(),
            runtime: Handle::current(),
        };
        let definition = Definition { kind, limit };
        let (handle, table) = match linger {
            None => Single::register(definition, setup, bit)?,
            Some(linger) => Single::register(definition.linger(linger), setup, bit)?,
        };
        Ok((Some(handle), Some(table)))
    }
}

/// The set of a client's `definitions`.
///
/// # Errors
///
/// [`BatchConfigurationError::TooManyDefinitions`] for more definitions than an attempt
/// can mark.
pub(crate) fn set(
    definitions: Vec<ErasedDefinition>,
) -> Result<ErasedSet, BatchConfigurationError> {
    let count = definitions.len();
    if count > MAX_DEFINITIONS {
        return Err(BatchConfigurationError::TooManyDefinitions { count });
    }
    let mut definitions = definitions.into_iter();
    let [d0, d1, d2, d3, d4, d5, d6, d7] = from_fn(|_| definitions.next());
    Ok((d0, d1, d2, d3, d4, d5, d6, d7))
}

/// The handles of a registered [`ErasedSet`], in the order of its
/// definitions.
pub(crate) fn handles(handles: <ErasedSet as Register>::Handles) -> Vec<ErasedHandle> {
    let (h0, h1, h2, h3, h4, h5, h6, h7) = handles;
    [h0, h1, h2, h3, h4, h5, h6, h7]
        .into_iter()
        .flatten()
        .collect()
}

/// The guard of an accessed object. An access can add work that no flush
/// covers yet, so the object owes its abort again.
fn guard<'a>(slot: OwnedMutexGuard<Option<ClientBatch>>, object: ClientBatch) -> ErasedGuard<'a> {
    object.held.mark_unflushed();
    ErasedGuard(BatchGuard::new(OwnedMutexGuard::map(slot, |slot| {
        slot.insert(object)
    })))
}
