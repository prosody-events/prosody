//! The definitions and handles of client batches, and the erased definition
//! set of one subscription.

use super::{BatchMethods, ClientBatch, ErasedBatch, ErasedBatchError, ErasedFactory};
use crate::batch::access::{held, with_objects};
use crate::batch::error::BatchConfigurationError;
use crate::batch::gate::AttemptView;
use crate::batch::method::Scope;
use crate::batch::set::{Kind, MAX_DEFINITIONS, Register, Setup, Single, Source};
use crate::batch::table::Table;
use crate::batch::{BatchAccessError, BatchAsyncError, Definition, Limit};
use crate::error::{RetryAlert, log_at};
use std::array::from_fn;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Handle;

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

/// The factory of a client batch, as [`ErasedFactory::make`] gives it.
type Make<'a> = &'a mut dyn FnMut() -> Result<Box<dyn ErasedBatch>, ErasedBatchError>;

/// A batch definition of a language client: its factory, its `max_wait`, and
/// its limits. See [`Definition`] for the registration rule.
pub struct ErasedDefinition {
    factory: Box<dyn ErasedFactory>,
    max_wait: Option<Duration>,
    limit: Limit<ClientBatch>,
}

/// The definition kind of a client factory. It makes the objects of a
/// definition, and checks each one. It stays `pub`, because the sealed
/// definition traits name it in an associated type.
pub struct FromDynFactory {
    factory: Box<dyn ErasedFactory>,
    grouped: bool,
    sized: bool,
    /// The group capacity of the subscription: the most members of a group.
    capacity: usize,
    alert: RetryAlert,
    /// The runtime that registered the definition. It runs the abort of
    /// each object. Registration therefore runs on this runtime, as for a
    /// merger.
    runtime: Handle,
}

/// Proof that a subscription registered a client definition. Only the
/// erased client's `subscribe_with` makes it.
#[derive(Clone)]
pub struct ErasedHandle(Arc<Table<FromDynFactory, ClientBatch>>);

impl ErasedDefinition {
    /// A definition whose `factory` makes the group objects of its group
    /// flushes and the objects of its async accesses. `keys` are the option
    /// keys that the user gave, and `max_wait`, `max_size`, and
    /// `max_messages` are the values of those keys.
    ///
    /// `class` is the method set of a class factory, and Prosody checks it
    /// here. A function factory passes `None`, and Prosody checks each object
    /// that it makes.
    ///
    /// # Errors
    ///
    /// [`BatchConfigurationError::UnknownOption`] for a key other than
    /// `max_wait`, `max_size`, and `max_messages`.
    /// [`BatchConfigurationError::ZeroLimit`] for a limit of zero.
    /// [`BatchConfigurationError::MissingMethod`] for a class that lacks a
    /// method that the definition needs.
    pub fn new<I>(
        factory: Box<dyn ErasedFactory>,
        class: Option<BatchMethods>,
        keys: I,
        max_wait: Option<Duration>,
        max_size: Option<usize>,
        max_messages: Option<usize>,
    ) -> Result<Self, BatchConfigurationError>
    where
        I: IntoIterator<Item: AsRef<str>>,
    {
        let known =
            |key: &I::Item| matches!(key.as_ref(), "max_wait" | "max_size" | "max_messages");
        if let Some(key) = keys.into_iter().find(|key| !known(key)) {
            let key = key.as_ref().to_owned();
            return Err(BatchConfigurationError::UnknownOption { key });
        }
        let positive =
            |limit: usize| NonZeroUsize::new(limit).ok_or(BatchConfigurationError::ZeroLimit);
        let (max_size, max_messages) = (
            max_size.map(positive).transpose()?,
            max_messages.map(positive).transpose()?,
        );
        if let Some(class) = class {
            class.check(max_wait.is_some(), max_size.is_some())?;
        }
        let mut limit = Limit::default();
        if let Some(size) = max_size {
            limit = limit.with_size(size);
        }
        if let Some(messages) = max_messages {
            limit = limit.with_messages(messages);
        }
        Ok(Self {
            factory,
            max_wait,
            limit,
        })
    }
}

impl FromDynFactory {
    /// Wraps an object that the definition made in `scope`. An object that
    /// lacks a method that the definition needs fails `Transient`. It then
    /// ends by the rule of [`ErasedBatch::abort`]. The first such object that
    /// an attempt makes logs at error, and each later one at warn. The merger
    /// logs the error of a group object.
    fn wrap(
        &self,
        made: Result<Box<dyn ErasedBatch>, ErasedBatchError>,
        scope: Scope,
    ) -> Result<ClientBatch, ErasedBatchError> {
        let batch = ClientBatch::new(made?, scope, self.capacity, self.runtime.clone());
        let methods = batch.held.methods;
        methods.check(self.grouped, self.sized).map_err(|error| {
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

impl Kind for FromDynFactory {
    type Batch = ClientBatch;
}

impl Source for FromDynFactory {
    type Handle = ErasedHandle;

    fn handle(table: &Arc<Table<Self, ClientBatch>>) -> ErasedHandle {
        ErasedHandle(Arc::clone(table))
    }

    async fn make(&self) -> Result<ClientBatch, ErasedBatchError> {
        self.wrap(self.factory.make().await, Scope::Group)
    }
}

impl ErasedHandle {
    /// Runs `access` on the attempt's object. `make` makes the object at the
    /// first access, outside the slot mutex.
    pub(crate) fn access(
        &self,
        view: &AttemptView<'_>,
        make: Make<'_>,
        access: &mut dyn FnMut(&dyn ErasedBatch),
    ) -> Result<(), BatchAsyncError<ErasedBatchError>> {
        let kind = self.0.kind();
        let mut fresh = None;
        while !self.visit(view, &mut fresh, access)? {
            fresh = Some(
                kind.wrap(make(), Scope::Own)
                    .map_err(BatchAsyncError::Make)?,
            );
        }
        Ok(())
    }

    /// Runs `access` on the attempt's object. The definition's factory makes
    /// the object at the first access, outside the slot mutex.
    pub(crate) async fn access_async(
        &self,
        view: &AttemptView<'_>,
        access: &mut (dyn FnMut(&dyn ErasedBatch) + Send),
    ) -> Result<(), BatchAsyncError<ErasedBatchError>> {
        let kind = self.0.kind();
        let mut fresh = None;
        while !self.visit(view, &mut fresh, access)? {
            let object = kind.wrap(kind.factory.make().await, Scope::Own);
            fresh = Some(object.map_err(BatchAsyncError::Make)?);
        }
        Ok(())
    }

    /// Runs `access` on the current object under the slot mutex. An empty
    /// slot takes the object in `fresh`. Returns `false` when the slot is
    /// empty and `fresh` holds no object. Concurrent first accesses can each
    /// make an object. The first one in the slot wins, and each other one
    /// drops.
    ///
    /// An access can add work that no flush covers yet, so the object needs
    /// its abort again.
    fn visit(
        &self,
        view: &AttemptView<'_>,
        fresh: &mut Option<ClientBatch>,
        access: &mut dyn FnMut(&dyn ErasedBatch),
    ) -> Result<bool, BatchAccessError> {
        with_objects(&self.0, view, |objects, calls, mask| {
            if objects.current.is_none()
                && let Some(fresh) = fresh.take()
            {
                objects.made_at = calls;
                objects.current = Some(fresh);
            }
            let Some(object) = objects.current.as_ref() else {
                return false;
            };
            object.held.mark_unflushed();
            held(mask, || access(&*object.held.object));
            true
        })
    }
}

impl Single for Option<ErasedDefinition> {
    type Handle = Option<ErasedHandle>;
    type Table = Option<Arc<Table<FromDynFactory, ClientBatch>>>;

    fn register(
        self,
        setup: &mut Setup,
        bit: u8,
    ) -> Result<(Self::Handle, Self::Table), BatchConfigurationError> {
        let Some(ErasedDefinition {
            factory,
            max_wait,
            limit,
        }) = self
        else {
            return Ok((None, None));
        };
        let kind = FromDynFactory {
            factory,
            grouped: max_wait.is_some(),
            sized: limit.sized(),
            capacity: setup.capacity(),
            alert: RetryAlert::default(),
            runtime: Handle::current(),
        };
        let definition = Definition { kind, limit };
        let (handle, table) = match max_wait {
            None => Single::register(definition, setup, bit)?,
            Some(max_wait) => Single::register(definition.max_wait(max_wait), setup, bit)?,
        };
        Ok((Some(handle), Some(table)))
    }
}

/// The set of a client's `definitions`.
///
/// # Errors
///
/// [`BatchConfigurationError::TooManyDefinitions`] for more definitions than
/// an attempt can mark.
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
