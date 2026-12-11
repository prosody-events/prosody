//! The definitions and handles of client batches, and the erased definition
//! set of one subscription.

use super::{BatchMethods, ClientBatch, DynFactory, ErasedBatchError, Origin};
use crate::batch::error::BatchConfigurationError;
use crate::batch::method::Scope;
use crate::batch::set::{Kind, MAX_DEFINITIONS, Register, Setup, Single, Source};
use crate::batch::table::Table;
use crate::batch::{Definition, Limit};
use crate::error::{RetryAlert, log_at};
use std::array::from_fn;
use std::fmt::{self, Debug, Formatter};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Handle;
use tracing::Instrument;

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

/// A batch definition of a language client: its name, its factory, its
/// `max_wait`, and its limits. See [`Definition`] for the registration rule.
pub struct ErasedDefinition {
    name: Arc<str>,
    factory: Box<dyn DynFactory>,
    max_wait: Option<Duration>,
    limit: Limit<ClientBatch>,
}

/// The definition kind of a client factory. It makes the objects of a
/// definition, and checks each one. It stays `pub`, because the sealed
/// definition traits name it in an associated type.
pub struct FromDynFactory {
    /// What the objects of the definition share: the name, the runtime of
    /// the registration, the mock mode, and the alert of a failed size read.
    origin: Arc<Origin>,
    factory: Box<dyn DynFactory>,
    grouped: bool,
    sized: bool,
    /// The group capacity of the subscription: the most members of a group.
    capacity: usize,
    alert: RetryAlert,
}

/// Proof that a subscription registered a client definition. Only the
/// erased client's `subscribe_with` makes it.
#[derive(Clone)]
pub struct ErasedHandle(pub(super) Arc<Table<FromDynFactory, ClientBatch>>);

impl ErasedDefinition {
    /// A definition whose `factory` makes the group objects of its group
    /// flushes and the objects of its async accesses. Errors, logs, and spans
    /// call the batch `name`, such as the class name of the client's object.
    /// `keys` are the option keys that the user gave, and `max_wait`,
    /// `max_size`, and `max_messages` are the values of those keys.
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
        name: &str,
        factory: Box<dyn DynFactory>,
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
            limit = limit.with_size_read(size, ClientBatch::size);
        }
        if let Some(messages) = max_messages {
            limit = limit.with_messages(messages);
        }
        Ok(Self {
            name: Arc::from(name),
            factory,
            max_wait,
            limit,
        })
    }

    /// The name of the batch.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
}

impl FromDynFactory {
    /// Makes an object in `scope` with the client factory, on a task of its
    /// own, in the caller's span. The task runs to its end, so an object that
    /// no lease waits for drops in the task and ends by the rule of
    /// [`DynBatch::abort`](super::DynBatch::abort).
    pub(super) async fn spawn_make(&self, scope: Scope) -> Result<ClientBatch, ErasedBatchError> {
        let made = self.factory.make();
        let (origin, capacity) = (Arc::clone(&self.origin), self.capacity);
        let task = self.origin.runtime.spawn(
            async move {
                let object = made.await?;
                Ok(ClientBatch::new(object, &origin, scope, capacity))
            }
            .in_current_span(),
        );
        let batch = task
            .await
            .unwrap_or_else(|error| Err(ErasedBatchError::stopped(error)))?;
        self.check(batch, scope)
    }

    /// Checks that `batch` has each method that the definition needs. An
    /// object that lacks one fails `Transient`. It then ends by the rule of
    /// [`DynBatch::abort`](super::DynBatch::abort). The first such object that an attempt makes logs
    /// at error, and each later one at warn. The group logs the error of a
    /// group object.
    fn check(&self, batch: ClientBatch, scope: Scope) -> Result<ClientBatch, ErasedBatchError> {
        let methods = batch.held.methods;
        methods.check(self.grouped, self.sized).map_err(|error| {
            if scope == Scope::Own {
                log_at!(
                    self.alert.once(),
                    batch = &*self.origin.name,
                    %error,
                    "A batch object of a language client lacks a method that its definition \
                     needs, so its event fails and Prosody retries it. Add the method to each \
                     object that the factory returns."
                );
            }
            ErasedBatchError::MissingMethod(error)
        })?;
        Ok(batch)
    }
}

impl Kind for FromDynFactory {
    type Batch = ClientBatch;

    fn name(&self) -> Arc<str> {
        Arc::clone(&self.origin.name)
    }
}

impl Source for FromDynFactory {
    type Handle = ErasedHandle;

    fn handle(table: &Arc<Table<Self, ClientBatch>>) -> ErasedHandle {
        ErasedHandle(Arc::clone(table))
    }

    async fn make(&self) -> Result<ClientBatch, ErasedBatchError> {
        self.spawn_make(Scope::Group).await
    }
}

impl Debug for ErasedDefinition {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ErasedDefinition").field(&self.name).finish()
    }
}

impl Debug for ErasedHandle {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ErasedHandle").field(self.0.name()).finish()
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
            name,
            factory,
            max_wait,
            limit,
        }) = self
        else {
            return Ok((None, None));
        };
        let origin = Origin {
            name,
            runtime: Handle::current(),
            mock: setup.mock(),
            size_failed: RetryAlert::default(),
        };
        let kind = FromDynFactory {
            origin: Arc::new(origin),
            factory,
            grouped: max_wait.is_some(),
            sized: limit.sized(),
            capacity: setup.capacity(),
            alert: RetryAlert::default(),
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
