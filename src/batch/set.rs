//! The sets of batch definitions that one subscription registers.

use super::error::BatchConfigurationError;
use super::merge::Mergers;
use super::table::{BatchRegistration, Table};
use super::{
    AsyncFactory, AsyncHandle, Batch, Definition, Factory, Handle, Made, Merge, Opened, Shared,
    Tables,
};
use crate::consumer::startup::FlushBudget;
use std::any::type_name;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;
use tracing::info;

/// The most definitions of one subscription, because an attempt marks the
/// definitions that it used in eight bits.
pub(super) const MAX_DEFINITIONS: usize = 8;

/// The most member places of a subscription's mergers. The bound keeps the
/// span links of a group in the default OpenTelemetry link limit.
pub(crate) const MAX_PLACES: usize = 128;

/// A set of batch definitions for `subscribe_with`: `()`, one [`Definition`],
/// or a flat tuple of up to eight definitions. `subscribe_with` builds the
/// handler from its handles, which come in the same order.
///
/// Prosody implements this trait, and no other crate can.
pub trait DefinitionSet: Register {}

impl<S: Register> DefinitionSet for S {}

/// The batch settings of one subscription, from the consumer settings.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BatchSettings {
    /// The rows: one for each attempt that can hold a dispatch permit.
    pub(crate) rows: usize,
    /// The flush budget of the consumer.
    pub(crate) flush_budget: FlushBudget,
    /// The member places of the subscription's mergers.
    pub(crate) places: usize,
    /// Whether each merger runs the group failure path on each group.
    pub(crate) mock: bool,
}

/// The registration of one subscription's definitions.
pub struct Setup {
    subscription: Arc<BatchRegistration>,
    settings: BatchSettings,
    mergers: Mergers,
}

/// The crate-only half of [`DefinitionSet`].
pub(crate) mod sealed {
    use super::{Arc, Batch, BatchConfigurationError, Setup, Table, Tables};

    /// Builds the tables and handles of a definition set.
    pub trait Register {
        /// The handles, in the order of the definitions.
        type Handles;

        /// The tables, as a list.
        type Tables: Tables;

        /// Builds one table for each definition.
        ///
        /// # Errors
        ///
        /// A definition that the batch settings cannot serve.
        fn register(
            self,
            setup: &mut Setup,
        ) -> Result<(Self::Handles, Self::Tables), BatchConfigurationError>;
    }

    /// One definition, at position `bit` of its set.
    pub trait Single {
        /// The handle of the definition.
        type Handle;

        /// The table of the definition.
        type Table;

        /// Builds the table and the handle.
        ///
        /// # Errors
        ///
        /// A definition that the batch settings cannot serve.
        fn register(
            self,
            setup: &mut Setup,
            bit: u8,
        ) -> Result<(Self::Handle, Self::Table), BatchConfigurationError>;
    }

    /// The kind of a definition: how its factory makes an object, and the
    /// handle that it gives.
    pub trait Kind: Send + Sync + Sized + 'static {
        /// The batch type.
        type Batch: Batch;

        /// The handle of a definition of this kind.
        type Handle;

        /// The handle of `table`.
        fn handle(table: &Arc<Table<Self, Self::Batch>>) -> Self::Handle;

        /// Makes an object for a merger's group.
        fn make(
            &self,
        ) -> impl Future<Output = Result<Self::Batch, <Self::Batch as Batch>::Error>> + Send;
    }
}

pub(crate) use sealed::{Kind, Register, Single};

#[cfg(test)]
impl BatchSettings {
    /// Settings of `rows` rows with no member places. A definition with a
    /// linger fails to register with them.
    pub(crate) const fn without_places(rows: usize) -> Self {
        Self {
            rows,
            flush_budget: FlushBudget::DEFAULT,
            places: 0,
            mock: false,
        }
    }
}

impl Setup {
    /// The member places of the subscription's mergers.
    pub(super) fn places(&self) -> usize {
        self.subscription.places()
    }

    /// Checks that a definition with `linger` can form a merger. The linger is
    /// at most the flush budget, and the subscription has at least two member
    /// places.
    fn check_merger<B: Merge>(&self, linger: Duration) -> Result<(), BatchConfigurationError> {
        let budget = self.settings.flush_budget.get();
        if linger > budget {
            return Err(BatchConfigurationError::LingerTooLong { linger, budget });
        }
        let places = self.places();
        if places < 2 {
            return Err(BatchConfigurationError::TooFewPlaces { places });
        }
        info!(
            batch = type_name::<B>(),
            ?linger,
            flush_budget = ?budget,
            places = i64::try_from(places).unwrap_or(i64::MAX),
            "Prosody registered a batch whose objects can share flushes."
        );
        Ok(())
    }
}

impl<F: Factory> Kind for Made<F> {
    type Batch = F::Batch;
    type Handle = Handle<F>;

    fn handle(table: &Arc<Table<Self, F::Batch>>) -> Handle<F> {
        Handle(Arc::clone(table))
    }

    fn make(&self) -> impl Future<Output = Result<F::Batch, <F::Batch as Batch>::Error>> + Send {
        ready(Ok(self.0.make()))
    }
}

impl<F: AsyncFactory> Kind for Opened<F> {
    type Batch = F::Batch;
    type Handle = AsyncHandle<F>;

    fn handle(table: &Arc<Table<Self, F::Batch>>) -> AsyncHandle<F> {
        AsyncHandle(Arc::clone(table))
    }

    fn make(&self) -> impl Future<Output = Result<F::Batch, <F::Batch as Batch>::Error>> + Send {
        self.0.open()
    }
}

impl<K: Kind> Single for Definition<K> {
    type Handle = K::Handle;
    type Table = Arc<Table<K, K::Batch>>;

    fn register(
        self,
        setup: &mut Setup,
        bit: u8,
    ) -> Result<(K::Handle, Self::Table), BatchConfigurationError> {
        let Self { kind, limit } = self;
        let table = Arc::new(Table::new(kind, &setup.subscription, bit, limit, None));
        Ok((K::handle(&table), table))
    }
}

impl<K: Kind<Batch: Merge>> Single for Definition<Shared<K>> {
    type Handle = K::Handle;
    type Table = Arc<Table<K, K::Batch>>;

    fn register(
        self,
        setup: &mut Setup,
        bit: u8,
    ) -> Result<(K::Handle, Self::Table), BatchConfigurationError> {
        let Self {
            kind: Shared { kind, linger },
            limit,
        } = self;
        setup.check_merger::<K::Batch>(linger)?;
        let Setup {
            subscription,
            settings,
            mergers,
        } = setup;
        let table = mergers.open(linger, settings.mock, subscription, |merger| {
            Arc::new(Table::new(kind, subscription, bit, limit, Some(merger)))
        });
        Ok((K::handle(&table), table))
    }
}

impl Register for () {
    type Handles = ();
    type Tables = ();

    fn register(self, _setup: &mut Setup) -> Result<((), ()), BatchConfigurationError> {
        Ok(((), ()))
    }
}

impl<K> Register for Definition<K>
where
    Self: Single,
    (<Self as Single>::Table, ()): Tables,
{
    type Handles = <Self as Single>::Handle;
    type Tables = (<Self as Single>::Table, ());

    fn register(
        self,
        setup: &mut Setup,
    ) -> Result<(Self::Handles, Self::Tables), BatchConfigurationError> {
        let (handle, table) = Single::register(self, setup, 0)?;
        Ok((handle, (table, ())))
    }
}

/// Nests a flat list of bracketed items into the list `(a, (b, ()))`, in type
/// or value position.
macro_rules! nest {
    () => { () };
    ([$($head:tt)*] $($tail:tt)*) => { ($($head)*, nest!($($tail)*)) };
}

/// Implements [`Register`] for flat tuples of single definitions.
macro_rules! tuples {
    ($(($($set:ident $definition:ident $bit:literal),+))+) => {$(
        impl<$($set: Single),+> Register for ($($set,)+)
        where
            nest!($([$set::Table])+): Tables,
        {
            type Handles = ($($set::Handle,)+);
            type Tables = nest!($([$set::Table])+);

            fn register(
                self,
                setup: &mut Setup,
            ) -> Result<(Self::Handles, Self::Tables), BatchConfigurationError> {
                let ($($definition,)+) = self;
                $(let $definition = $definition.register(setup, $bit)?;)+
                Ok((($($definition.0,)+), nest!($([$definition.1])+)))
            }
        }
    )+};
}

tuples! {
    (A a 0)
    (A a 0, B b 1)
    (A a 0, B b 1, C c 2)
    (A a 0, B b 1, C c 2, D d 3)
    (A a 0, B b 1, C c 2, D d 3, E e 4)
    (A a 0, B b 1, C c 2, D d 3, E e 4, F f 5)
    (A a 0, B b 1, C c 2, D d 3, E e 4, F f 5, G g 6)
    (A a 0, B b 1, C c 2, D d 3, E e 4, F f 5, G g 6, H h 7)
}

/// Builds the tables, handles, and mergers of `definitions` for one
/// subscription with `settings`. Each merge task starts on the current runtime.
///
/// # Errors
///
/// [`BatchConfigurationError::LingerTooLong`] for a linger above the flush
/// budget, and [`BatchConfigurationError::TooFewPlaces`] for a linger in a
/// subscription with fewer than two member places.
pub(crate) fn register<S: DefinitionSet>(
    definitions: S,
    settings: BatchSettings,
) -> Result<(S::Handles, S::Tables, Mergers), BatchConfigurationError> {
    let mut setup = Setup {
        subscription: BatchRegistration::new(settings.rows, settings.places),
        settings,
        mergers: Mergers::new(settings.flush_budget),
    };
    let (handles, tables) = definitions.register(&mut setup)?;
    Ok((handles, tables, setup.mergers))
}
