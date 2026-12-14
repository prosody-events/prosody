//! The sets of batch definitions that one subscription registers.

use super::error::BatchConfigurationError;
use super::merge::Mergers;
use super::table::{BatchRegistration, Table};
use super::{
    AsyncFactory, AsyncHandle, Batch, Definition, Factory, FromAsyncFactory, FromFactory, Grouped,
    Handle, Merge, Tables,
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

/// The largest group capacity of a subscription. The bound keeps the span
/// links of a group in the default OpenTelemetry link limit.
pub(crate) const MAX_GROUP_CAPACITY: usize = 128;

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
    /// The group capacity of the subscription: the most members of its
    /// groups together.
    pub(crate) capacity: usize,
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
    use super::{Arc, Batch, BatchConfigurationError, Setup, Table, Tables, type_name};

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

    /// The kind of a definition, which names the batch type of its objects.
    pub trait Kind: Send + Sync + Sized + 'static {
        /// The batch type.
        type Batch: Batch;

        /// The name of the batch in errors, logs, and spans. The default is
        /// the name of the batch type.
        fn name(&self) -> Arc<str> {
            Arc::from(type_name::<Self::Batch>())
        }
    }

    /// The kind of a definition that a table holds: how its factory makes an
    /// object, and the handle that it gives.
    pub trait Source: Kind {
        /// The handle of a definition of this kind.
        type Handle;

        /// The handle of `table`.
        fn handle(table: &Arc<Table<Self, Self::Batch>>) -> Self::Handle;

        /// Makes an object for a group.
        fn make(
            &self,
        ) -> impl Future<Output = Result<Self::Batch, <Self::Batch as Batch>::Error>> + Send;
    }
}

pub(crate) use sealed::{Kind, Register, Single, Source};

#[cfg(test)]
impl BatchSettings {
    /// Settings of `rows` rows with no group capacity. A definition with a
    /// `max_wait` fails to register with them.
    pub(crate) const fn without_groups(rows: usize) -> Self {
        Self {
            rows,
            flush_budget: FlushBudget::DEFAULT,
            capacity: 0,
            mock: false,
        }
    }
}

impl Setup {
    /// The group capacity of the subscription.
    pub(super) fn capacity(&self) -> usize {
        self.subscription.capacity()
    }

    /// Whether the subscription runs in mock mode.
    pub(super) fn mock(&self) -> bool {
        self.settings.mock
    }

    /// Checks that a definition with `max_wait` can flush in groups. The wait
    /// is at most the flush budget, and the group capacity is at least two.
    fn check_group(&self, batch: &str, max_wait: Duration) -> Result<(), BatchConfigurationError> {
        let budget = self.settings.flush_budget.get();
        if max_wait > budget {
            return Err(BatchConfigurationError::MaxWaitTooLong { max_wait, budget });
        }
        let capacity = self.capacity();
        if capacity < 2 {
            return Err(BatchConfigurationError::GroupCapacityTooSmall { capacity });
        }
        info!(
            batch,
            ?max_wait,
            flush_budget = ?budget,
            group_capacity = i64::try_from(capacity).unwrap_or(i64::MAX),
            "Prosody registered a batch whose objects can flush in a group."
        );
        Ok(())
    }
}

impl<F: Factory> Kind for FromFactory<F> {
    type Batch = F::Batch;
}

impl<F: AsyncFactory> Kind for FromAsyncFactory<F> {
    type Batch = F::Batch;
}

impl<K: Source> Kind for Grouped<K> {
    type Batch = K::Batch;
}

impl<F: Factory> Source for FromFactory<F> {
    type Handle = Handle<F>;

    fn handle(table: &Arc<Table<Self, F::Batch>>) -> Handle<F> {
        Handle(Arc::clone(table))
    }

    fn make(&self) -> impl Future<Output = Result<F::Batch, <F::Batch as Batch>::Error>> + Send {
        ready(Ok(self.0.make()))
    }
}

impl<F: AsyncFactory> Source for FromAsyncFactory<F> {
    type Handle = AsyncHandle<F>;

    fn handle(table: &Arc<Table<Self, F::Batch>>) -> AsyncHandle<F> {
        AsyncHandle(Arc::clone(table))
    }

    fn make(&self) -> impl Future<Output = Result<F::Batch, <F::Batch as Batch>::Error>> + Send {
        self.0.make()
    }
}

impl<K: Source> Single for Definition<K> {
    type Handle = K::Handle;
    type Table = Arc<Table<K, K::Batch>>;

    fn register(
        self,
        setup: &mut Setup,
        bit: u8,
    ) -> Result<(K::Handle, Self::Table), BatchConfigurationError> {
        let Self { kind, limit } = self;
        let name = kind.name();
        let table = Arc::new(Table::new(
            kind,
            name,
            &setup.subscription,
            bit,
            limit,
            None,
        ));
        Ok((K::handle(&table), table))
    }
}

impl<K: Source<Batch: Merge>> Single for Definition<Grouped<K>> {
    type Handle = K::Handle;
    type Table = Arc<Table<K, K::Batch>>;

    fn register(
        self,
        setup: &mut Setup,
        bit: u8,
    ) -> Result<(K::Handle, Self::Table), BatchConfigurationError> {
        let Self {
            kind: Grouped { kind, max_wait },
            limit,
        } = self;
        let name = kind.name();
        setup.check_group(&name, max_wait)?;
        let Setup {
            subscription,
            settings,
            mergers,
        } = setup;
        let table = mergers.open(
            Arc::clone(&name),
            max_wait,
            settings.mock,
            subscription,
            |merger| {
                Arc::new(Table::new(
                    kind,
                    name,
                    subscription,
                    bit,
                    limit,
                    Some(merger),
                ))
            },
        );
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

impl<K: Kind> Register for Definition<K>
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
/// [`BatchConfigurationError::MaxWaitTooLong`] for a `max_wait` above the
/// flush budget, and [`BatchConfigurationError::GroupCapacityTooSmall`] for a
/// `max_wait` in a subscription whose group capacity is below two.
pub(crate) fn register<S: DefinitionSet>(
    definitions: S,
    settings: BatchSettings,
) -> Result<(S::Handles, S::Tables, Mergers), BatchConfigurationError> {
    let mut setup = Setup {
        subscription: BatchRegistration::new(settings.rows, settings.capacity),
        settings,
        mergers: Mergers::new(settings.flush_budget),
    };
    let (handles, tables) = definitions.register(&mut setup)?;
    Ok((handles, tables, setup.mergers))
}
