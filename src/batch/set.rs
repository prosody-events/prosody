//! The sets of batch definitions that one subscription registers.

use super::table::{Subscription, Table};
use super::{AsyncFactory, AsyncHandle, Definition, Factory, Handle, Now, Opens, Tables};
use std::sync::Arc;
use std::time::Duration;

/// A set of batch definitions for `subscribe_with`: `()`, one [`Definition`],
/// or a flat tuple of up to eight definitions. `subscribe_with` builds the
/// handler from its handles, which come in the same order. A subscription holds at most eight definitions, because an attempt
/// marks the definitions that it used in eight bits.
///
/// Prosody implements this trait, and no other crate can.
pub trait DefinitionSet: Register {}

impl<S: Register> DefinitionSet for S {}

/// The crate-only half of [`DefinitionSet`].
pub(crate) mod sealed {
    use super::{Arc, Subscription, Tables};

    /// Builds the tables and handles of a definition set.
    pub trait Register {
        /// The handles, in the order of the definitions.
        type Handles;

        /// The tables, as a list.
        type Tables: Tables;

        /// Builds one table for each definition.
        fn register(self, subscription: &Arc<Subscription>) -> (Self::Handles, Self::Tables);
    }

    /// One definition, at position `bit` of its set.
    pub trait Single {
        /// The handle of the definition.
        type Handle;

        /// The table of the definition.
        type Table;

        /// Builds the table and the handle.
        fn register(self, subscription: &Arc<Subscription>, bit: u8)
        -> (Self::Handle, Self::Table);
    }
}

use sealed::{Register, Single};

/// Builds the tables and handles of `definitions` for one subscription with
/// `rows` rows. See [`Subscription::new`] for `floor`.
pub(crate) fn register<S: DefinitionSet>(
    definitions: S,
    rows: usize,
    floor: Duration,
) -> (S::Handles, S::Tables) {
    definitions.register(&Subscription::new(rows, floor))
}

impl<F: Factory> Single for Definition<Now<F>> {
    type Handle = Handle<F>;
    type Table = Arc<Table<F, F::Batch>>;

    fn register(self, subscription: &Arc<Subscription>, bit: u8) -> (Handle<F>, Self::Table) {
        let Self(Now(factory)) = self;
        let table = Arc::new(Table::new(factory, subscription, bit));
        (Handle(Arc::clone(&table)), table)
    }
}

impl<F: AsyncFactory> Single for Definition<Opens<F>> {
    type Handle = AsyncHandle<F>;
    type Table = Arc<Table<F, F::Batch>>;

    fn register(self, subscription: &Arc<Subscription>, bit: u8) -> (AsyncHandle<F>, Self::Table) {
        let Self(Opens(factory)) = self;
        let table = Arc::new(Table::new(factory, subscription, bit));
        (AsyncHandle(Arc::clone(&table)), table)
    }
}

impl Register for () {
    type Handles = ();
    type Tables = ();

    fn register(self, _subscription: &Arc<Subscription>) -> ((), ()) {
        ((), ())
    }
}

impl<K> Register for Definition<K>
where
    Self: Single,
    (<Self as Single>::Table, ()): Tables,
{
    type Handles = <Self as Single>::Handle;
    type Tables = (<Self as Single>::Table, ());

    fn register(self, subscription: &Arc<Subscription>) -> (Self::Handles, Self::Tables) {
        let (handle, table) = Single::register(self, subscription, 0);
        (handle, (table, ()))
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

            fn register(self, subscription: &Arc<Subscription>) -> (Self::Handles, Self::Tables) {
                let ($($definition,)+) = self;
                $(let $definition = $definition.register(subscription, $bit);)+
                (($($definition.0,)+), nest!($([$definition.1])+))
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
