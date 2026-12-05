//! The sets of batch definitions that one subscription registers.

use super::error::BatchConfigurationError;
use super::lane::{Lane, Lanes, serve};
use super::table::{Subscription, Table};
use super::{
    AsyncFactory, AsyncHandle, Batch, Definition, Factory, Handle, Lingers, Merge, Now, Opens,
    Tables,
};
use std::any::type_name;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::info;

/// A set of batch definitions for `subscribe_with`: `()`, one [`Definition`],
/// or a flat tuple of up to eight definitions. `subscribe_with` builds the
/// handler from its handles, which come in the same order. A subscription holds at most eight definitions, because an attempt
/// marks the definitions that it used in eight bits.
///
/// Prosody implements this trait, and no other crate can.
pub trait DefinitionSet: Register {}

impl<S: Register> DefinitionSet for S {}

/// The layout of one subscription's batches, from the consumer settings.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Layout {
    /// The rows: one for each attempt that can hold a dispatch permit.
    pub(crate) rows: usize,
    /// The handler timeout.
    pub(crate) timeout: Duration,
    /// The stall threshold.
    pub(crate) stall: Duration,
    /// The member places of the subscription's lanes. Below two, no lane
    /// forms.
    pub(crate) places: usize,
    /// Whether each lane runs the group failure path on each flight.
    pub(crate) mock: bool,
}

/// The registration of one subscription's definitions.
pub struct Setup {
    subscription: Arc<Subscription>,
    layout: Layout,
    lanes: Lanes,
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
        /// A definition that the layout cannot serve.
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
        /// A definition that the layout cannot serve.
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

        /// Makes an object for a lane's group.
        fn make(
            &self,
        ) -> impl Future<Output = Result<Self::Batch, <Self::Batch as Batch>::Error>> + Send;
    }
}

pub(crate) use sealed::{Kind, Register, Single};

/// Builds the tables, handles, and lanes of `definitions` for one
/// subscription with `layout`. Each lane task starts on the current runtime.
///
/// # Errors
///
/// [`BatchConfigurationError::Linger`] for a linger above the lane limit.
pub(crate) fn register<S: DefinitionSet>(
    definitions: S,
    layout: Layout,
) -> Result<(S::Handles, S::Tables, Lanes), BatchConfigurationError> {
    let places = if layout.places < 2 { 0 } else { layout.places };
    let mut setup = Setup {
        subscription: Subscription::new(layout.rows, places),
        layout,
        lanes: Lanes::new(CancellationToken::new(), layout.lane_limit()),
    };
    let (handles, tables) = definitions.register(&mut setup)?;
    Ok((handles, tables, setup.lanes))
}

impl Layout {
    /// The time that a flight has beyond its linger, and the phase floor:
    /// a quarter of the smaller of the timeout and the rest of the stall
    /// threshold. A linger is at most this long.
    pub(crate) fn lane_limit(&self) -> Duration {
        self.timeout.min(self.stall.saturating_sub(self.timeout)) / 4
    }
}

#[cfg(test)]
impl Layout {
    /// A layout of `rows` rows whose subscription forms no lane.
    pub(crate) const fn alone(rows: usize) -> Self {
        Self {
            rows,
            timeout: Duration::from_secs(60),
            stall: Duration::from_secs(300),
            places: 0,
            mock: false,
        }
    }
}

impl Setup {
    /// The table of `kind` at position `bit`, with its `lane`.
    fn table<K, B: Batch>(&self, kind: K, bit: u8, lane: Option<Arc<Lane<B>>>) -> Arc<Table<K, B>> {
        Arc::new(Table::new(kind, &self.subscription, bit, lane))
    }

    /// The lane of a definition whose objects share flushes. No lane forms
    /// when the subscription has fewer than two member places.
    fn lane<B: Merge>(
        &self,
        linger: Duration,
    ) -> Result<Option<Arc<Lane<B>>>, BatchConfigurationError> {
        let Layout {
            timeout,
            stall,
            mock,
            ..
        } = self.layout;
        let limit = self.layout.lane_limit();
        if linger > limit {
            return Err(BatchConfigurationError::Linger {
                linger,
                timeout,
                stall,
            });
        }
        let places = self.subscription.places();
        info!(
            batch = type_name::<B>(),
            ?linger,
            lane_limit = ?limit,
            places,
            "A batch whose objects share flushes subscribed. When places is below two, no lane \
             forms, and each object flushes alone."
        );
        Ok((places >= 2).then(|| {
            let close = self.lanes.token();
            Lane::new(linger, limit, mock, &self.subscription, close)
        }))
    }
}

impl<F: Factory> Kind for Now<F> {
    type Batch = F::Batch;
    type Handle = Handle<F>;

    fn handle(table: &Arc<Table<Self, F::Batch>>) -> Handle<F> {
        Handle(Arc::clone(table))
    }

    fn make(&self) -> impl Future<Output = Result<F::Batch, <F::Batch as Batch>::Error>> + Send {
        ready(Ok(self.0.make()))
    }
}

impl<F: AsyncFactory> Kind for Opens<F> {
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
        let table = setup.table(self.0, bit, None);
        Ok((K::handle(&table), table))
    }
}

impl<K: Kind<Batch: Merge>> Single for Definition<Lingers<K>> {
    type Handle = K::Handle;
    type Table = Arc<Table<K, K::Batch>>;

    fn register(
        self,
        setup: &mut Setup,
        bit: u8,
    ) -> Result<(K::Handle, Self::Table), BatchConfigurationError> {
        let Self(Lingers { kind, linger }) = self;
        let lane = setup.lane(linger)?;
        let table = setup.table(kind, bit, lane.clone());
        if let Some(lane) = lane {
            setup
                .lanes
                .push(tokio::spawn(serve(lane, Arc::clone(&table))));
        }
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
