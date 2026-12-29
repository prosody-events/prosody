//! A memory store that records its operations and can fail its slab reads.

use crate::Key;
use crate::consumer::middleware::tests::test_support::faults::FailableStoreError;
use crate::timers::datetime::CompactDateTime;
use crate::timers::slab::{Slab, SlabId};
use crate::timers::store::adapter::TableAdapter;
use crate::timers::store::memory::InMemoryTriggerStore;
use crate::timers::store::operations::TriggerOperations;
use crate::timers::store::{Segment, SegmentVersion, StoredSegment};
use crate::timers::{TimerType, Trigger};
use futures::{Stream, StreamExt, TryStreamExt, stream};
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::convert::Infallible;
use std::mem::take;
use std::ops::RangeInclusive;
use std::sync::Arc;

/// Wraps the memory store. Clones share the record and the faults.
#[derive(Clone)]
pub(crate) struct Recorded {
    inner: InMemoryTriggerStore,
    /// The names of the operations since the last [`take`](Self::take).
    calls: Arc<Mutex<Vec<&'static str>>>,
    /// How many reads of the slab index fail before one succeeds.
    failures: Arc<Mutex<usize>>,
}

impl Recorded {
    /// A store for `segment` whose first `failures` reads of the slab index
    /// fail.
    pub(crate) fn store(segment: Segment, failures: usize) -> TableAdapter<Self> {
        TableAdapter::new(Self {
            inner: InMemoryTriggerStore::new(segment),
            calls: Arc::default(),
            failures: Arc::new(Mutex::new(failures)),
        })
    }

    /// Takes the sorted names of the trigger operations since the last call.
    /// It skips the operations on segments and slab metadata.
    pub(crate) fn take(&self) -> Vec<&'static str> {
        let mut calls = take(&mut *self.calls.lock());
        calls.retain(|call| call.contains("trigger") || call.contains("key"));
        calls.sort_unstable();
        calls
    }

    fn record(&self, call: &'static str) {
        self.calls.lock().push(call);
    }
}

/// Delegates each operation to the memory store and records its name.
macro_rules! delegate {
    ($(async fn $name:ident($($arg:ident: $ty:ty),*) -> $out:ty;)*) => {$(
        async fn $name(&self, $($arg: $ty),*) -> Result<$out, Self::Error> {
            self.record(stringify!($name));
            let Ok(out) = self.inner.$name($($arg),*).await;
            Ok(out)
        }
    )*};
    ($(fn $name:ident($($arg:ident: $ty:ty),*) -> $item:ty;)*) => {$(
        fn $name<'a>(
            &'a self,
            $($arg: $ty),*
        ) -> impl Stream<Item = Result<$item, Self::Error>> + Send + use<'a> {
            self.record(stringify!($name));
            self.inner.$name($($arg),*).map_err(FailableStoreError::Inner)
        }
    )*};
}

impl TriggerOperations for Recorded {
    type Error = FailableStoreError<Infallible>;

    delegate! {
        async fn insert_segment() -> ();
        async fn get_segment() -> Option<StoredSegment>;
        async fn update_segment_version(version: SegmentVersion) -> ();
        async fn delete_segment() -> ();
        async fn insert_slab(slab: Slab) -> ();
        async fn delete_slab(slab_id: SlabId) -> ();
        async fn set_slab_watermark(watermark: Option<SlabId>) -> ();
        async fn batch_insert_slab_with_watermark(
            slab: Slab, watermark: Option<SlabId>
        ) -> ();
        async fn insert_slab_trigger(slab: Slab, trigger: Trigger) -> ();
        async fn delete_slab_trigger(
            slab: &Slab, timer_type: TimerType, key: &Key, time: CompactDateTime
        ) -> ();
        async fn clear_slab_triggers(slab: &Slab) -> ();
        async fn upsert_key_trigger(trigger: Trigger) -> ();
        async fn delete_key_trigger(
            timer_type: TimerType, key: &Key, time: CompactDateTime
        ) -> ();
        async fn clear_key_triggers(timer_type: TimerType, key: &Key) -> ();
        async fn clear_and_schedule_key(
            trigger: Trigger
        ) -> SmallVec<[CompactDateTime; 1]>;
        async fn clear_key_triggers_all_types(key: &Key) -> ();
        async fn current_trigger(
            key: &Key, time: CompactDateTime, timer_type: TimerType
        ) -> Option<Trigger>;
    }

    delegate! {
        fn get_slab_triggers(slab: &'a Slab, timer_type: TimerType) -> Trigger;
        fn get_key_times(timer_type: TimerType, key: &'a Key) -> CompactDateTime;
        fn get_key_triggers(timer_type: TimerType, key: &'a Key) -> Trigger;
        fn get_key_triggers_all_types(key: &'a Key) -> Trigger;
    }

    fn segment(&self) -> &Segment {
        self.inner.segment()
    }

    fn get_slabs(&self) -> impl Stream<Item = Result<SlabId, Self::Error>> + Send + use<'_> {
        self.record("get_slabs");
        self.inner.get_slabs().map_err(FailableStoreError::Inner)
    }

    fn get_slab_triggers_all_types(
        &self,
        slab: Slab,
    ) -> impl Stream<Item = Result<Trigger, Self::Error>> + Send + use<'_> {
        self.record("get_slab_triggers_all_types");
        let triggers = self.inner.get_slab_triggers_all_types(slab);
        triggers.map_err(FailableStoreError::Inner)
    }

    fn get_slab_range(
        &self,
        range: RangeInclusive<SlabId>,
    ) -> impl Stream<Item = Result<SlabId, Self::Error>> + Send + use<'_> {
        let mut failures = self.failures.lock();
        let fault = failures.checked_sub(1).map(|left| {
            *failures = left;
            Err(FailableStoreError::Transient)
        });
        let slabs = self.inner.get_slab_range(range);
        stream::iter(fault).chain(slabs.map_err(FailableStoreError::Inner))
    }
}
