//! A memory store whose calls fail or stall when a test asks for it.

use crate::Key;
use crate::error::{ClassifyError, ErrorCategory};
use crate::timers::datetime::CompactDateTime;
use crate::timers::slab::{Slab, SlabId};
use crate::timers::store::memory::InMemoryTriggerStore;
use crate::timers::store::operations::TriggerOperations;
use crate::timers::store::{Segment, SegmentVersion, StoredSegment};
use crate::timers::{TimerType, Trigger};
use futures::{Stream, StreamExt};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen};
use std::convert::Infallible;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;
use strum::VariantArray;
use thiserror::Error;
use tokio::time::sleep;

/// How long a stalled call waits before it runs.
pub(crate) const STALL: Duration = Duration::from_secs(3);

/// What happens to one store call.
#[derive(Clone, Copy, Debug, VariantArray)]
pub(crate) enum Fault {
    None,
    /// The call fails and changes nothing.
    Refused,
    /// The call succeeds, but its caller gets an error.
    ReplyLost,
    /// The call runs after [`STALL`], unless its caller drops it first.
    Stalled,
}

/// A memory store that takes one fault from `faults` for each write or point
/// read. The stream reads never fail.
#[derive(Clone, Debug)]
pub(crate) struct FaultyStore {
    pub(crate) inner: InMemoryTriggerStore,
    pub(crate) faults: Arc<Mutex<Vec<Fault>>>,
}

impl FaultyStore {
    async fn call<R>(
        &self,
        call: impl Future<Output = Result<R, Infallible>> + Send,
    ) -> Result<R, FaultError> {
        let fault = self.faults.lock().pop().unwrap_or(Fault::None);
        match fault {
            Fault::Refused => return Err(FaultError),
            Fault::Stalled => sleep(STALL).await,
            Fault::None | Fault::ReplyLost => {}
        }
        let Ok(reply) = call.await;
        if matches!(fault, Fault::ReplyLost) {
            return Err(FaultError);
        }
        Ok(reply)
    }
}

impl TriggerOperations for FaultyStore {
    type Error = FaultError;

    fn segment(&self) -> &Segment {
        self.inner.segment()
    }

    async fn insert_segment(&self) -> Result<(), FaultError> {
        self.call(self.inner.insert_segment()).await
    }

    async fn get_segment(&self) -> Result<Option<StoredSegment>, FaultError> {
        self.call(self.inner.get_segment()).await
    }

    async fn update_segment_version(&self, version: SegmentVersion) -> Result<(), FaultError> {
        self.call(self.inner.update_segment_version(version)).await
    }

    async fn delete_segment(&self) -> Result<(), FaultError> {
        self.call(self.inner.delete_segment()).await
    }

    fn get_slabs(&self) -> impl Stream<Item = Result<SlabId, FaultError>> + Send + use<'_> {
        self.inner.get_slabs().map(read)
    }

    fn get_slab_range(
        &self,
        range: RangeInclusive<SlabId>,
    ) -> impl Stream<Item = Result<SlabId, FaultError>> + Send + use<'_> {
        self.inner.get_slab_range(range).map(read)
    }

    async fn insert_slab(&self, slab: Slab) -> Result<(), FaultError> {
        self.call(self.inner.insert_slab(slab)).await
    }

    async fn delete_slab(&self, slab_id: SlabId) -> Result<(), FaultError> {
        self.call(self.inner.delete_slab(slab_id)).await
    }

    async fn set_slab_watermark(&self, watermark: Option<SlabId>) -> Result<(), FaultError> {
        self.call(self.inner.set_slab_watermark(watermark)).await
    }

    async fn batch_insert_slab_with_watermark(
        &self,
        slab: Slab,
        watermark: Option<SlabId>,
    ) -> Result<(), FaultError> {
        let write = self.inner.batch_insert_slab_with_watermark(slab, watermark);
        self.call(write).await
    }

    fn get_slab_triggers<'a>(
        &'a self,
        slab: &'a Slab,
        timer_type: TimerType,
    ) -> impl Stream<Item = Result<Trigger, FaultError>> + Send + use<'a> {
        self.inner.get_slab_triggers(slab, timer_type).map(read)
    }

    fn get_slab_triggers_all_types(
        &self,
        slab: Slab,
    ) -> impl Stream<Item = Result<Trigger, FaultError>> + Send + use<'_> {
        self.inner.get_slab_triggers_all_types(slab).map(read)
    }

    async fn insert_slab_trigger(&self, slab: Slab, trigger: Trigger) -> Result<(), FaultError> {
        self.call(self.inner.insert_slab_trigger(slab, trigger))
            .await
    }

    async fn delete_slab_trigger(
        &self,
        slab: &Slab,
        timer_type: TimerType,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<(), FaultError> {
        let write = self.inner.delete_slab_trigger(slab, timer_type, key, time);
        self.call(write).await
    }

    async fn clear_slab_triggers(&self, slab: &Slab) -> Result<(), FaultError> {
        self.call(self.inner.clear_slab_triggers(slab)).await
    }

    fn get_key_times<'a>(
        &'a self,
        timer_type: TimerType,
        key: &'a Key,
    ) -> impl Stream<Item = Result<CompactDateTime, FaultError>> + Send + use<'a> {
        self.inner.get_key_times(timer_type, key).map(read)
    }

    fn get_key_triggers<'a>(
        &'a self,
        timer_type: TimerType,
        key: &'a Key,
    ) -> impl Stream<Item = Result<Trigger, FaultError>> + Send + use<'a> {
        self.inner.get_key_triggers(timer_type, key).map(read)
    }

    fn get_key_triggers_all_types<'a>(
        &'a self,
        key: &'a Key,
    ) -> impl Stream<Item = Result<Trigger, FaultError>> + Send + use<'a> {
        self.inner.get_key_triggers_all_types(key).map(read)
    }

    async fn upsert_key_trigger(&self, trigger: Trigger) -> Result<(), FaultError> {
        self.call(self.inner.upsert_key_trigger(trigger)).await
    }

    async fn delete_key_trigger(
        &self,
        timer_type: TimerType,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<(), FaultError> {
        self.call(self.inner.delete_key_trigger(timer_type, key, time))
            .await
    }

    async fn clear_key_triggers(&self, timer_type: TimerType, key: &Key) -> Result<(), FaultError> {
        self.call(self.inner.clear_key_triggers(timer_type, key))
            .await
    }

    async fn clear_and_schedule_key(
        &self,
        trigger: Trigger,
        replaced: &mut (impl Extend<CompactDateTime> + Send),
    ) -> Result<(), FaultError> {
        let write = self.inner.clear_and_schedule_key(trigger, replaced);
        self.call(write).await
    }

    async fn clear_key_triggers_all_types(&self, key: &Key) -> Result<(), FaultError> {
        self.call(self.inner.clear_key_triggers_all_types(key))
            .await
    }

    async fn current_trigger(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<Option<Trigger>, FaultError> {
        self.call(self.inner.current_trigger(key, time, timer_type))
            .await
    }
}

impl Arbitrary for Fault {
    fn arbitrary(g: &mut Gen) -> Self {
        let fault = g.choose(Self::VARIANTS).copied();
        fault.filter(|_| bool::arbitrary(g)).unwrap_or(Self::None)
    }
}

/// An item of a stream read, which never fails.
fn read<R>(item: Result<R, Infallible>) -> Result<R, FaultError> {
    item.map_err(|error| match error {})
}

#[derive(Debug, Error)]
#[error("the test failed this store call")]
pub(crate) struct FaultError;

impl ClassifyError for FaultError {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Transient
    }
}
