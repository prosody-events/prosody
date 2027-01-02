//! Combine the timer index with deliveries that the scheduler still owns.

use super::{CompactDateTime, Key, TimerManager, TimerManagerError, TimerType, TriggerStore};
use crate::timers::active::Listed;
use crate::timers::store::adapter::TableAdapter;
use crate::timers::store::cassandra::{
    CassandraTriggerStore, CassandraTriggerStoreError, query_times,
};
use futures::{TryFutureExt, try_join};

impl TimerManager<TableAdapter<CassandraTriggerStore>> {
    pub(crate) async fn query_times(
        &self,
        key: &Key,
        timer_type: TimerType,
    ) -> Result<Vec<CompactDateTime>, TimerManagerError<CassandraTriggerStoreError>> {
        listed_times(
            self,
            key,
            timer_type,
            query_times(self.0.store.operations(), timer_type, key),
        )
        .await
    }
}

pub(super) async fn listed_times<
    T: TriggerStore,
    F: Future<Output = Result<Vec<CompactDateTime>, T::Error>> + Send,
>(
    manager: &TimerManager<T>,
    key: &Key,
    timer_type: TimerType,
    rows: F,
) -> Result<Vec<CompactDateTime>, TimerManagerError<T::Error>> {
    let stored = rows.map_err(TimerManagerError::Store);
    let listed = manager.0.scheduler.list(key.clone(), timer_type).err_into();
    let (mut times, listed) = try_join!(stored, listed)?;

    times.extend(listed.iter().map(|&(time, _)| time));
    times.retain(|&time| !listed.contains(&(time, Listed::Firing { again: false })));
    times.sort_unstable();
    times.dedup();
    Ok(times)
}
