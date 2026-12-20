//! A send returns the coordinates of each record in call order, whatever the
//! order of the deliveries.

use super::{Owner, PARTITIONS, Script, partition_of, pool, record};
use crate::{Offset, Topic};
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Builder;

/// Each slot holds the coordinates of its own record. The partition of a
/// record follows its key, and its offset is the count of earlier records of
/// that partition in call order. Deliveries complete in the order of random
/// delays, so a send that returns them in another order, or enqueues out of
/// call order, fails.
///
/// Falsify: wait for the deliveries in reverse, or enqueue the records in
/// reverse.
#[quickcheck]
fn slots_keep_call_order(sends: Vec<(u8, Option<u8>)>, delays: Vec<u8>) -> Result<()> {
    let runtime = Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?;
    runtime.block_on(async {
        let delays = delays
            .into_iter()
            .map(|ms| Duration::from_millis(ms.into()));
        let script = Arc::new(Script::with_delays(delays.collect()));
        let transactions = pool(1, &script)?;
        let topic = Topic::from("orders");
        let records = sends
            .into_iter()
            .map(|(key, size)| {
                let key = "k".repeat(usize::from(key % 8) + 1);
                record(topic, &key, size.map(usize::from))
            })
            .collect::<Vec<_>>();

        let reservation = transactions.reserve(&records).await?;
        let requester = transactions.requester(Owner::default());
        let lease = requester.begin(reservation).await?;
        let (lease, coordinates) = lease.send(&records).await.map_err(|failed| failed.error)?;
        lease.commit().await?;

        let mut next = [0 as Offset; PARTITIONS];
        let expected = records
            .iter()
            .map(|record| {
                let partition = partition_of(&record.key);
                let offset = next[partition];
                next[partition] += 1;
                (topic, partition as i32, offset)
            })
            .collect::<Vec<_>>();
        let placed = coordinates
            .iter()
            .map(|placed| (placed.topic(), placed.partition(), placed.offset()))
            .collect::<Vec<_>>();
        assert_eq!(placed, expected, "the slots left call order");
        Ok(())
    })
}
