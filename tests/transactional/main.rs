//! End-to-end checks of sends against real Kafka and Cassandra, for
//! transactional sends.
//!
//! - [`baseline`] measures the cost of sends on a pipeline client.
//! - [`output`] reads an output partition and counts its transaction markers.

#![recursion_limit = "512"]

mod baseline;
#[path = "../common/mod.rs"]
mod common;
mod output;

/// Direct mode stores the segment and its decision in Cassandra before
/// dispatch.
#[tokio::test]
async fn direct_assignment_confirms_a_durable_idle_row() -> color_eyre::Result<()> {
    use common::handler::ChannelHandler;
    use common::kafka::ConsumerEnv;
    use common::receive::expect_event;
    use prosody::cassandra::{CassandraStore, TABLE_SEGMENTS};
    use prosody::consumer::middleware::CloneProvider;
    use prosody::consumer::middleware::defer::segment::Segment;
    use prosody::timers::duration::CompactDuration;
    use prosody::timers::store::{Segment as TimerSegment, SegmentVersion};
    use std::time::Duration;
    use tokio::sync::mpsc::channel;

    let (tx, mut rx) = channel(1);
    let mut group = String::new();
    let env = ConsumerEnv::new("direct-upgrade", async |config| {
        group.clone_from(&config.group_id);
        Ok(CloneProvider::new(ChannelHandler::new(tx)))
    })
    .await?;
    let topic = env.topic();
    let delivered = async {
        env.send_message("probe", serde_json::json!(1_i32)).await?;
        expect_event(&mut rx, Duration::from_secs(30)).await
    }
    .await;
    env.shutdown().await;
    delivered?;

    let db = CassandraStore::new(&common::test_cassandra_config()).await?;
    let timer = TimerSegment::for_partition(&group, topic, 0, CompactDuration::new(3600));
    let segment = Segment::new(topic, 0, group.into());
    let keyspace = common::TEST_KEYSPACE;
    let (version,) = db
        .session()
        .query_unpaged(
            format!("SELECT version FROM {keyspace}.{TABLE_SEGMENTS} WHERE id = ? LIMIT 1"),
            (timer.id,),
        )
        .await?
        .into_rows_result()?
        .single_row::<(SegmentVersion,)>()?;
    assert_eq!(version, SegmentVersion::V6);
    let (data,) = db
        .session()
        .query_unpaged(
            format!("SELECT recovery_data FROM {keyspace}.pending_sends WHERE segment_id = ?"),
            (segment.id(),),
        )
        .await?
        .into_rows_result()?
        .single_row::<(Vec<u8>,)>()?;
    assert_eq!(data, [] as [u8; 0]);
    Ok(())
}
