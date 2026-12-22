//! Upgrade the Cassandra schema and timer rows from Prosody 0.10.0.

use super::{CassandraMigrator, cleanup_keyspace, create_test_session, random_keyspace};
use crate::Topic;
use crate::cassandra::migrator::MigrationError;
use crate::cassandra::migrator::layout::MIGRATION;
use crate::cassandra::migrator::loader::parse_cql_statements;
use crate::cassandra::{
    CassandraConfiguration, CassandraStoreError, TABLE_DEFERRED_TIMERS, TABLE_PENDING_SENDS,
    TABLE_SEGMENTS, TABLE_TYPED_KEYS,
};
use crate::consumer::middleware::defer::timer::store::cassandra::StoredSuccessor;
use crate::error::{ClassifyError, ErrorCategory};
use crate::segment::partition_segment_id;
use crate::test_util::test_cassandra_config;
use crate::timers::TimerType;
use crate::timers::duration::CompactDuration;
use crate::timers::store::cassandra::cassandra_store;
use crate::timers::store::{Segment, SegmentVersion, TriggerStore};
use color_eyre::eyre::{Result, ensure, eyre};
use uuid::Uuid;

/// The last migration in Prosody 0.10.0.
const V5_LAST: &str = "20261213_add_key_runs.cql";

/// Only a separate keyspace can isolate a change to a column or type.
async fn with_v5<F>(run: F) -> Result<()>
where
    F: AsyncFnOnce(&CassandraMigrator<'_>) -> Result<()>,
{
    let session = Box::pin(create_test_session()).await?;
    let keyspace = random_keyspace();
    let result = async {
        let migrator = CassandraMigrator::new(&session, &keyspace).await?;
        for migration in migrator.get_pending_migrations(&keyspace).await? {
            migrator
                .executor
                .apply_migration(&migration, &keyspace)
                .await?;
            if migration.filename == V5_LAST {
                return run(&migrator).await;
            }
        }
        Err(eyre!("the last V5 migration is missing"))
    }
    .await;
    cleanup_keyspace(&session, &keyspace).await?;
    result
}

/// Stop after the first new timer column. Cassandra keeps the DDL even
/// when the process stops before it records the migration checksum.
async fn interrupt_upgrade(migrator: &CassandraMigrator<'_>) -> Result<()> {
    let keyspace = migrator.keyspace;
    let pending = migrator.get_pending_migrations(keyspace).await?;
    let [sends, timers, ..] = pending.as_slice() else {
        return Err(eyre!("missing V6 migrations"));
    };
    ensure!(
        sends.filename == "20261220_create_pending_sends.cql" && timers.filename == MIGRATION,
        "the V6 migrations must create pending_sends before the timer changes"
    );
    migrator.executor.apply_migration(sends, keyspace).await?;
    for statement in parse_cql_statements(&timers.content).into_iter().take(3) {
        migrator.session.query_unpaged(statement, &[]).await?;
    }
    Ok(())
}

/// Confirm the idle row before the segment accepts V6 work.
async fn activate(migrator: &CassandraMigrator<'_>, segment: Segment, id: Uuid) -> Result<()> {
    let keyspace = migrator.keyspace;
    let config = CassandraConfiguration {
        keyspace: keyspace.to_owned(),
        ..test_cassandra_config()
    };
    let store = cassandra_store(&config, segment).await?;
    ensure!(
        store.get_segment().await?.map(|s| s.version()) == Some(SegmentVersion::V5),
        "the schema upgrade changed the segment version"
    );
    migrator
        .session
        .query_unpaged(
            format!(
                "INSERT INTO {keyspace}.{TABLE_PENDING_SENDS} (segment_id, recovery_data) VALUES \
                 (?, ?)"
            ),
            (id, Vec::<u8>::new()),
        )
        .await?;
    store.update_segment_version(SegmentVersion::V6).await?;
    ensure!(
        store.get_segment().await?.map(|s| s.version()) == Some(SegmentVersion::V6),
        "the store did not retain V6"
    );
    let slot = store
        .retry_slot(&"a".into())
        .await?
        .ok_or_else(|| eyre!("lost V5 retry"))?;
    ensure!(
        i32::from(slot.trigger.time) == 300_i32
            && slot.trigger.tag == 0_i32
            && slot.completion.is_none(),
        "V5 retry changed to {slot:?}"
    );
    Ok(())
}

/// A restart must preserve the V5 timer, hint and retry through V6 activation.
#[tokio::test]
async fn an_interrupted_upgrade_keeps_v5_timers() -> Result<()> {
    with_v5(async |migrator| {
        let session = migrator.session;
        let keyspace = migrator.keyspace;
        let topic = Topic::from("upgrade");
        let segment = Segment::for_partition("group", topic, 0, CompactDuration::new(60));
        let id = partition_segment_id(topic, 0, "group");
        session
            .query_unpaged(
                format!(
                    "INSERT INTO {keyspace}.{TABLE_SEGMENTS} (id, name, slab_size, version) \
                     VALUES (?, ?, ?, ?)"
                ),
                (
                    segment.id,
                    &segment.name,
                    segment.slab_size,
                    SegmentVersion::V5,
                ),
            )
            .await?;
        let timers = format!("{keyspace}.{TABLE_DEFERRED_TIMERS}");
        session
            .query_unpaged(
                format!(
                    "INSERT INTO {timers} (segment_id, key, original_time, span, tag, next_timer) \
                     VALUES (?, 'a', 200, {{'id':'A'}}, -2, {{time:200, span:{{'id':'A'}}, \
                     tag:-2}}) USING TTL 1800"
                ),
                (id,),
            )
            .await?;
        session
            .query_unpaged(
                format!(
                    "UPDATE {keyspace}.{TABLE_TYPED_KEYS} USING TTL 1800 SET state[?] = \
                     {{inline:true, time:300, span:{{}}, tag:0}} WHERE segment_id = ? AND key = \
                     'a'"
                ),
                (TimerType::DeferredTimer, segment.id),
            )
            .await?;

        interrupt_upgrade(migrator).await?;
        migrator.migrate().await?;
        let metadata = session.get_cluster_state();
        let state = metadata
            .get_keyspace(keyspace)
            .and_then(|schema| schema.user_defined_types.get("key_timer_state"))
            .ok_or_else(|| eyre!("the driver lost the retry type"))?;
        ensure!(
            state
                .field_types
                .last()
                .is_some_and(|(name, _)| name == "completion"),
            "the driver still sees a V5 retry"
        );
        let row = session
            .query_unpaged(
                format!(
                    "SELECT original_time, tag, next_timer.tag, successor, next_timer.successor, \
                     applied_stage_id FROM {timers} WHERE segment_id = ? AND key = 'a'"
                ),
                (id,),
            )
            .await?
            .into_rows_result()?
            .single_row::<(
                i32,
                i32,
                i32,
                Option<StoredSuccessor>,
                Option<StoredSuccessor>,
                Option<Uuid>,
            )>()?;
        ensure!(
            row == (200_i32, -2_i32, -2_i32, None, None, None),
            "V5 timer changed to {row:?}"
        );

        activate(migrator, segment, id).await?;

        // A recorded checksum cannot prove that the schema still matches.
        session
            .query_unpaged(
                format!("ALTER TYPE {keyspace}.key_timer_state ADD extra int"),
                &[],
            )
            .await?;
        rejects(migrator, "key_timer_state").await
    })
    .await
}

/// Reject the obsolete column before the first new timer type.
#[tokio::test]
async fn an_incompatible_successor_stops_the_upgrade() -> Result<()> {
    with_v5(async |migrator| {
        let session = migrator.session;
        let keyspace = migrator.keyspace;
        session
            .query_unpaged(
                format!(
                    "CREATE TYPE {keyspace}.deferred_timer_successor (span frozen<map<text, \
                     text>>, tag int)"
                ),
                &[],
            )
            .await?;
        rejects(migrator, "deferred_timer_successor").await?;
        session
            .query_unpaged(
                format!("DROP TYPE {keyspace}.deferred_timer_successor"),
                &[],
            )
            .await?;

        session
            .query_unpaged(
                format!(
                    "CREATE TYPE {keyspace}.deferred_successor (delivery frozen<tuple<int, \
                     map<text, text>, int, int>>, cancelling boolean, assignment uuid)"
                ),
                &[],
            )
            .await?;
        session
            .query_unpaged(
                format!(
                    "ALTER TABLE {keyspace}.{TABLE_DEFERRED_TIMERS} ADD successor \
                     frozen<deferred_successor>"
                ),
                &[],
            )
            .await?;
        rejects(migrator, "deferred_timers.successor").await?;
        let row = session
            .query_unpaged(
                "SELECT type_name FROM system_schema.types WHERE keyspace_name = ? AND type_name \
                 = 'deferred_timer_successor'",
                (keyspace,),
            )
            .await?
            .into_rows_result()?
            .maybe_first_row::<(String,)>()?;
        ensure!(
            row.is_none(),
            "the upgrade wrote a type before it rejected the column"
        );
        Ok(())
    })
    .await
}

async fn rejects(migrator: &CassandraMigrator<'_>, name: &str) -> Result<()> {
    let error = migrator
        .migrate()
        .await
        .err()
        .ok_or_else(|| eyre!("accepted incompatible {name}"))?;
    ensure!(error.classify_error() == ErrorCategory::Terminal, "{error}");
    ensure!(
        matches!(&error, CassandraStoreError::Migration(MigrationError::TimerLayout(path))
            if path == &format!("{}.{name}", migrator.keyspace)),
        "unexpected schema failure for {name}: {error}"
    );
    Ok(())
}
