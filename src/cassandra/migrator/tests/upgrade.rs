//! Apply the timer migration to real V6 declarations and rows.

use super::{CassandraMigrator, cleanup_keyspace, create_test_session, random_keyspace};
use crate::cassandra::migrator::MigrationError;
use crate::cassandra::migrator::layout::MIGRATION;
use crate::cassandra::migrator::loader::{Migration, parse_cql_statements};
use crate::cassandra::{
    CassandraConfiguration, CassandraStoreError, TABLE_DEFERRED_TIMERS, TABLE_TYPED_KEYS,
};
use crate::consumer::middleware::defer::timer::store::cassandra::StoredSuccessor;
use crate::error::{ClassifyError, ErrorCategory};
use crate::test_util::test_cassandra_config;
use crate::timers::TimerType;
use crate::timers::store::TriggerStore;
use crate::timers::store::cassandra::cassandra_store;
use crate::timers::test_support::test_segment;
use color_eyre::eyre::{Result, ensure, eyre};
use uuid::Uuid;

/// Only a separate keyspace can isolate a change to a column or type.
async fn with_v6<F>(run: F) -> Result<()>
where
    F: AsyncFnOnce(&CassandraMigrator<'_>, &Migration) -> Result<()>,
{
    let session = Box::pin(create_test_session()).await?;
    let keyspace = random_keyspace();
    let result = async {
        let migrator = CassandraMigrator::new(&session, &keyspace).await?;
        for migration in migrator.get_pending_migrations(&keyspace).await? {
            if migration.filename == MIGRATION {
                return run(&migrator, &migration).await;
            }
            migrator
                .executor
                .apply_migration(&migration, &keyspace)
                .await?;
        }
        Err(eyre!("the timer migration is missing"))
    }
    .await;
    cleanup_keyspace(&session, &keyspace).await?;
    result
}

/// A retry after partial DDL must preserve the V6 timer, hint and retry.
#[tokio::test]
async fn an_interrupted_upgrade_keeps_v6_timers() -> Result<()> {
    with_v6(async |migrator, migration| {
        let session = migrator.session;
        let keyspace = migrator.keyspace;
        let segment = test_segment("upgrade", 60_u32);
        let timers = format!("{keyspace}.{TABLE_DEFERRED_TIMERS}");
        session
            .query_unpaged(
                format!(
                    "INSERT INTO {timers} (segment_id, key, original_time, span, tag, next_timer) \
                     VALUES (?, 'a', 200, {{'id':'A'}}, -2, {{time:200, span:{{'id':'A'}}, \
                     tag:-2}}) USING TTL 1800"
                ),
                (segment.id,),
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

        for statement in parse_cql_statements(&migration.content).into_iter().take(3) {
            session.query_unpaged(statement, &[]).await?;
        }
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
            "the driver still sees a V6 retry"
        );
        let row = session
            .query_unpaged(
                format!(
                    "SELECT original_time, tag, next_timer.tag, successor, next_timer.successor, \
                     applied_stage_id FROM {timers} WHERE segment_id = ? AND key = 'a'"
                ),
                (segment.id,),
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
            "V6 timer changed to {row:?}"
        );

        let config = CassandraConfiguration {
            keyspace: keyspace.to_owned(),
            ..test_cassandra_config()
        };
        let store = cassandra_store(&config, segment).await?;
        let slot = store
            .retry_slot(&"a".into())
            .await?
            .ok_or_else(|| eyre!("lost V6 retry"))?;
        ensure!(
            i32::from(slot.trigger.time) == 300_i32
                && slot.trigger.tag == 0_i32
                && slot.completion.is_none(),
            "V6 retry changed to {slot:?}"
        );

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

/// Reject the obsolete column before the first V7 type reaches the schema.
#[tokio::test]
async fn an_incompatible_successor_stops_the_upgrade() -> Result<()> {
    with_v6(async |migrator, _| {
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
