//! The migration that adds the `pending_sends` table leaves an existing
//! deduplication table and its message rows unchanged.

use color_eyre::Result;
use color_eyre::eyre::{ensure, eyre};
use prosody::cassandra::{TABLE_DEDUPLICATION, TABLE_PENDING_SENDS};
use prosody::tracing::init_test_logging;
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::time::{interval, timeout};
use uuid::Uuid;

/// The migrations of the deduplication table before pending sends.
const BEFORE: [&str; 2] = [
    include_str!("../src/cassandra/migrations/20260319_create_deduplication.cql"),
    include_str!("../src/cassandra/migrations/20260424_deduplication_unified_compaction.cql"),
];

/// The migration that adds the `pending_sends` table.
const PENDING_SENDS: &str =
    include_str!("../src/cassandra/migrations/20261220_create_pending_sends.cql");

/// The TTL of message rows that the test reads after the migration, in
/// seconds.
const RETAINED: i32 = 3_600;

/// The TTL of a message row that expires during the test, in seconds.
const EXPIRING: i32 = 2;

/// The compaction, compression, default TTL and `gc_grace_seconds` of a
/// table.
type Options = (BTreeMap<String, String>, BTreeMap<String, String>, i32, i32);

/// Each column of a table with its kind and type, and the table options.
type Schema = (Vec<(String, String, String)>, Option<Options>);

/// Message rows keep their ids and their expiry through the migration, and
/// the deduplication schema, with its compaction and TTL options, stays the
/// same. Only the new `pending_sends` table
/// has a column for recovery data.
#[tokio::test]
async fn upgrade_keeps_message_rows() -> Result<()> {
    init_test_logging();
    let session = ddl_session().await?;
    let keyspace = format!("test_upgrade_{}", &Uuid::new_v4().simple().to_string()[..8]);
    let outcome = upgrade(&session, &keyspace).await;
    session
        .query_unpaged(format!("DROP KEYSPACE IF EXISTS {keyspace}"), &[])
        .await?;
    outcome
}

async fn upgrade(session: &Session, keyspace: &str) -> Result<()> {
    let table = format!("{keyspace}.{TABLE_DEDUPLICATION}");
    session
        .query_unpaged(
            format!(
                "CREATE KEYSPACE {keyspace} WITH replication = {{ 'class': 'SimpleStrategy', \
                 'replication_factor': 1 }}"
            ),
            &[],
        )
        .await?;
    for migration in BEFORE {
        session.query_unpaged(cql(migration, keyspace), &[]).await?;
    }

    let insert = format!("INSERT INTO {table} (id) VALUES (?) USING TTL ?");
    let retained: Vec<Uuid> = (0_u8..3).map(|_| Uuid::new_v4()).collect();
    let expiring = Uuid::new_v4();
    for id in &retained {
        session
            .query_unpaged(insert.as_str(), (id, RETAINED))
            .await?;
    }
    session
        .query_unpaged(insert.as_str(), (expiring, EXPIRING))
        .await?;
    let select = format!("SELECT id FROM {table} WHERE id = ?");
    ensure!(
        exists(session, &select, expiring).await?,
        "message row {expiring} was not written"
    );
    let before = schema(session, keyspace, TABLE_DEDUPLICATION).await?;

    session
        .query_unpaged(cql(PENDING_SENDS, keyspace), &[])
        .await?;

    let after = schema(session, keyspace, TABLE_DEDUPLICATION).await?;
    ensure!(
        before == after,
        "the deduplication schema changed: {before:?} to {after:?}"
    );
    for id in &retained {
        ensure!(
            exists(session, &select, *id).await?,
            "message row {id} is gone"
        );
    }
    let expired = timeout(Duration::from_mins(1), async {
        let mut poll = interval(Duration::from_millis(250));
        loop {
            poll.tick().await;
            if !exists(session, &select, expiring).await? {
                return Ok::<_, color_eyre::Report>(());
            }
        }
    });
    expired
        .await
        .map_err(|_| eyre!("message row {expiring} did not expire"))??;

    let (columns, _) = schema(session, keyspace, TABLE_PENDING_SENDS).await?;
    let expected = [
        ("recovery_data", "regular", "blob"),
        ("segment_id", "partition_key", "uuid"),
    ]
    .map(|(name, kind, kind_of)| (name.to_owned(), kind.to_owned(), kind_of.to_owned()));
    ensure!(columns == expected, "pending_sends has columns {columns:?}");
    Ok(())
}

/// Whether the message row `id` exists.
async fn exists(session: &Session, select: &str, id: Uuid) -> Result<bool> {
    let row = session
        .query_unpaged(select, (id,))
        .await?
        .into_rows_result()?
        .maybe_first_row::<(Uuid,)>()?;
    Ok(row.is_some())
}

/// The columns and options of `table` in `keyspace`, from the schema tables.
async fn schema(session: &Session, keyspace: &str, table: &str) -> Result<Schema> {
    let mut columns = session
        .query_unpaged(
            "SELECT column_name, kind, type FROM system_schema.columns WHERE keyspace_name = ? \
             AND table_name = ?",
            (keyspace, table),
        )
        .await?
        .into_rows_result()?
        .rows::<(String, String, String)>()?
        .collect::<Result<Vec<_>, _>>()?;
    columns.sort();
    let options = session
        .query_unpaged(
            "SELECT compaction, compression, default_time_to_live, gc_grace_seconds FROM \
             system_schema.tables WHERE keyspace_name = ? AND table_name = ?",
            (keyspace, table),
        )
        .await?
        .into_rows_result()?
        .maybe_first_row::<Options>()?;
    Ok((columns, options))
}

/// The text of `migration` for `keyspace`.
fn cql(migration: &str, keyspace: &str) -> String {
    migration
        .replace("{{KEYSPACE}}", keyspace)
        .replace("{{TABLE_DEDUPLICATION}}", TABLE_DEDUPLICATION)
        .replace("{{TABLE_PENDING_SENDS}}", TABLE_PENDING_SENDS)
}

/// A session whose timeout allows schema changes on a busy node.
async fn ddl_session() -> Result<Session> {
    let profile = ExecutionProfile::builder()
        .request_timeout(Some(Duration::from_mins(2)))
        .build();
    let session = Box::pin(
        SessionBuilder::new()
            .known_node("localhost:9042")
            .default_execution_profile_handle(profile.into_handle())
            .build(),
    )
    .await?;
    Ok(session)
}
