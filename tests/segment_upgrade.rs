//! The migration that adds segment rows keeps the message rows of an existing
//! deduplication table.

use color_eyre::Result;
use color_eyre::eyre::ensure;
use prosody::cassandra::TABLE_DEDUPLICATION;
use prosody::tracing::init_test_logging;
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use std::time::Duration;
use uuid::Uuid;

/// The migrations of the deduplication table before segment rows.
const BEFORE: [&str; 2] = [
    include_str!("../src/cassandra/migrations/20260319_create_deduplication.cql"),
    include_str!("../src/cassandra/migrations/20260424_deduplication_unified_compaction.cql"),
];

/// The migration that adds segment rows.
const SEGMENTS: &str =
    include_str!("../src/cassandra/migrations/20261219_add_segment_decisions.cql");

/// Message rows survive the migration with no `pending` value. A message row
/// written after it has no `pending` value either. A segment row beside them
/// keeps an empty blob and decision bytes, with no TTL.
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
    let mut messages: Vec<Uuid> = (0_u8..3).map(|_| Uuid::new_v4()).collect();
    for id in &messages {
        session
            .query_unpaged(insert.as_str(), (id, 3_600_i32))
            .await?;
    }

    session.query_unpaged(cql(SEGMENTS, keyspace), &[]).await?;

    let later = Uuid::new_v4();
    session
        .query_unpaged(insert.as_str(), (later, 3_600_i32))
        .await?;
    messages.push(later);
    let select = format!("SELECT id, pending FROM {table} WHERE id = ?");
    for id in &messages {
        let row = session
            .query_unpaged(select.as_str(), (id,))
            .await?
            .into_rows_result()?
            .maybe_first_row::<(Uuid, Option<Vec<u8>>)>()?;
        ensure!(row == Some((*id, None)), "message row {id} reads {row:?}");
    }

    let segment = Uuid::new_v5(&Uuid::NAMESPACE_OID, b"topic/0:group");
    let write = format!("INSERT INTO {table} (id, pending) VALUES (?, ?)");
    let read = format!("SELECT pending, TTL(pending) FROM {table} WHERE id = ?");
    for pending in [Vec::new(), vec![1_u8, 2, 3]] {
        session
            .query_unpaged(write.as_str(), (segment, pending.as_slice()))
            .await?;
        let row = session
            .query_unpaged(read.as_str(), (segment,))
            .await?
            .into_rows_result()?
            .maybe_first_row::<(Option<Vec<u8>>, Option<i32>)>()?;
        ensure!(
            row == Some((Some(pending), None)),
            "the segment row reads {row:?}"
        );
    }
    Ok(())
}

/// The text of `migration` for `keyspace`.
fn cql(migration: &str, keyspace: &str) -> String {
    migration
        .replace("{{KEYSPACE}}", keyspace)
        .replace("{{TABLE_DEDUPLICATION}}", TABLE_DEDUPLICATION)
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
