//! Validate the deferred timer schema before the upgrade and before use.

use super::{MigrationError, refresh_metadata};
use crate::cassandra::{CassandraStoreError, TABLE_DEFERRED_TIMERS, TABLE_TYPED_KEYS};
use scylla::client::session::Session;
use scylla::errors::ExecutionError;
use tokio::try_join;

pub(super) const MIGRATION: &str = "20261221_add_deferred_successors.cql";

const SPAN: &str = "frozen<map<text, text>>";
const SUCCESSOR: &str = "frozen<deferred_timer_successor>";

const TYPES: &[(&str, Fields)] = &[
    (
        "deferred_timer_successor",
        &[("tag", "int"), ("span", SPAN)],
    ),
    (
        "deferred_timer_completion",
        &[
            ("retry_time", "int"),
            ("retry_tag", "int"),
            ("original_time", "int"),
            ("original_tag", "int"),
            ("stage_id", "uuid"),
            ("successor", SUCCESSOR),
        ],
    ),
    (
        "deferred_next_timer",
        &[
            ("time", "int"),
            ("span", SPAN),
            ("tag", "int"),
            ("successor", SUCCESSOR),
        ],
    ),
    (
        "key_timer_state",
        &[
            ("inline", "boolean"),
            ("time", "int"),
            ("span", SPAN),
            ("tag", "int"),
            ("completion", "frozen<deferred_timer_completion>"),
        ],
    ),
];

const COLUMNS: &[(&str, &str, &str, &str)] = &[
    (TABLE_DEFERRED_TIMERS, "segment_id", "partition_key", "uuid"),
    (TABLE_DEFERRED_TIMERS, "key", "partition_key", "text"),
    (TABLE_DEFERRED_TIMERS, "original_time", "clustering", "int"),
    (TABLE_DEFERRED_TIMERS, "tag", "regular", "int"),
    (TABLE_DEFERRED_TIMERS, "span", "regular", SPAN),
    (TABLE_DEFERRED_TIMERS, "retry_count", "static", "int"),
    (
        TABLE_DEFERRED_TIMERS,
        "next_timer",
        "static",
        "frozen<deferred_next_timer>",
    ),
    (TABLE_DEFERRED_TIMERS, "successor", "regular", SUCCESSOR),
    (TABLE_DEFERRED_TIMERS, "applied_stage_id", "static", "uuid"),
    (TABLE_TYPED_KEYS, "segment_id", "partition_key", "uuid"),
    (TABLE_TYPED_KEYS, "key", "partition_key", "text"),
    (TABLE_TYPED_KEYS, "timer_type", "clustering", "tinyint"),
    (TABLE_TYPED_KEYS, "time", "clustering", "int"),
    (TABLE_TYPED_KEYS, "tag", "regular", "int"),
    (TABLE_TYPED_KEYS, "span", "regular", SPAN),
    (
        TABLE_TYPED_KEYS,
        "state",
        "static",
        "map<tinyint, frozen<key_timer_state>>",
    ),
];

type Fields = &'static [(&'static str, &'static str)];

/// An interrupted upgrade can lack any V7 addition. Every declaration
/// that exists must already match. Cassandra can skip it on a repeat.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Layout {
    Upgrade,
    Ready,
}

impl Layout {
    pub(super) async fn verify(
        self,
        session: &Session,
        keyspace: &str,
    ) -> Result<(), CassandraStoreError> {
        session
            .await_schema_agreement()
            .await
            .map_err(ExecutionError::from)?;
        let (types, columns) = try_join!(
            session.query_unpaged(
                "SELECT type_name, field_names, field_types FROM system_schema.types \
                 WHERE keyspace_name = ? AND type_name IN ('deferred_timer_successor', \
                 'deferred_timer_completion', 'deferred_next_timer', 'key_timer_state')",
                (keyspace,),
            ),
            session.query_unpaged(
                "SELECT table_name, column_name, kind, type FROM system_schema.columns \
                 WHERE keyspace_name = ? AND table_name IN (?, ?)",
                (keyspace, TABLE_DEFERRED_TIMERS, TABLE_TYPED_KEYS),
            )
        )?;
        let types = types
            .into_rows_result()?
            .rows::<(String, Vec<String>, Vec<String>)>()?
            .collect::<Result<Vec<_>, _>>()?;
        let columns = columns
            .into_rows_result()?
            .rows::<(String, String, String, String)>()?
            .collect::<Result<Vec<_>, _>>()?;

        for &(name, fields) in TYPES {
            let new = matches!(
                name,
                "deferred_timer_successor" | "deferred_timer_completion"
            );
            let Some((_, names, kinds)) = types.iter().find(|(ty, _, _)| ty == name) else {
                if self == Self::Upgrade && new {
                    continue;
                }
                return Err(MigrationError::TimerLayout(format!("{keyspace}.{name}")).into());
            };
            let expected = if self == Self::Upgrade && !new && names.len() + 1 == fields.len() {
                &fields[..names.len()]
            } else {
                fields
            };
            if names.len() != kinds.len()
                || !names
                    .iter()
                    .zip(kinds)
                    .map(|(field, kind)| (field.as_str(), kind.as_str()))
                    .eq(expected.iter().copied())
            {
                return Err(MigrationError::TimerLayout(format!("{keyspace}.{name}")).into());
            }
        }
        for &(table, column, kind, ty) in COLUMNS {
            let actual = columns
                .iter()
                .find(|(t, c, _, _)| t == table && c == column);
            match actual {
                Some((_, _, k, t)) if k == kind && t == ty => {}
                None if self == Self::Upgrade
                    && matches!(column, "successor" | "applied_stage_id") => {}
                _ => {
                    return Err(MigrationError::TimerLayout(format!(
                        "{keyspace}.{table}.{column}"
                    ))
                    .into());
                }
            }
        }

        for (table, column, _, _) in columns {
            if !COLUMNS
                .iter()
                .any(|&(t, c, _, _)| t == table && c == column)
            {
                return Err(
                    MigrationError::TimerLayout(format!("{keyspace}.{table}.{column}")).into(),
                );
            }
        }

        if self == Self::Ready {
            refresh_metadata(session).await?;
        }
        Ok(())
    }
}
