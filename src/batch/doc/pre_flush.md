Rows that a Postgres transaction writes in the pre-flush and commits in the
flush. The pre-flush runs `BEGIN` and writes the rows without a commit, so a
constraint or a lock failure fails phase 1. Then no other object of the
attempt flushes. `flush` runs `COMMIT`, and `abort` runs `ROLLBACK`. A crash
ends the connection, and Postgres rolls the transaction back.

Set `idle_in_transaction_session_timeout` on the database role. The open
transaction then expires by itself, also when the network fails silently.

A `Factory` makes an empty `Rows` for each attempt. The handler pushes one
row for each message through `context.batch`, as in the bulk example.

```rust,no_run
use prosody::prelude::*;
# use thiserror::Error;
# /// A stand-in for a Postgres connection pool.
# #[derive(Clone)] struct Pool;
# impl Pool { async fn get(&self) -> Result<Connection, DbError> { Ok(Connection) } }
# /// A stand-in for one pooled Postgres connection.
# struct Connection;
# impl Connection { async fn execute(&self, _sql: &str, _params: &[&str]) -> Result<(), DbError> { Ok(()) } }
# #[derive(Debug, Error)] #[error("the database refused the statement")] struct DbError;
# impl ClassifyError for DbError { fn classify_error(&self) -> ErrorCategory { ErrorCategory::Transient } }

/// The rows of one attempt, keyed by ids from the messages, and the
/// transaction that the pre-flush opens.
struct Rows {
    pool: Pool,
    rows: Vec<(String, String)>,
    open: Option<Connection>,
}

impl Batch for Rows {
    type Error = DbError;

    fn pre_flush(
        &mut self,
        _cancel: CancelSignal<'_>,
    ) -> Option<impl Future<Output = Result<(), DbError>> + Send> {
        Some(async move {
            if self.open.is_some() {
                return Ok(());
            }
            // Keep the connection first, so that `abort` rolls back a
            // transaction that fails part way.
            let connection = self.open.insert(self.pool.get().await?);
            connection.execute("BEGIN", &[]).await?;
            let insert = "INSERT INTO rows (id, body) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING";
            for (id, body) in &self.rows {
                connection.execute(insert, &[id, body]).await?;
            }
            Ok(())
        })
    }

    async fn flush(&mut self, _cancel: CancelSignal<'_>) -> Result<(), DbError> {
        match self.open.take() {
            Some(connection) => connection.execute("COMMIT", &[]).await,
            None => Ok(()),
        }
    }

    async fn abort(self) -> Result<(), DbError> {
        match self.open {
            Some(connection) => connection.execute("ROLLBACK", &[]).await,
            None => Ok(()),
        }
    }
}
```
