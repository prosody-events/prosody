A Postgres transaction for each attempt. The factory takes a connection
from the pool and runs `BEGIN`. Each call writes its rows in the
transaction, and `flush` runs `COMMIT`. `abort` runs `ROLLBACK`. The row
id comes from the message, so a repeat of the work writes the same rows.

Each attempt that uses the batch holds one connection from the first access
to the end of its phases. A `commit()` retires the object, and the object
keeps its connection to the end of the attempt. The next access opens a new
transaction, so an attempt that commits k times holds k + 1 connections.
Size the pool for the attempts that can run at one time, which is
`PROSODY_MAX_CONCURRENCY`, and for their commits, plus one connection for
other work.

```rust,no_run
use prosody::batch::{AsyncFactory, AsyncHandle, BatchAsyncError};
use prosody::prelude::*;
use serde_json::Value;
# use thiserror::Error;
# /// A stand-in for a Postgres connection pool.
# #[derive(Clone)] struct Pool;
# impl Pool { async fn get(&self) -> Result<Connection, DbError> { Ok(Connection) } }
# /// A stand-in for one pooled Postgres connection.
# struct Connection;
# impl Connection { async fn execute(&self, _sql: &str, _params: &[&str]) -> Result<(), DbError> { Ok(()) } }
# #[derive(Debug, Error)] #[error("the database refused the statement")] struct DbError;
# impl ClassifyError for DbError { fn classify_error(&self) -> ErrorCategory { ErrorCategory::Transient } }
# #[derive(Debug, Error)] enum OrderError { #[error(transparent)] Batch(#[from] BatchAsyncError<DbError>), #[error(transparent)] Db(#[from] DbError) }
# impl ClassifyError for OrderError { fn classify_error(&self) -> ErrorCategory { match self { Self::Batch(error) => error.classify_error(), Self::Db(error) => error.classify_error() } } }

/// One open transaction.
struct Transaction {
    connection: Connection,
}

/// Opens a transaction for each attempt.
struct Transactions(Pool);

#[derive(Clone)]
struct Orders {
    transactions: AsyncHandle<Transactions>,
}

impl Batch for Transaction {
    type Error = DbError;

    async fn flush(&mut self, _cancel: CancelSignal<'_>) -> Result<(), DbError> {
        self.connection.execute("COMMIT", &[]).await
    }

    async fn abort(self) -> Result<(), DbError> {
        self.connection.execute("ROLLBACK", &[]).await
    }
}

impl AsyncFactory for Transactions {
    type Batch = Transaction;

    async fn make(&self) -> Result<Transaction, DbError> {
        let connection = self.0.get().await?;
        connection.execute("BEGIN", &[]).await?;
        Ok(Transaction { connection })
    }
}

# async fn example(client: &CassandraHighLevelClient<Orders>, pool: Pool) -> Result<(), Box<dyn std::error::Error>> {
client
    .subscribe_with(batch_async(Transactions(pool)), |transactions| Orders { transactions })
    .await?;
# Ok(()) }
# impl ClientHandler for Orders { type Codecs = Codecs<JsonCodec, UnitCodec>;
# async fn on_query(&self, _: QueryContext<JsonCodec>, _: Query<Self::Payload>) -> Result<(), Self::Error> { Ok(()) } }
# impl FallibleHandler for Orders { type Payload = Value; type Error = OrderError; type Output = (); async fn shutdown(self) {}
# async fn on_timer<C: EventContext>(&self, _: C, _: Trigger, _: DemandType) -> Result<(), Self::Error> { Ok(()) } async fn on_excise<C: EventContext>(&self, _: C, _: ConsumerMessage<()>, _: DemandType) -> Result<(), Self::Error> { Ok(()) }
# async fn on_message<C: EventContext<Payload = Value>>(&self, context: C, message: ConsumerMessage<Value>, _: DemandType) -> Result<(), Self::Error> {

// Inside Orders::on_message:
let id = format!("{}-{}-{}", message.topic(), message.partition(), message.offset());
let order = message.payload().to_string();
let insert = "INSERT INTO orders (id, body) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING";
context
    .batch_async(&self.transactions, async |transaction| {
        transaction.connection.execute(insert, &[&id, &order]).await
    })
    .await??;
# Ok(()) } }
```
