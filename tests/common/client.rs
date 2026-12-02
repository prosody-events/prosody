//! The `HighLevelClient` lifecycle that the integration tests share.

use color_eyre::eyre::{Result, eyre};
use prosody::high_level::{CassandraHighLevelClient, ClientHandler};
use serde_json::Value;
use std::time::Duration;
use tokio::time::timeout;

/// Runs `scenario` against `client`, then shuts the client down.
///
/// The shutdown runs on every path, also when the scenario fails. The client
/// must shut down before the Tokio runtime drops. `unsubscribe` alone does
/// not stop the state reader loader or the router.
///
/// # Errors
///
/// Returns the scenario error first, then the shutdown error.
pub(crate) async fn with_client<T, R, F>(
    client: CassandraHighLevelClient<T>,
    scenario: F,
) -> Result<R>
where
    T: ClientHandler<Payload = Value>,
    F: AsyncFnOnce(&CassandraHighLevelClient<T>) -> Result<R>,
{
    let outcome = scenario(&client).await;
    let shutdown = client.shutdown().await;
    let value = outcome?;
    shutdown?;
    Ok(value)
}

/// Runs `scenario` against `client` under `deadline`, then shuts the client
/// down on every path. See [`with_client`].
pub(crate) async fn run_scenario<T: ClientHandler<Payload = Value>>(
    client: CassandraHighLevelClient<T>,
    deadline: Duration,
    scenario: impl AsyncFnOnce(&CassandraHighLevelClient<T>) -> Result<()>,
) -> Result<()> {
    with_client(client, async |client| {
        timeout(deadline, scenario(client))
            .await
            .unwrap_or_else(|_| Err(eyre!("test timed out after {deadline:?}")))
    })
    .await
}
