//! The canceller of the phases against work that uses the whole cooperative
//! budget of the task in each poll.

use crate::batch::signal::Canceller;
use color_eyre::eyre::{Result, ensure};
use std::future::ready;
use std::pin::pin;
use std::time::Duration;
use tokio::task::coop::cooperative;
use tokio::time::{advance, sleep};

/// The ready polls after which [`spin`] gives up. The runtime polls its timer
/// driver long before this count.
const SPINS: u32 = 1 << 20;

/// Moves paused time `past` forward, then polls ready cooperative futures.
/// Each poll of its task then ends with no budget left. Returns whether
/// `cancelled` is `true` within [`SPINS`] polls.
pub(crate) async fn spin(past: Duration, cancelled: impl Fn() -> bool) -> bool {
    advance(past).await;
    for _ in 0..SPINS {
        if cancelled() {
            return true;
        }
        cooperative(ready(())).await;
    }
    false
}

/// The canceller fires its signal when its work uses the whole budget in each
/// poll.
#[tokio::test(start_paused = true)]
async fn the_signal_fires_while_the_work_uses_the_whole_budget() -> Result<()> {
    let clock = Canceller::default();
    let signal = clock.signal();
    let deadline = Duration::from_millis(1);
    let work = pin!(spin(deadline * 2, || signal.should_cancel()));
    let fired = clock.race(sleep(deadline), work).await;
    ensure!(fired, "the work never saw the signal");
    Ok(())
}
