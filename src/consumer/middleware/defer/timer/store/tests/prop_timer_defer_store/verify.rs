//! Compare the delivery identity and the retry count with the model.

use super::TimerDeferModel;
use crate::Key;
use crate::consumer::middleware::defer::timer::store::{Successor, TimerDeferStore};
use color_eyre::eyre::ensure;

pub(super) async fn verify_head<S: TimerDeferStore>(
    store: &S,
    model: &TimerDeferModel,
    key: &Key,
) -> color_eyre::Result<()> {
    let head = store.get_next_deferred_timer(key).await?;
    if let Some((_, _, next)) = &head {
        ensure!(
            matches!(next, Successor::Empty),
            "an ordinary operation left a successor on {key}"
        );
    }
    let actual = head.map(|(timer, count, _)| (timer.time, timer.tag, count));
    let expected = model.get_next(key);
    ensure!(
        actual == expected,
        "key {key} has head {actual:?}, expected {expected:?}"
    );
    Ok(())
}
