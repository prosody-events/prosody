//! Compare the delivery identity and the retry count with the model.

use super::TimerDeferModel;
use super::model::Delivery;
use crate::Key;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use color_eyre::eyre::ensure;

pub(super) async fn verify_head<S: TimerDeferStore>(
    store: &S,
    model: &TimerDeferModel,
    key: &Key,
) -> color_eyre::Result<()> {
    let head = store.get_next_deferred_timer(key).await?;
    let actual = head.map(|row| {
        let delivery = Delivery {
            tag: row.trigger.tag,
            next: row.next.map(|next| next.tag),
        };
        (row.trigger.time, delivery, row.retry_count)
    });
    let expected = model.get_next(key);
    ensure!(
        actual == expected,
        "key {key} has head {actual:?}, expected {expected:?}"
    );
    Ok(())
}
