//! A failed stage keeps the dirty store intact, so the repeat of the attempt stage
//! stages the same changes.

use super::{Fixture, message, promote_staged, stage_one};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::error::ErrorCategory;
use crate::state::session::StageResult;
use crate::state::tests::cell_suite::{Poison, value_cell};
use crate::state::{StateName, StateType};
use bytes::Bytes;
use color_eyre::eyre::{Result, bail};

/// A collection that fails mid-stage leaves the buffer intact. The drain runs
/// only after every collection staged, never per collection. The attempt stage repeats
/// the transient failure and stages the same buffered ops again. It succeeds
/// when the store recovers. A drain per collection, or a drain before the
/// error, would leave the repeat with an empty buffer.
#[tokio::test(start_paused = true)]
async fn failed_stage_repeats_with_the_buffer_whole() -> Result<()> {
    let fx = Fixture::with_collections(&["cart", "wishlist"])?;
    let cart = fx.value_name.clone();
    let wishlist = StateName::try_new("wishlist")?;
    // Inject a fault in the stage of wishlist twice. `write_provisional` fails
    // Transient, while cart (racing under buffer_unordered) may or may not
    // stage first.
    fx.set_poison(Some(Poison::Limited(
        Box::new(Poison::WriteProvisional(
            wishlist.clone(),
            ErrorCategory::Transient,
        )),
        2,
    )));
    let (event, dedup_id) = message(1);
    let scope = fx.session(event);
    let session = scope.handle();

    session
        .seed(StateType::Application, &cart, &value_cell(), Some(b"c1"))
        .await;
    session
        .seed(
            StateType::Application,
            &wishlist,
            &value_cell(),
            Some(b"w1"),
        )
        .await;

    let StageResult::Staged(staged) = stage_one(&session).await? else {
        bail!("the repeated stage must stage from the intact buffer");
    };
    fx.dedup.insert(dedup_id).await?;
    promote_staged(&fx, staged).await?;
    for (name, expected) in [(&cart, b"c1"), (&wishlist, b"w1")] {
        assert_eq!(
            fx.committed(&fx.id(name), &value_cell()).await?,
            Some(Bytes::from_static(expected)),
            "{name:?} must commit its buffered value after the repeat",
        );
    }
    Ok(())
}
