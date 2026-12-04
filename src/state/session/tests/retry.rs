//! A failed stage keeps the dirty buffer whole, so the seal's repeat stages
//! the same changes.

use super::{Fixture, message, promote_receipt, seal};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::error::ErrorCategory;
use crate::state::cell::Values;
use crate::state::session::StageResult;
use crate::state::store::CellRead;
use crate::state::tests::cell_suite::{Poison, value_cell};
use crate::state::{CollectionId, StateName, StateType};
use bytes::Bytes;
use color_eyre::eyre::{Result, bail};

/// A collection that fails mid-stage leaves the buffer **whole**. The drain
/// runs only after every collection staged, never per collection. The seal
/// repeats the transient failure, stages the same buffered ops again, and
/// converges once the store heals. A per-collection (or pre-error) drain
/// would leave the healed repeat with an empty buffer.
#[tokio::test(start_paused = true)]
async fn failed_stage_repeats_with_the_buffer_whole() -> Result<()> {
    let fx = Fixture::with_collections(&["cart", "wishlist"])?;
    let cart = fx.value_name.clone();
    let wishlist = StateName::try_new("wishlist")?;
    // Poison wishlist's stage two times: `write_provisional` fails Transient
    // while cart (racing under buffer_unordered) may or may not stage first.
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

    let StageResult::Staged(staged) = seal(&session).await? else {
        bail!("the repeated stage must stage from the intact buffer");
    };
    fx.dedup.insert(dedup_id).await?;
    promote_receipt(&fx, staged).await?;
    for (name, expected) in [(&cart, b"c1"), (&wishlist, b"w1")] {
        let id = CollectionId::new(fx.state_key.clone(), StateType::Application, name.clone());
        assert_eq!(
            CellRead::<Values>::read(&fx.cell_store(), &id, value_cell().as_ref())
                .await?
                .0
                .into_inner(),
            Some(Bytes::from_static(expected)),
            "{name:?} must commit its buffered value after the repeat",
        );
    }
    Ok(())
}
