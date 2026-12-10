//! When an answer leaves, relative to the save of the keyed state.

use super::{Fixture, ResultProbeCodec, requesting};
use crate::consumer::DemandType;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, ScriptedHandler, buffered, is_provisional,
};
use crate::error::ErrorCategory;
use crate::peer::router::loopback::paused;
use color_eyre::Result;

/// The answer leaves in the flush at the end of the attempt, while the keyed
/// state is still provisional and before settle commits the source. A call
/// that fails holds no answer.
#[test]
fn the_answer_leaves_with_the_flush() -> Result<()> {
    paused()?.block_on(async {
        let mut fixture = Fixture::<ResultProbeCodec>::new()?;
        let (context, cell_store, cart_id) = buffered(|ctx| ctx).await?;
        let handler = fixture.leaf(ScriptedHandler::success())?;
        let message = requesting(1, 9, "ordering")?;
        let result = handler
            .on_message(context, message, DemandType::Normal)
            .await;
        assert!(result.is_ok(), "the attempt failed");
        assert!(
            fixture.deliveries.try_recv().is_ok(),
            "the answer did not leave with the flush"
        );
        assert!(
            is_provisional(&cell_store, &cart_id).await?,
            "the keyed state saved before the answer left"
        );

        let failing = fixture.leaf(ScriptedHandler::always_failing(ErrorCategory::Transient))?;
        let message = requesting(1, 10, "ordering")?;
        let result = failing
            .on_message(MockEventContext::new(), message, DemandType::Normal)
            .await;
        assert!(result.is_err(), "the failing call returned Ok");
        drop((handler, failing));
        assert!(
            fixture.drain().await?.is_empty(),
            "a failed call sent an answer"
        );
        Ok(())
    })
}
