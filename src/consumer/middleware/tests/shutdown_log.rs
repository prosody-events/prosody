//! What the log middleware reports when a shutdown ends an event.

use super::*;
use crate::consumer::EventHandler;
use crate::consumer::middleware::log::LogMiddleware;
use crate::consumer::middleware::providers::FallibleCloneProvider;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, RecordingTimer, ScriptedHandler, create_test_trigger,
};
use crate::test_util::capture_events;
use color_eyre::eyre::{Result, ensure};
use tracing::Level;

/// A `Terminal` abort during a shutdown is routine, so it logs no error. Any
/// other failure discards the event, so it logs an error during a shutdown too.
#[tokio::test]
async fn only_a_terminal_abort_in_a_shutdown_logs_no_error() -> Result<()> {
    for category in [
        ErrorCategory::Transient,
        ErrorCategory::Permanent,
        ErrorCategory::Terminal,
    ] {
        for shutdown in [false, true] {
            let (events, _guard) = capture_events(Level::ERROR);
            let provider = FallibleCloneProvider::new(ScriptedHandler::always_failing(category));
            let handler = FallibleHandlerProvider::handler_for_partition(
                &LogMiddleware::new().with_provider(provider),
                "test-topic".into(),
                0,
            );
            let context = MockEventContext::new();
            if shutdown {
                context.request_shutdown();
            }
            let (timer, ..) = RecordingTimer::new(create_test_trigger());
            EventHandler::on_timer(&handler, context, timer, DemandType::Normal).await;

            let errors = events.at(Level::ERROR);
            let silent = shutdown && category == ErrorCategory::Terminal;
            ensure!(
                errors.is_empty() == silent,
                "{category:?}, shutdown {shutdown}: {errors:#?}"
            );
        }
    }
    Ok(())
}
