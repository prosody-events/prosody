//! The telemetry interval of a handler whose attempt ends with batch phases.

use super::*;
use crate::consumer::middleware::LeafHandler;
use crate::consumer::middleware::tests::test_support::{ScriptedHandler, paused};
use crate::propagator::new_propagator;
use crate::state::session::StageStatus;
use crate::state::tests::support::UnavailableState;
use color_eyre::eyre::{bail, ensure};
use quanta::Clock;
use quickcheck::QuickCheck;
use std::time::Duration;

/// The interval from the invocation of a handler to its end is the time of its
/// call. This holds for a message and a timer, and for a success, a failed
/// handler, and failed phases. The phases at the end of its attempt never
/// count.
#[test]
fn prop_handler_interval_ends_at_return() {
    fn property(
        work: u8,
        phases: u8,
        fails: bool,
        abandoned: bool,
        timer: bool,
    ) -> color_eyre::Result<()> {
        let work = Duration::from_millis(u64::from(work));
        // A failed handler call stages nothing, so its phases take no time.
        let phases = if fails {
            Duration::ZERO
        } else {
            Duration::from_millis(u64::from(phases))
        };
        let status = if abandoned {
            StageStatus::Abandoned
        } else {
            StageStatus::Ready
        };
        let (clock, mock) = Clock::mock();
        // The advance covers the call and the phases after it, so telemetry
        // reads the clock only at the invocation and at the end.
        let scripted = if fails {
            ScriptedHandler::always_failing(ErrorCategory::Transient)
        } else {
            ScriptedHandler::success()
        };
        let (tx, mut rx) = broadcast::channel(8);
        let propagator = Arc::new(new_propagator());
        let handler = TelemetryHandler {
            handler: LeafHandler::new(scripted.with_clock_advance(mock, work + phases)),
            sender: TelemetryPartitionSender::new("test-topic".into(), 0, tx, clock, propagator),
            source: Arc::from("test-group"),
        };
        let session = UnavailableState::new()
            .with_stage(phases)
            .with_status(status);
        let context = MockEventContext::new().with_session(session);

        let result = paused(async {
            Ok(if timer {
                let trigger = create_test_trigger();
                handler.on_timer(context, trigger, DemandType::Normal).await
            } else {
                let message = create_test_message()?;
                handler
                    .on_message(context, message, DemandType::Normal)
                    .await
            })
        })?;

        let failed = fails || abandoned;
        ensure!(result.is_ok() != failed, "attempt error {:?}", result.err());
        let events = collect_events(&mut rx);
        let keys: Vec<_> = events
            .iter()
            .filter_map(|event| match &*event.data {
                Data::Key(key) => Some((&key.state, event.timestamp)),
                _ => None,
            })
            .collect();
        let [(KeyState::HandlerInvoked, invoked), (state, ended)] = keys[..] else {
            bail!("the key events were {keys:?}");
        };
        let ended_ok = match state {
            KeyState::HandlerSucceeded => true,
            KeyState::HandlerFailed => false,
            KeyState::HandlerInvoked => bail!("the handler ended in {state:?}"),
        };
        ensure!(ended_ok != failed, "the handler ended in {state:?}");
        let interval = ended.duration_since(invoked);
        ensure!(
            interval == work,
            "interval {interval:?}, handler call {work:?}"
        );
        Ok(())
    }
    QuickCheck::new()
        .quickcheck(property as fn(u8, u8, bool, bool, bool) -> color_eyre::Result<()>);
}
