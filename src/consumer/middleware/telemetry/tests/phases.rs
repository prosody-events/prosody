//! The telemetry interval of a handler whose attempt ends with batch phases.

use super::*;
use crate::consumer::middleware::LeafHandler;
use crate::consumer::middleware::tests::test_support::{TestError, paused};
use crate::propagator::new_propagator;
use crate::state::session::StageVote;
use crate::state::tests::support::UnavailableState;
use color_eyre::eyre::{bail, ensure};
use quanta::{Clock, Mock};
use quickcheck::QuickCheck;
use serde_json::Value;
use std::future::{Ready, ready};
use std::time::Duration;

/// A handler that advances the telemetry clock by `elapsed` and returns its
/// scripted result. `elapsed` covers the handler call and the phases after
/// it, so the telemetry clock is read only at the invocation and at the end.
#[derive(Clone)]
struct Timed {
    mock: Arc<Mock>,
    elapsed: Duration,
    fails: bool,
}

impl Timed {
    fn call(&self) -> Ready<Result<(), TestError>> {
        self.mock.increment(self.elapsed);
        ready(if self.fails {
            Err(TestError(ErrorCategory::Transient))
        } else {
            Ok(())
        })
    }
}

impl FallibleHandler for Timed {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    fn on_message<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>>
    where
        C: EventContext<Payload = Value>,
    {
        self.call()
    }

    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>>
    where
        C: EventContext<Payload = Value>,
    {
        ready(Ok(()))
    }

    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>>
    where
        C: EventContext<Payload = Value>,
    {
        self.call()
    }

    async fn shutdown(self) {}
}

/// The interval from a handler's invocation to its end is the time of its
/// call, for a message and a timer, and for a success, a failed handler, and
/// failed phases. The phases at the end of its attempt never count.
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
        let vote = if abandoned {
            StageVote::Abandoned
        } else {
            StageVote::Ready
        };
        let (clock, mock) = Clock::mock();
        let (tx, mut rx) = broadcast::channel(8);
        let propagator = Arc::new(new_propagator());
        let handler = TelemetryHandler {
            handler: LeafHandler::new(Timed {
                mock,
                elapsed: work + phases,
                fails,
            }),
            sender: TelemetryPartitionSender::new("test-topic".into(), 0, tx, clock, propagator),
            source: Arc::from("test-group"),
        };
        let session = UnavailableState::new().with_stage(phases).with_vote(vote);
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
        ensure!(
            result.is_ok() != failed,
            "the attempt failed: {}",
            result.is_err()
        );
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
