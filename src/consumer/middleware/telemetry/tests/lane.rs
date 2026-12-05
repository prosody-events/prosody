//! The telemetry interval of a handler that waits on a batch lane.

use super::*;
use crate::batch::in_lane;
use crate::consumer::middleware::tests::test_support::TestError;
use crate::propagator::new_propagator;
use color_eyre::eyre::bail;
use quanta::{Clock, Mock};
use serde_json::Value;
use std::future::ready;
use std::time::Duration;
use tokio::time::sleep;

/// The time that the handler waits on a lane.
const LANE: Duration = Duration::from_millis(40);

/// The telemetry clock time of the handler call.
const WORK: Duration = Duration::from_millis(100);

/// A handler whose message call waits `LANE` on a lane within `WORK` of
/// telemetry clock time.
#[derive(Clone)]
struct LaneHandler(Arc<Mock>);

impl FallibleHandler for LaneHandler {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    async fn on_message<C>(
        &self,
        context: C,
        _message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        in_lane(&context, sleep(LANE)).await;
        self.0.increment(WORK);
        Ok(())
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
        ready(Ok(()))
    }

    async fn shutdown(self) {}
}

/// The interval from the invocation to the success of a handler excludes
/// the time that the handler waited on a lane.
#[tokio::test(start_paused = true)]
async fn handler_interval_excludes_lane_time() -> color_eyre::Result<()> {
    let (clock, mock) = Clock::mock();
    let (tx, mut rx) = broadcast::channel(8);
    let propagator = Arc::new(new_propagator());
    let handler = TelemetryHandler {
        handler: LaneHandler(mock),
        sender: TelemetryPartitionSender::new("test-topic".into(), 0, tx, clock, propagator),
        source: Arc::from("test-group"),
    };

    let result = handler
        .on_message(
            MockEventContext::new(),
            create_test_message()?,
            DemandType::Normal,
        )
        .await;

    assert!(result.is_ok(), "the handler failed: {result:?}");
    let events = collect_events(&mut rx);
    let keys: Vec<_> = events
        .iter()
        .filter_map(|event| match &*event.data {
            Data::Key(key) => Some((&key.state, event.timestamp)),
            _ => None,
        })
        .collect();
    let [
        (KeyState::HandlerInvoked, invoked),
        (KeyState::HandlerSucceeded, succeeded),
    ] = keys[..]
    else {
        bail!("the key events were {keys:?}");
    };
    assert_eq!(succeeded.duration_since(invoked) + LANE, WORK);
    Ok(())
}
