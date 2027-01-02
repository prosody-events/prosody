//! What the gRPC health service answers, and whose verdict it is.

use super::{Harness, SERVICES};
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::Result;
use color_eyre::eyre::ensure;
use tonic::Code;
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

/// A name this listener serves nothing under.
const UNSERVED: &str = "prosody.peer.v1.NotAService";

/// The peer port reports health for the process and each service.
#[test]
fn the_health_service_answers_on_the_peer_port() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let harness = Harness::shared().await?;
        let channel = harness.address.connect_lazy();
        let mut client = HealthClient::new(channel);
        for name in [""].into_iter().chain(SERVICES) {
            let answered = client.check(request(name)).await?.into_inner().status;
            ensure!(
                answered == i32::from(ServingStatus::Serving),
                "the listener serves a ready and live process, so {name:?} must be SERVING"
            );
        }
        let refused = client.check(request(UNSERVED)).await;
        ensure!(
            matches!(&refused, Err(status) if status.code() == Code::NotFound),
            "a name this listener does not serve must be NOT_FOUND over the wire"
        );
        Ok(())
    })
}

/// One health request for `service`.
fn request(service: &str) -> HealthCheckRequest {
    HealthCheckRequest {
        service: service.to_owned(),
    }
}
