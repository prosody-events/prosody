//! Metric instruments for tiered message loads.
//!
//! Attributes use fixed values. They never contain a topic, key, or offset.

use crate::error::ClassifyError;
use opentelemetry::KeyValue;
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use quanta::Instant;
use std::sync::LazyLock;

/// The label of the memory tier.
pub(super) const MEMORY: &str = "memory";

/// The label of the durable tier.
pub(super) const CASSANDRA: &str = "cassandra";

/// The label of the backstop.
pub(super) const KAFKA: &str = "kafka";

/// The duration of each load, by the tier that answered it.
static LOAD_DURATION: LazyLock<Histogram<f64>> = LazyLock::new(|| {
    meter("prosody")
        .f64_histogram("prosody.loader.load.duration")
        .with_description("Duration of message loads by the tier that answered")
        .with_unit("s")
        .build()
});

/// Records one load that `tier` answered, or failed in the case of an error.
pub(super) fn load<T, E: ClassifyError>(
    tier: &'static str,
    started: Instant,
    result: &Result<T, E>,
) {
    let outcome = match result {
        Ok(_) => "ok",
        Err(error) => error.classify_error().as_str(),
    };
    LOAD_DURATION.record(
        started.elapsed().as_secs_f64(),
        &[
            KeyValue::new("tier", tier),
            KeyValue::new("outcome", outcome),
        ],
    );
}
