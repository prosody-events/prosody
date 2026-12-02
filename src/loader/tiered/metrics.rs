//! Metric instruments for tiered message loads.
//!
//! Attributes use fixed values. They never contain a topic, key, or offset.

use crate::error::ClassifyError;
use opentelemetry::KeyValue;
use opentelemetry::global::meter;
use opentelemetry::metrics::{Counter, Histogram};
use quanta::Instant;
use std::sync::LazyLock;

/// The name of the memory tier.
pub(super) const MEMORY: &str = "memory";

pub(super) const HIT: &str = "hit";
pub(super) const MISS: &str = "miss";
pub(super) const STORED: &str = "stored";
pub(super) const OVERSIZE: &str = "oversize";
pub(super) const FAILED: &str = "failed";

/// The duration of each load, by the tier that answered it.
static LOAD_DURATION: LazyLock<Histogram<f64>> = LazyLock::new(|| {
    meter("prosody")
        .f64_histogram("prosody.loader.load.duration")
        .with_description("Duration of message loads by the tier that answered")
        .with_unit("s")
        .build()
});

/// Durable tier reads and writes, by outcome.
static CACHE_OPERATIONS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    meter("prosody")
        .u64_counter("prosody.loader.cache.operations")
        .with_description("Durable message cache reads and writes by outcome")
        .with_unit("{operation}")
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

/// Counts one durable tier read with outcome `hit`, `miss`, or `failed`.
pub(super) fn read(tier: &'static str, outcome: &'static str) {
    operation(tier, "read", outcome);
}

/// Counts one durable tier write with outcome `stored`, `oversize`, or
/// `failed`.
pub(super) fn write(tier: &'static str, outcome: &'static str) {
    operation(tier, "write", outcome);
}

fn operation(tier: &'static str, operation: &'static str, outcome: &'static str) {
    CACHE_OPERATIONS.add(
        1,
        &[
            KeyValue::new("tier", tier),
            KeyValue::new("operation", operation),
            KeyValue::new("outcome", outcome),
        ],
    );
}
