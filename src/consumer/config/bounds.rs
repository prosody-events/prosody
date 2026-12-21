//! The defaults and the ranges of the consumer settings, and the validators
//! that check them.

use crate::ByteSize;
use crate::kafka::validate_millis;
use crate::util::validate_at_least;
use std::num::NonZeroU16;
use std::time::Duration;
use validator::ValidationError;

/// Default prefetch of each partition. See
/// [`ConsumerConfiguration::partition_prefetch`](super::ConsumerConfiguration::partition_prefetch).
pub(super) const DEFAULT_PARTITION_PREFETCH: ByteSize = ByteSize::bytes(128 << 10_u32);

/// Default size limit of one fetch response. See
/// [`ConsumerConfiguration::fetch_max_bytes`](super::ConsumerConfiguration::fetch_max_bytes).
pub(super) const DEFAULT_FETCH_MAX_BYTES: ByteSize = ByteSize::bytes(50 << 20_u32);

/// Default `max_concurrent_transactions`.
pub(super) const DEFAULT_CONCURRENT_TRANSACTIONS: NonZeroU16 = NonZeroU16::MIN.saturating_add(1);

/// Longest commit or statistics interval that librdkafka accepts. It also
/// limits the stall threshold, which the consumer adds to an instant.
const MAX_INTERVAL: Duration = Duration::from_hours(24);

/// Smallest prefetch librdkafka accepts: its queue limit counts whole KiB.
pub(super) const MIN_PARTITION_PREFETCH: u64 = 1 << 10_u32;

/// Largest prefetch librdkafka accepts as a partition fetch size.
pub(super) const MAX_PARTITION_PREFETCH: u64 = 1_000_000_000;

/// Smallest fetch response limit librdkafka accepts: the largest record it
/// accepts (`message.max.bytes`, 1 MB by default).
pub(super) const MIN_FETCH_MAX_BYTES: u64 = 1_000_000;

/// Largest fetch response limit librdkafka accepts: the response also needs
/// 512 bytes of framing inside a 32-bit size.
pub(super) const MAX_FETCH_MAX_BYTES: u64 = (1 << 31_u32) - 1 - 512;

/// Largest `max_uncommitted`, set or derived. The Kafka loader holds one
/// resolve batch of permits for each uncommitted message, so it holds at most
/// `MAX_UNCOMMITTED * RESOLVE_FANOUT` permits.
pub(crate) const MAX_UNCOMMITTED: usize = 1024;

/// Longest fetch wait. librdkafka warns unless the wait is at least one second
/// below its socket timeout, which keeps the 60-second default.
const MAX_FETCH_WAIT: Duration = Duration::from_secs(59);

/// Validates a commit or statistics interval, or the stall threshold. A zero
/// interval stops commits or reports, and makes the heartbeat loops spin.
pub(super) fn validate_interval(interval: &Duration) -> Result<(), ValidationError> {
    validate_millis(*interval, MAX_INTERVAL)
}

/// Validates the fetch wait. With a zero wait, an idle consumer sends fetch
/// requests without a pause.
pub(super) fn validate_fetch_wait(wait: &Duration) -> Result<(), ValidationError> {
    validate_millis(*wait, MAX_FETCH_WAIT)
}

/// Rejects a slab size below one second.
pub(super) fn validate_slab_size(size: &Duration) -> Result<(), ValidationError> {
    let reason = "Timer storage counts whole seconds";
    validate_at_least("PROSODY_SLAB_SIZE", *size, Duration::from_secs(1), reason)
}
