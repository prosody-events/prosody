//! Properties of the TTL range check and the TTL binding.

use super::{MAX_CASSANDRA_TTL_SECS, Ttl, bind_ttl, validate_ttl};
use crate::timers::duration::CompactDuration;
use quickcheck_macros::quickcheck;
use std::time::Duration;

/// TTLs within the ceiling retain their seconds. Missing and larger TTLs bind
/// 0.
#[quickcheck]
fn ttl_bindings_preserve_finite_retention(seconds: Option<u32>) -> bool {
    let bound = i64::from(bind_ttl(seconds.map(CompactDuration::new)));
    match seconds {
        None => bound == 0,
        Some(seconds) => {
            if i64::from(seconds) <= MAX_CASSANDRA_TTL_SECS {
                bound == i64::from(seconds)
            } else {
                bound == 0
            }
        }
    }
}

/// A TTL is valid exactly from one minute to Cassandra's ceiling, and the
/// setting validator agrees. A valid TTL binds its whole seconds, so it never
/// binds 0. Each case lands near a range boundary or the `u32` limit.
#[quickcheck]
fn a_ttl_binds_its_seconds_only_within_the_range(anchor: u8, offset: i16, nanos: u32) -> bool {
    let anchor =
        [0_i64, 60_i64, MAX_CASSANDRA_TTL_SECS, i64::from(u32::MAX)][usize::from(anchor % 4)];
    let seconds = (anchor + i64::from(offset)).max(0).cast_unsigned();
    let ttl = Duration::new(seconds, nanos % 1_000_000_000);
    let valid = ttl >= Duration::from_mins(1) && seconds <= MAX_CASSANDRA_TTL_SECS.cast_unsigned();

    validate_ttl(&ttl).is_ok() == valid
        && match Ttl::try_from(ttl) {
            Ok(bound) => valid && u64::from(bound.seconds().cast_unsigned()) == seconds,
            Err(_) => !valid,
        }
}
