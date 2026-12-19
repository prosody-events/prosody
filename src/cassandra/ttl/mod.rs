//! Row TTLs that a write binds to `USING TTL`.
//!
//! Cassandra reads a TTL of 0 as "no TTL". A row that a write binds with 0
//! never expires, so a configured TTL must never bind 0.

use crate::timers::duration::CompactDuration;
use std::num::NonZeroU32;
use std::time::Duration;
use thiserror::Error;
use validator::ValidationError;

#[cfg(test)]
mod tests;

/// Cassandra's maximum TTL in seconds (~20 years).
pub const MAX_CASSANDRA_TTL_SECS: i64 = 630_720_000;

/// A configured row TTL: whole seconds from one minute to
/// [`MAX_CASSANDRA_TTL_SECS`].
///
/// The only constructor checks the range, so a `Ttl` never binds 0 and a row
/// that carries it always expires.
///
/// Do not merge this type with the peer `RegistrationTtl`. A lease has a lower
/// minimum and rounds up to keep its refresh margin.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Ttl(NonZeroU32);

impl Ttl {
    /// The shortest TTL a TTL setting accepts: one minute. A shorter TTL risks
    /// expiry before a consumer rebalance completes.
    pub(crate) const MIN: Self = Self(NonZeroU32::MIN.saturating_add(59));

    /// The TTL in whole seconds, ready to bind to a `USING TTL` placeholder.
    pub(crate) fn seconds(self) -> i32 {
        self.0.get().cast_signed()
    }
}

impl From<Ttl> for CompactDuration {
    fn from(ttl: Ttl) -> Self {
        Self::new(ttl.0.get())
    }
}

impl TryFrom<Duration> for Ttl {
    type Error = TtlError;

    /// Truncates `ttl` to whole seconds.
    fn try_from(ttl: Duration) -> Result<Self, TtlError> {
        if ttl.as_secs() < u64::from(Self::MIN.0.get()) {
            return Err(TtlError::BelowMinimum(ttl));
        }
        if ttl.as_secs() > MAX_CASSANDRA_TTL_SECS.cast_unsigned() {
            return Err(TtlError::AboveMaximum(ttl));
        }
        // The two checks keep the seconds from 60 to the maximum, which fits a
        // `u32`.
        NonZeroU32::new(ttl.as_secs() as u32)
            .map(Self)
            .ok_or(TtlError::BelowMinimum(ttl))
    }
}

/// Validates a TTL setting with the range that [`Ttl`] accepts.
///
/// # Errors
///
/// Returns a validation error for a TTL outside that range.
pub(crate) fn validate_ttl(ttl: &Duration) -> Result<(), ValidationError> {
    Ttl::try_from(*ttl)
        .map(drop)
        .map_err(|error| ValidationError::new("ttl").with_message(error.to_string().into()))
}

/// Binds whole seconds within Cassandra's ceiling. No expiry and larger TTLs
/// bind 0.
pub(crate) fn bind_ttl(ttl: Option<CompactDuration>) -> i32 {
    match ttl {
        Some(ttl) if i64::from(ttl.seconds()) <= MAX_CASSANDRA_TTL_SECS => ttl.seconds() as i32,
        _ => 0,
    }
}

/// A TTL outside the range that [`Ttl`] accepts.
#[derive(Clone, Copy, Debug, Error)]
pub enum TtlError {
    /// The TTL is shorter than one minute.
    #[error("the TTL {0:?} is shorter than one minute")]
    BelowMinimum(Duration),

    /// The TTL is longer than Cassandra's maximum of 630,720,000 seconds.
    #[error("the TTL {0:?} is longer than Cassandra's maximum of 630,720,000 seconds")]
    AboveMaximum(Duration),
}
