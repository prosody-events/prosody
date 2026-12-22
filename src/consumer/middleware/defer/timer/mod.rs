//! A deferred application timer stays in the queue until settlement.
//! One retry wakes the key. The queue selects the earliest delivery.
//! The retry and the delivery have independent times and tags.

pub mod context;
pub mod handler;
pub mod middleware;
pub(super) mod replacement;
pub mod store;

#[cfg(test)]
mod tests;

pub use context::{TimerDeferContext, TimerDeferContextError};
pub use handler::TimerDeferHandler;
pub use middleware::{TimerDeferMiddleware, TimerDeferProvider};
pub(crate) use replacement::FinalTimer;
pub use store::TimerDeferStore;
