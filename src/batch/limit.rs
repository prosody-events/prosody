//! The size limit of a batch definition, and the size of a lane member.

use super::Batch;
use std::num::NonZeroUsize;

/// The size limit of a definition, which
/// [`Definition::limit`](super::Definition::limit) sets. Without a limit,
/// Prosody reads no size.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Limit(pub(super) Option<NonZeroUsize>);

/// The size of an object that joins a lane, which is below the limit of its
/// definition. Only [`Limit::member`] makes it from an object, so a member at
/// its limit never joins a lane. A free seat holds the default, zero, which is
/// below every limit.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct MemberSize(usize);

impl Limit {
    /// The size of `batch`: its own size, or `messages` when it has none.
    /// Zero without a limit, so no size is read.
    pub(crate) fn size<B: Batch>(self, batch: &B, messages: usize) -> usize {
        if self.0.is_none() {
            return 0;
        }
        batch.size().unwrap_or(messages)
    }

    /// The size of `batch` as a lane member, by [`size`](Self::size).
    /// `None` for an object at its limit, which flushes alone.
    pub(crate) fn member<B: Batch>(self, batch: &B, messages: usize) -> Option<MemberSize> {
        let size = self.size(batch, messages);
        (!self.reached(size)).then_some(MemberSize(size))
    }

    /// Whether `size` is at the limit or above. Never true without a limit.
    pub(crate) fn reached(self, size: usize) -> bool {
        self.0.is_some_and(|limit| size >= limit.get())
    }

    /// Whether a group of size `sum` can take a member of `size` and stay
    /// within the limit. Always true without a limit.
    pub(crate) fn takes(self, sum: usize, size: MemberSize) -> bool {
        self.0.is_none_or(|limit| {
            sum.checked_add(size.0)
                .is_some_and(|total| total <= limit.get())
        })
    }
}

impl MemberSize {
    pub(crate) fn get(self) -> usize {
        self.0
    }
}
