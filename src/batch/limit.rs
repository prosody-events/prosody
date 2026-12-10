//! The limits of a batch definition, and the load of a group member.

use super::Measure;
use super::erased::ErasedBatchError;
use futures::future::BoxFuture;
use std::iter::Sum;
use std::num::NonZeroUsize;
use std::ops::Add;
use tracing::warn;

/// The size reader of a batch type: [`Measure::size`], or the `size` method of
/// a language client's object.
type SizeOf<B> = fn(&B) -> SizeRead;

/// The size of one object: known now, or a read through a language client.
/// The read keeps its own reference to the object, so no lock waits for it.
pub(crate) enum SizeRead {
    Now(usize),
    Client(BoxFuture<'static, Result<usize, ErasedBatchError>>),
}

/// The limits of a definition: a size, which
/// [`Definition::max_size`](super::Definition::max_size) sets, and a message
/// count, which [`Definition::max_messages`](super::Definition::max_messages)
/// sets. The first limit that a load reaches decides. Without a size limit,
/// Prosody reads no size.
pub(crate) struct Limit<B> {
    /// The size limit, and the [`Measure::size`] of the batch type.
    size: Option<(NonZeroUsize, SizeOf<B>)>,
    messages: Option<NonZeroUsize>,
}

/// The work of one object or one group: its size and its messages. The size
/// is zero without a size limit.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Load {
    size: usize,
    messages: usize,
}

/// The load of an object that joins a group, which is below each limit of
/// its definition. Only [`Limit::member`] makes it from an object, so a member
/// at a limit never joins a group.
#[derive(Clone, Copy, Debug)]
pub(crate) struct MemberSize(Load);

impl<B> Limit<B> {
    /// These limits with a message limit of `messages`.
    pub(crate) fn with_messages(self, messages: NonZeroUsize) -> Self {
        Self {
            messages: Some(messages),
            ..self
        }
    }

    /// These limits with a size limit of `size`, which `read` reads.
    pub(crate) fn with_size_read(self, size: NonZeroUsize, read: SizeOf<B>) -> Self {
        Self {
            size: Some((size, read)),
            ..self
        }
    }

    /// Whether the limits include a size limit.
    pub(crate) fn sized(self) -> bool {
        self.size.is_some()
    }

    /// The load of `batch`, which holds the work of `messages` messages. The
    /// future does not borrow `batch`. A failed client read gives the largest
    /// size, so the object counts as full.
    pub(crate) fn load(self, batch: &B, messages: usize) -> impl Future<Output = Load> + use<B> {
        let read = self.size.map(|(_, size)| size(batch));
        async move {
            let size = match read {
                None => 0,
                Some(SizeRead::Now(size)) => size,
                Some(SizeRead::Client(read)) => read.await.unwrap_or_else(|error| {
                    warn!(
                        %error,
                        "The size method of a batch object of a language client failed, so \
                         Prosody treats the object as full. The object flushes alone and ends \
                         its run. Find why the size method failed."
                    );
                    usize::MAX
                }),
            };
            Load { size, messages }
        }
    }

    /// The load of `batch` as a group member, by [`load`](Self::load).
    /// `None` for an object at a limit, which flushes alone.
    pub(crate) fn member(
        self,
        batch: &B,
        messages: usize,
    ) -> impl Future<Output = Option<MemberSize>> + use<B> {
        let load = self.load(batch, messages);
        async move {
            let load = load.await;
            (!self.reached(load)).then_some(MemberSize(load))
        }
    }

    /// Whether `load` is at a limit or above. Never true without a limit.
    pub(crate) fn reached(self, load: Load) -> bool {
        let at = |limit: Option<NonZeroUsize>, value: usize| {
            limit.is_some_and(|limit| value >= limit.get())
        };
        at(self.size.map(|(limit, _)| limit), load.size) || at(self.messages, load.messages)
    }

    /// Whether a group of load `sum` is below each limit, and can take a
    /// member of `size` and stay within each limit. A full group takes no
    /// member, even a member of size zero. Always true without a limit.
    pub(crate) fn takes(self, sum: Load, size: MemberSize) -> bool {
        let within = |limit: Option<NonZeroUsize>, value: usize| {
            limit.is_none_or(|limit| value <= limit.get())
        };
        let total = sum + size.0;
        !self.reached(sum)
            && within(self.size.map(|(limit, _)| limit), total.size)
            && within(self.messages, total.messages)
    }
}

impl<B: Measure> Limit<B> {
    /// These limits with a size limit of `size`, in the unit of
    /// [`Measure::size`].
    pub(crate) fn with_size(self, size: NonZeroUsize) -> Self {
        self.with_size_read(size, |batch| SizeRead::Now(batch.size()))
    }
}

impl MemberSize {
    pub(crate) fn get(self) -> Load {
        self.0
    }
}

impl<B> Clone for Limit<B> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<B> Copy for Limit<B> {}

impl<B> Default for Limit<B> {
    fn default() -> Self {
        Self {
            size: None,
            messages: None,
        }
    }
}

/// A sum that saturates: a load past `usize::MAX` is past every limit.
impl Add for Load {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            size: self.size.saturating_add(other.size),
            messages: self.messages.saturating_add(other.messages),
        }
    }
}

impl Sum for Load {
    fn sum<I: Iterator<Item = Self>>(loads: I) -> Self {
        loads.fold(Self::default(), Add::add)
    }
}
