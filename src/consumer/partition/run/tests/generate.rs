//! The generators of the scripts of the run harness.

use std::iter::{empty, once};
use std::num::NonZeroUsize;

use quickcheck::{Arbitrary, Gen};
use strum::VariantArray;

use super::KEYS;
use super::leaf::{Script, Step};
use crate::batch::tests::probe::{self, PLAIN};
use crate::error::ErrorCategory;

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        match u8::arbitrary(g) % 16 {
            0 => Self::Permanent,
            1 => Self::Heals(usize::arbitrary(g) % 2 + 2),
            2 => Self::Poison,
            3 => Self::Commit,
            4 => Self::Rollback,
            5 => Self::Pass,
            // Cancels need earlier timers, so timers come twice as often.
            6 | 13 => Self::Timer,
            7 => Self::Repeat,
            8 => Self::Checkpoint,
            9 => Self::Request,
            10 => Self::Excise,
            11 => Self::Send {
                id: bool::arbitrary(g),
            },
            12 => Self::Cancel {
                clear: u8::arbitrary(g) % 4 == 0,
            },
            _ => Self::Count,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        match self {
            Self::Count => Box::new(empty()),
            _ => Box::new(once(Self::Count)),
        }
    }
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let len = usize::arbitrary(g) % 16 + 1;
        Self {
            messages: (0..len)
                .map(|_| (u8::arbitrary(g) % KEYS, Step::arbitrary(g)))
                .collect(),
            limit: usize::arbitrary(g) % 6 + 1,
            batch: bool::arbitrary(g).then(|| probe::Script {
                max_size: NonZeroUsize::new(usize::from(u8::arbitrary(g) % 6)),
                max_messages: NonZeroUsize::new(usize::from(u8::arbitrary(g) % 6)),
                ..PLAIN
            }),
            promotes: (u8::arbitrary(g) % 4 == 0).then(|| {
                let category = usize::arbitrary(g) % ErrorCategory::VARIANTS.len();
                (u8::arbitrary(g) % 3 + 1, ErrorCategory::VARIANTS[category])
            }),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let (limit, batch, promotes) = (self.limit, self.batch, self.promotes);
        Box::new(
            self.messages
                .shrink()
                .filter(|m| !m.is_empty())
                .map(move |messages| Self {
                    messages,
                    limit,
                    batch,
                    promotes,
                }),
        )
    }
}
