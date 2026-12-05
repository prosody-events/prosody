//! The wire format of a run list, and its decode.

use super::{RunList, RunListError};
use crate::error::{ClassifyError, ErrorCategory};
use bytes::Bytes;
use color_eyre::eyre::{Result, ensure};
use quickcheck::QuickCheck;
use uuid::Uuid;

/// The `run_dedup` column holds the 16 big-endian bytes of each id, in offset
/// order, with no header.
#[test]
fn frozen_run_list_bytes() -> Result<()> {
    let first = Uuid::from_u128(0x0001_0203_0405_0607_0809_0A0B_0C0D_0E0F);
    let second = Uuid::from_u128(0xF0E1_D2C3_B4A5_9687_7869_5A4B_3C2D_1E0F);
    let list = RunList::new([first, second].into_iter());
    let frozen: [u8; 32] = [
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E,
        0x0F, 0xF0, 0xE1, 0xD2, 0xC3, 0xB4, 0xA5, 0x96, 0x87, 0x78, 0x69, 0x5A, 0x4B, 0x3C, 0x2D,
        0x1E, 0x0F,
    ];
    ensure!(list.as_bytes() == frozen, "the run list bytes changed");
    let decoded = RunList::try_from(Bytes::copy_from_slice(&frozen))?;
    ensure!(
        decoded.ids().eq([first, second]),
        "the frozen bytes decode to other ids"
    );
    Ok(())
}

/// A list decodes to its ids in order, and its prefix split keeps the order.
/// A stored blob whose length is not a multiple of 16 fails `Permanent`.
#[test]
fn prop_run_list_decodes() {
    fn property(ids: Vec<u128>, split: usize, junk: Vec<u8>) -> Result<bool> {
        let ids: Vec<Uuid> = ids.into_iter().map(Uuid::from_u128).collect();
        let list = RunList::new(ids.iter().copied());
        let decoded = RunList::try_from(Bytes::copy_from_slice(list.as_bytes()))?;
        ensure!(
            decoded.ids().eq(ids.iter().copied()),
            "the decode lost or moved an id"
        );
        ensure!(decoded.len() == ids.len());

        let count = split % (ids.len() + 1);
        let (head, tail) = list.split(count);
        ensure!(head.ids().eq(ids[..count].iter().copied()));
        ensure!(tail.ids().eq(ids[count..].iter().copied()));

        let length = junk.len();
        if !length.is_multiple_of(16) {
            let error = RunList::try_from(Bytes::from(junk));
            ensure!(
                error == Err(RunListError(length)),
                "a blob of {length} bytes decoded"
            );
            ensure!(RunListError(length).classify_error() == ErrorCategory::Permanent);
        }
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(Vec<u128>, usize, Vec<u8>) -> Result<bool>);
}
