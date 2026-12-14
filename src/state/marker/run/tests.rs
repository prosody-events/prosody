//! The wire format of the later ids, and their decode.

use super::{LaterIds, LaterIdsError};
use bytes::Bytes;
use color_eyre::eyre::{Result, ensure};
use quickcheck::QuickCheck;
use uuid::Uuid;

/// The `run_dedup_ids` column holds the 16 big-endian bytes of each id, in offset
/// order, with no header.
#[test]
fn frozen_later_ids_bytes() -> Result<()> {
    let first = Uuid::from_u128(0x0001_0203_0405_0607_0809_0A0B_0C0D_0E0F);
    let second = Uuid::from_u128(0xF0E1_D2C3_B4A5_9687_7869_5A4B_3C2D_1E0F);
    let list = LaterIds::new([first, second].into_iter());
    let frozen: [u8; 32] = [
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E,
        0x0F, 0xF0, 0xE1, 0xD2, 0xC3, 0xB4, 0xA5, 0x96, 0x87, 0x78, 0x69, 0x5A, 0x4B, 0x3C, 0x2D,
        0x1E, 0x0F,
    ];
    ensure!(list.as_bytes() == frozen, "the later ids bytes changed");
    let decoded = LaterIds::try_from(Bytes::copy_from_slice(&frozen))?;
    ensure!(
        decoded.ids().eq([first, second]),
        "the frozen bytes decode to other ids"
    );
    Ok(())
}

/// A list decodes to its ids in order, and its prefix keeps the order. A
/// prefix longer than the list is the whole list. A stored blob decodes only
/// when its length is a multiple of 16.
#[test]
fn prop_later_ids_decode() {
    fn property(ids: Vec<u128>, count: usize, junk: Vec<u8>) -> Result<bool> {
        let ids: Vec<Uuid> = ids.into_iter().map(Uuid::from_u128).collect();
        let list = LaterIds::new(ids.iter().copied());
        let decoded = LaterIds::try_from(Bytes::copy_from_slice(list.as_bytes()))?;
        ensure!(
            decoded.ids().eq(ids.iter().copied()),
            "the decode lost or moved an id"
        );
        ensure!(decoded.len() == ids.len());

        let count = count % (ids.len() + 3);
        let kept = count.min(ids.len());
        ensure!(
            list.prefix(count).ids().eq(ids[..kept].iter().copied()),
            "the prefix of {count} ids differs"
        );

        let length = junk.len();
        let decoded = LaterIds::try_from(Bytes::from(junk));
        if length.is_multiple_of(16) {
            ensure!(decoded.is_ok(), "a blob of {length} bytes failed to decode");
        } else {
            ensure!(
                decoded == Err(LaterIdsError(length)),
                "a blob of {length} bytes decoded"
            );
        }
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(Vec<u128>, usize, Vec<u8>) -> Result<bool>);
}
