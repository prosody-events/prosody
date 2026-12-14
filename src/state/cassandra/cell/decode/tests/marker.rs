//! Marker rows decode by coordinate and keep valid later ids.

use super::super::{CellCorruptReason, decode_marker_row};
use super::{message_event, raw_event};
use crate::cassandra::encoding::Encoding;
use crate::state::cassandra::error::CassandraCellStoreError;
use crate::state::marker::{EventMarker, MarkerState, encode_marker_payload};
use crate::state::tests::support::evidence;
use crate::timers::duration::CompactDuration;
use color_eyre::eyre::Result;
use quickcheck::QuickCheck;

/// Coordinates select the marker shape. Both rows require a valid payload.
/// Both rows keep later ids whose length is a multiple of 16, and reject
/// any other length.
#[test]
fn prop_marker_slice_decodes_by_coordinate() {
    fn prop(
        coordinate: Vec<u8>,
        legacy: bool,
        metadata: i32,
        run: Vec<u8>,
        valid: bool,
    ) -> Result<bool> {
        let run = run_column(run, valid);
        let column = Some(run.as_slice());
        let marker =
            EventMarker::frozen(message_event(), &[], Vec::new(), &evidence([].into(), None));
        let payload = encode_marker_payload(&marker)?;
        let mut state = MarkerState::default();
        let legacy_ttl = Some(CompactDuration::new(3600));
        let data = if legacy {
            &payload[..8]
        } else {
            payload.as_ref()
        };
        let staged = decode_marker_row(
            &mut state,
            (
                &[],
                Some(data),
                Some(i16::from(Encoding::Raw)),
                Some(if legacy { 1_i32 } else { 2_i32 }),
                Some(raw_event()),
                column,
            ),
            legacy_ttl,
        );
        let committed = |state: &mut MarkerState| {
            decode_marker_row(
                state,
                (
                    &[1],
                    Some(&payload),
                    Some(i16::from(Encoding::Raw)),
                    Some(2_i32),
                    Some(raw_event()),
                    column,
                ),
                None,
            )
        };
        if !valid {
            return Ok(rejects_run(&staged) && rejects_run(&committed(&mut state)));
        }

        staged?;
        assert_eq!(
            state.staged.as_ref().map(EventMarker::evidence_ttl),
            Some(CompactDuration::new(3600))
        );
        assert_eq!(
            state.staged.as_ref().map(|marker| marker.run().as_bytes()),
            Some(run.as_slice())
        );
        assert!(
            decode_marker_row(
                &mut state,
                (
                    &[1],
                    None,
                    Some(-1),
                    Some(metadata),
                    Some(raw_event()),
                    None
                ),
                None,
            )
            .is_err()
        );
        committed(&mut state)?;
        assert_eq!(
            state.committed.as_ref().map(|marker| marker.event),
            Some(message_event())
        );
        assert_eq!(
            state.committed.as_ref().map(|marker| marker.run.as_bytes()),
            Some(run.as_slice())
        );
        // Prefix every generated coordinate with 2, outside both valid marker
        // coordinates.
        let invalid: Vec<_> = [2_u8].into_iter().chain(coordinate).collect();
        Ok(matches!(
            decode_marker_row(
                &mut state,
                (&invalid, None, None, None, Some(raw_event()), None),
                None
            ),
            Err(CassandraCellStoreError::CorruptCell(
                CellCorruptReason::MarkerCoordinate
            ))
        ))
    }
    QuickCheck::new().quickcheck(prop as fn(Vec<u8>, bool, i32, Vec<u8>, bool) -> Result<bool>);
}

/// A run column from `bytes`: a multiple of 16 bytes when `valid`, and any
/// other length otherwise.
fn run_column(mut bytes: Vec<u8>, valid: bool) -> Vec<u8> {
    if valid {
        bytes.truncate(bytes.len() / 16 * 16);
    } else if bytes.len().is_multiple_of(16) {
        bytes.push(0);
    }
    bytes
}

/// Whether `result` rejects the run column of a marker row.
fn rejects_run(result: &Result<(), CassandraCellStoreError>) -> bool {
    matches!(
        result,
        Err(CassandraCellStoreError::CorruptCell(
            CellCorruptReason::LaterIds(_)
        ))
    )
}
