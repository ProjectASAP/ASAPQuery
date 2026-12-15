//! An exact accumulator's state bytes: a two-byte header, then the
//! planner executor's view layout of the state (`StateColumn::view_bytes`):
//!
//! ```text
//! [ format version: u8 = 1 | kind: u8 (0 Sum, 1 Count, 2 Min, 3 Max) | record ]
//! ```
//!
//! Sketch states (ASAPv1 bytes) carry no such header.

use asap_types::summary_type::ExactKind;

/// The format version byte of an exact state.
pub const EXACT_STATE_FORMAT_V1: u8 = 1;

/// The kind byte of `kind`: 0 `Sum`, 1 `Count`, 2 `Min`, 3 `Max`; `None`
/// for a kind a collector does not build (the order-sensitive ones).
pub fn exact_kind_byte(kind: ExactKind) -> Option<u8> {
    match kind {
        ExactKind::Sum => Some(0),
        ExactKind::Count => Some(1),
        ExactKind::Min => Some(2),
        ExactKind::Max => Some(3),
        _ => None,
    }
}

/// `record` behind the header of a `kind` state; `None` for a kind
/// without a kind byte ([`exact_kind_byte`]).
pub fn frame_exact_state(kind: ExactKind, record: &[u8]) -> Option<Vec<u8>> {
    let kind_byte = exact_kind_byte(kind)?;
    let mut bytes = Vec::with_capacity(2 + record.len());
    bytes.extend_from_slice(&[EXACT_STATE_FORMAT_V1, kind_byte]);
    bytes.extend_from_slice(record);
    Some(bytes)
}

/// The record of an exact state of `expected` kind. Errs, saying why, for
/// a format version other than 1, a missing header, or another kind.
pub fn unframe_exact_state(expected: ExactKind, bytes: &[u8]) -> Result<&[u8], String> {
    let [version, kind_byte, record @ ..] = bytes else {
        return Err("an exact state shorter than its 2-byte header".into());
    };
    if *version != EXACT_STATE_FORMAT_V1 {
        return Err(format!(
            "exact state format version {version}; this reader reads version 1"
        ));
    }
    if Some(*kind_byte) != exact_kind_byte(expected) {
        return Err(format!(
            "exact state kind byte {kind_byte}, not the view's {expected:?}"
        ));
    }
    Ok(record)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_states_frame_and_unframe() {
        let framed = frame_exact_state(ExactKind::Min, &[9, 9]).unwrap();
        assert_eq!(framed, [1, 2, 9, 9]);
        assert_eq!(
            unframe_exact_state(ExactKind::Min, &framed),
            Ok(&[9u8, 9][..])
        );
        assert!(unframe_exact_state(ExactKind::Max, &framed)
            .unwrap_err()
            .contains("kind byte 2"));
        assert!(unframe_exact_state(ExactKind::Min, &[2, 2, 9])
            .unwrap_err()
            .contains("version 2"));
        assert!(unframe_exact_state(ExactKind::Min, &[1]).is_err());
        assert_eq!(frame_exact_state(ExactKind::Counter, &[]), None);
    }
}
