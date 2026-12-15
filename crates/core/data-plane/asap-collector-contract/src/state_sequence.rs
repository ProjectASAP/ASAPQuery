//! A collector view state's state sequence and the sequence frame that carries
//! its place in it in front of the state's bytes.

/// A collector view state's place in its state sequence: the records one collector
/// instance (`collector_instance_id`) sends for one (view, series, window), numbered
/// from 0. Record 0 is a full state (the samples folded into the window when
/// it was sent); record `n ≥ 1` is a delta on record `n − 1` (the state of the
/// samples folded since). The instance id is the metric's
/// [`crate::metadata::COLLECTOR_INSTANCE_ID`] metadata; the sequence is in the
/// sequence frame around the state's bytes ([`StateSequence::frame`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct StateSequence {
    /// The collector instance: a random number drawn at start.
    pub collector_instance_id: u64,
    /// 0 for a full; a delta's base is `sequence − 1`.
    pub sequence: u64,
}

/// The first byte of a version 1 sequence frame. The high nibble `0xA` marks
/// a sequence frame and the low one is its version; an ASAPv1 envelope starts
/// with `b'A'` (`0x41`), so a bare one is never taken for a frame.
pub const SEQUENCE_FRAME_V1: u8 = 0xA1;
/// The flags byte's bit of a delta; the other bits are 0.
const SEQUENCE_FRAME_DELTA: u8 = 0x01;

impl StateSequence {
    /// A delta's base sequence; `None` for a full.
    pub fn base_sequence(&self) -> Option<u64> {
        self.sequence.checked_sub(1)
    }

    /// `state_bytes` behind this record's sequence frame, the bytes of its
    /// `asap.state`:
    ///
    /// ```text
    /// [ 0xA1 | flags:u8 (bit 0: delta) | sequence:uleb128
    ///        | base_sequence:uleb128 (deltas only) | state bytes ]
    /// ```
    ///
    /// A full is 3 bytes longer than its state bytes (`A1 00 00`); a delta
    /// below sequence 128 is 4 longer. The instance id is not in the frame: it is
    /// the metric's, shared by all of its points.
    pub fn frame(&self, state_bytes: &[u8]) -> Vec<u8> {
        let mut framed = Vec::with_capacity(state_bytes.len() + 2 + 2 * 10);
        framed.push(SEQUENCE_FRAME_V1);
        match self.base_sequence() {
            None => {
                framed.push(0);
                push_uleb128(&mut framed, self.sequence);
            }
            Some(base) => {
                framed.push(SEQUENCE_FRAME_DELTA);
                push_uleb128(&mut framed, self.sequence);
                push_uleb128(&mut framed, base);
            }
        }
        framed.extend_from_slice(state_bytes);
        framed
    }

    /// The sequence of a framed state ([`Self::frame`]) and its state
    /// bytes. Errs, saying why, for bytes that are no version 1 frame (a
    /// bare ASAPv1 envelope from a collector without sequence frames, or
    /// another frame version), with unknown flags, a truncated or
    /// overflowing varint, or a kind that disagrees with its sequence and
    /// base (a full is sequence 0, a delta `n ≥ 1` has base `n − 1`).
    pub fn unframe(bytes: &[u8]) -> Result<(u64, &[u8]), String> {
        match bytes.first() {
            Some(&SEQUENCE_FRAME_V1) => {}
            Some(_) if bytes.starts_with(b"ASAPv1") => {
                return Err("a bare ASAPv1 state without a sequence frame".into())
            }
            Some(&first) if first >> 4 == 0xA => {
                return Err(format!(
                    "sequence frame version {}; this reader reads version 1",
                    first & 0x0F
                ))
            }
            _ => return Err("not a sequence frame".into()),
        }
        let flags = *bytes.get(1).ok_or("a truncated sequence frame")?;
        if flags & !SEQUENCE_FRAME_DELTA != 0 {
            return Err(format!("unknown sequence frame flags {flags:#04x}"));
        }
        let mut rest = &bytes[2..];
        let sequence = read_uleb128(&mut rest)?;
        if flags & SEQUENCE_FRAME_DELTA == 0 {
            if sequence != 0 {
                return Err(format!("a full has sequence {sequence}, not 0"));
            }
        } else {
            let base = read_uleb128(&mut rest)?;
            if sequence == 0 || base != sequence - 1 {
                return Err(format!(
                    "a delta of sequence {sequence} has base {base}, not its sequence − 1"
                ));
            }
        }
        Ok((sequence, rest))
    }
}

/// Appends `value` as unsigned LEB128 (a protobuf varint).
pub fn push_uleb128(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let byte = (value & 0x7F) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

fn read_uleb128(bytes: &mut &[u8]) -> Result<u64, String> {
    let mut value = 0u64;
    for (i, &byte) in bytes.iter().enumerate().take(10) {
        let bits = u64::from(byte & 0x7F);
        if i == 9 && bits > 1 {
            return Err("a sequence frame varint overflows u64".into());
        }
        value |= bits << (7 * i);
        if byte & 0x80 == 0 {
            *bytes = &bytes[i + 1..];
            return Ok(value);
        }
    }
    Err("a truncated sequence frame varint".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The sequence frame's bytes, pinned.
    #[test]
    fn sequence_frames_are_these_bytes_and_round_trip() {
        let state = b"ASAPv1\x01rest";
        let state_sequence = |sequence| StateSequence {
            collector_instance_id: 7,
            sequence,
        };
        let cases: [(u64, &[u8]); 3] = [
            (0, &[0xA1, 0x00, 0x00]),
            (1, &[0xA1, 0x01, 0x01, 0x00]),
            (300, &[0xA1, 0x01, 0xAC, 0x02, 0xAB, 0x02]),
        ];
        for (sequence, head) in cases {
            let framed = state_sequence(sequence).frame(state);
            assert_eq!(&framed[..head.len()], head, "sequence {sequence}");
            assert_eq!(&framed[head.len()..], state);
            assert_eq!(StateSequence::unframe(&framed), Ok((sequence, &state[..])));
        }
        let max = state_sequence(u64::MAX).frame(state);
        assert_eq!(StateSequence::unframe(&max), Ok((u64::MAX, &state[..])));
    }

    /// Bytes that are no version 1 sequence frame, or whose kind disagrees
    /// with its sequence and base, are refused, saying why.
    #[test]
    fn bad_sequence_frames_are_refused() {
        let refused = |bytes: &[u8]| StateSequence::unframe(bytes).unwrap_err();
        assert!(refused(b"ASAPv1\x01rest").contains("without a sequence frame"));
        assert!(refused(&[0xA2, 0x00, 0x00]).contains("version 2"));
        assert!(refused(&[0x00]).contains("not a sequence frame"));
        assert!(refused(&[]).contains("not a sequence frame"));
        assert!(refused(&[0xA1]).contains("truncated"));
        assert!(refused(&[0xA1, 0x02, 0x00]).contains("flags"));
        assert!(refused(&[0xA1, 0x00, 0x80]).contains("truncated"));
        assert!(refused(&[0xA1, 0x00, 0x01]).contains("a full has sequence 1"));
        assert!(refused(&[0xA1, 0x01, 0x00, 0x00]).contains("base"));
        assert!(refused(&[0xA1, 0x01, 0x03, 0x01]).contains("base 1"));
        let overflow = [
            0xA1, 0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x02,
        ];
        assert!(refused(&overflow).contains("overflows"));
    }
}
