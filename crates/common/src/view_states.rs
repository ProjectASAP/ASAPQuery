//! Collector view states: windowed summary states a collector built for a
//! materialized view of the installed plan, as the ingest adapter decoded
//! them (docs/design/collector-sketch-ingest.md, §4 and §6). Nested as the
//! OTAP tiers they travel in: view (Schema) → series (Dictionary) → state
//! (Record).

pub use asap_types::plan::materialized_view::ViewStateKey;

use crate::{LabelSet, PhysicalASAPNodeId};

/// The collector states of one request: what an ingest adapter hands the
/// precompute engine. Here because the adapter depends only on `common`
/// and builds it.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ViewStateBatch {
    pub views: Vec<CollectorViewStates>,
}

impl ViewStateBatch {
    pub fn is_empty(&self) -> bool {
        self.views.is_empty()
    }
}

/// One collector view's states (Schema tier): the view identity its
/// metric's metadata carries.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorViewStates {
    /// `PhysicalASAPDAG::plan_id()` of the plan the collector loaded; for logs only.
    pub plan_id: String,
    /// The view's node in that plan; for logs only (node ids change with the plan).
    pub node_id: PhysicalASAPNodeId,
    /// The view's `MaterializedView::view_state_key()`, as the collector
    /// read it from its copy of the plan: what finds the installed view.
    pub key: ViewStateKey,
    /// The collector instance that sent the states (`asap.producer_epoch`):
    /// a restarted collector has a new epoch, and new lineages (§8).
    pub producer_epoch: u64,
    pub series: Vec<CollectorSeriesStates>,
}

/// One series' states (Dictionary tier).
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorSeriesStates {
    /// Built by the adapter's label function for raw samples; `__name__`
    /// is the source metric (the metric's name before `.asap_view.`).
    pub labels: LabelSet,
    pub records: Vec<ViewStateRecord>,
}

/// One state of one window `(window_start_ms, window_end_ms]` (Record tier):
/// a record of its `(view, series, window)` lineage (§8).
#[derive(Debug, Clone, PartialEq)]
pub struct ViewStateRecord {
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    /// `asap_sketchlib`'s ASAPv1 bytes: for a full, the lineage's state so
    /// far; for a delta, the state of the samples since its base.
    pub asapv1: Vec<u8>,
    /// Samples folded into the state, as the collector counted them.
    pub sample_count: u64,
    /// Its place in its lineage: 0 for a full.
    pub sequence: u64,
    /// Full or delta, with a delta's base.
    pub kind: StateKind,
}

/// Whether a record starts its lineage or applies onto its base.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateKind {
    /// Sequence 0: the lineage's state so far.
    Full,
    /// The state of the samples since record `base_sequence`, which is
    /// `sequence - 1`.
    Delta { base_sequence: u64 },
}

/// The view identity's metric metadata keys and the reserved part of a
/// collector view's metric name.
pub mod view_identity {
    pub const PLAN_ID: &str = "asap.plan_id";
    pub const NODE_ID: &str = "asap.node_id";
    pub const VIEW_STATE_KEY: &str = "asap.view_state_key";
    /// A collector view's metric is `<source metric>.asap_view.<node_id>`.
    pub const NAME_INFIX: &str = ".asap_view.";
    /// The data point attribute holding a state's ASAPv1 bytes.
    pub const ENVELOPE_ATTRIBUTE: &str = "sketch.envelope";
    /// Metric metadata: the sending collector instance, decimal text. The
    /// rest of a record's lineage is in the lineage frame in front of its
    /// ASAPv1 bytes ([`super::unframe_lineage`]).
    pub const PRODUCER_EPOCH: &str = "asap.producer_epoch";
}

/// The first byte of a version 1 lineage frame: the high nibble `0xA` marks
/// a lineage frame, the low one is its version. An ASAPv1 envelope starts
/// with `b'A'` (`0x41`), so a bare one is never taken for a frame.
pub const LINEAGE_FRAME_V1: u8 = 0xA1;
/// The frame's flags bit of a delta; the other bits are 0.
const LINEAGE_FRAME_DELTA: u8 = 0x01;

/// A record's sequence, kind and ASAPv1 bytes from its `sketch.envelope`
/// bytes, the collector's lineage frame (§8):
///
/// ```text
/// [ 0xA1 | flags:u8 (bit 0: delta) | sequence:uleb128
///        | base_sequence:uleb128 (deltas only) | ASAPv1 bytes ]
/// ```
///
/// A full is `A1 00 00` and its ASAPv1 bytes. Errs, saying why, for bytes
/// that are no version 1 frame (a bare ASAPv1 state from a collector
/// without lineage frames, or another frame version), with unknown flags,
/// a truncated or overflowing varint, or a kind that disagrees with its
/// sequence and base (a full is sequence 0, a delta `n >= 1` has base
/// `n - 1`).
pub fn unframe_lineage(bytes: &[u8]) -> Result<(u64, StateKind, &[u8]), String> {
    match bytes.first() {
        Some(&LINEAGE_FRAME_V1) => {}
        Some(_) if bytes.starts_with(b"ASAPv1") => {
            return Err("a bare ASAPv1 state without a lineage frame".into())
        }
        Some(&first) if first >> 4 == 0xA => {
            return Err(format!(
                "lineage frame version {}; this reader reads version 1",
                first & 0x0F
            ))
        }
        _ => return Err("not a lineage frame".into()),
    }
    let flags = *bytes.get(1).ok_or("a truncated lineage frame")?;
    if flags & !LINEAGE_FRAME_DELTA != 0 {
        return Err(format!("unknown lineage frame flags {flags:#04x}"));
    }
    let mut rest = &bytes[2..];
    let sequence = read_uleb128(&mut rest)?;
    if flags & LINEAGE_FRAME_DELTA == 0 {
        if sequence != 0 {
            return Err(format!("a full has sequence {sequence}, not 0"));
        }
        return Ok((0, StateKind::Full, rest));
    }
    let base_sequence = read_uleb128(&mut rest)?;
    if sequence == 0 || base_sequence != sequence - 1 {
        return Err(format!(
            "a delta of sequence {sequence} has base {base_sequence}, not its sequence - 1"
        ));
    }
    Ok((sequence, StateKind::Delta { base_sequence }, rest))
}

/// `asapv1` behind the lineage frame of record `sequence` (a full when 0,
/// else a delta on `sequence - 1`), as the collector sends it: the inverse
/// of [`unframe_lineage`], for tests and tools.
pub fn frame_lineage(sequence: u64, asapv1: &[u8]) -> Vec<u8> {
    let mut framed = Vec::with_capacity(asapv1.len() + 22);
    framed.push(LINEAGE_FRAME_V1);
    match sequence.checked_sub(1) {
        None => framed.extend([0, 0]),
        Some(base) => {
            framed.push(LINEAGE_FRAME_DELTA);
            push_uleb128(&mut framed, sequence);
            push_uleb128(&mut framed, base);
        }
    }
    framed.extend_from_slice(asapv1);
    framed
}

fn push_uleb128(out: &mut Vec<u8>, mut value: u64) {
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
            return Err("a lineage frame varint overflows u64".into());
        }
        value |= bits << (7 * i);
        if byte & 0x80 == 0 {
            *bytes = &bytes[i + 1..];
            return Ok(value);
        }
    }
    Err("a truncated lineage frame varint".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The collector's frame bytes, pinned: ASAPCollector-public's
    /// `envelope::Lineage::frame` holds the same vectors.
    #[test]
    fn lineage_frames_are_these_bytes_and_round_trip() {
        let asapv1 = b"ASAPv1\x01rest";
        let cases: [(u64, StateKind, &[u8]); 3] = [
            (0, StateKind::Full, &[0xA1, 0x00, 0x00]),
            (
                1,
                StateKind::Delta { base_sequence: 0 },
                &[0xA1, 0x01, 0x01, 0x00],
            ),
            (
                300,
                StateKind::Delta { base_sequence: 299 },
                &[0xA1, 0x01, 0xAC, 0x02, 0xAB, 0x02],
            ),
        ];
        for (sequence, kind, head) in cases {
            let framed = frame_lineage(sequence, asapv1);
            assert_eq!(&framed[..head.len()], head, "sequence {sequence}");
            assert_eq!(&framed[head.len()..], asapv1);
            assert_eq!(unframe_lineage(&framed), Ok((sequence, kind, &asapv1[..])));
        }
        let max = frame_lineage(u64::MAX, asapv1);
        assert_eq!(unframe_lineage(&max).unwrap().0, u64::MAX);
    }

    /// Bytes that are no version 1 lineage frame, or whose kind disagrees
    /// with its sequence and base, are refused, saying why.
    #[test]
    fn bad_lineage_frames_are_refused() {
        let refused = |bytes: &[u8]| unframe_lineage(bytes).unwrap_err();
        assert!(refused(b"ASAPv1\x01rest").contains("without a lineage frame"));
        assert!(refused(&[0xA2, 0x00, 0x00]).contains("version 2"));
        assert!(refused(&[0x00]).contains("not a lineage frame"));
        assert!(refused(&[]).contains("not a lineage frame"));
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
