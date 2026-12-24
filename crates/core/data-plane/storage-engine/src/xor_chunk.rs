//! One series' samples, in time order, as a Prometheus-style XOR chunk
//! (Gorilla): timestamps as deltas of deltas, values as the XOR of their
//! `f64` bits with the previous value's. Lossless on any bit pattern (NaN
//! payloads, signed zeros, infinities).
//!
//! Layout: a header of the sample count (`u32`), the first timestamp
//! (`i64`, ms) and the first value's bits (`u64`), little-endian; then, for
//! each later sample, most significant bit first, its timestamp code then
//! its value code:
//!
//! - timestamp: `d = t - t_prev` (the first delta taken against
//!   `d_prev = 0`), `dod = d - d_prev`: `0` → `0`; [-64, 63] → `10` + 7
//!   bits; [-256, 255] → `110` + 9; [-2048, 2047] → `1110` + 12; otherwise
//!   `1111` + 64; two's complement;
//! - value: `x = bits(v) ^ bits(v_prev)`: `0` → `0`; else, with
//!   `lead = min(leading_zeros(x), 31)` and `trail = trailing_zeros(x)`, if
//!   the window `(L, T)` of the last value written in full has `lead >= L`
//!   and `trail >= T`, `10` + the `64 - L - T` bits `x >> T`; else `11` +
//!   `lead` (5 bits) + `width - 1` (6 bits, `width = 64 - lead - trail`) +
//!   the `width` bits `x >> trail`, and `(lead, trail)` becomes the window.

/// The header's bytes.
const HEADER_BYTES: usize = 4 + 8 + 8;

/// Writes bits, most significant first.
#[derive(Default)]
struct BitWriter {
    bytes: Vec<u8>,
    /// Bits used in the last byte (0: the last byte is full or absent).
    used: u32,
}

impl BitWriter {
    fn bit(&mut self, bit: bool) {
        if self.used == 0 {
            self.bytes.push(0);
        }
        if bit {
            *self.bytes.last_mut().expect("pushed") |= 0x80 >> self.used;
        }
        self.used = (self.used + 1) % 8;
    }

    /// The low `count` bits of `value`, most significant first.
    fn bits(&mut self, value: u64, count: u32) {
        for shift in (0..count).rev() {
            self.bit((value >> shift) & 1 == 1);
        }
    }
}

/// Reads bits, most significant first.
struct BitReader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl BitReader<'_> {
    fn bit(&mut self) -> Option<bool> {
        let byte = self.bytes.get(self.at / 8)?;
        let bit = byte & (0x80 >> (self.at % 8)) != 0;
        self.at += 1;
        Some(bit)
    }

    fn bits(&mut self, count: u32) -> Option<u64> {
        let mut value = 0u64;
        for _ in 0..count {
            value = (value << 1) | u64::from(self.bit()?);
        }
        Some(value)
    }
}

/// `samples` (time ms, value), in time order, as one chunk.
pub(crate) fn encode(samples: &[(i64, f64)]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_BYTES + samples.len() * 2);
    out.extend_from_slice(&(samples.len() as u32).to_le_bytes());
    let Some(&(first_time, first_value)) = samples.first() else {
        out.extend_from_slice(&[0; 16]);
        return out;
    };
    out.extend_from_slice(&first_time.to_le_bytes());
    out.extend_from_slice(&first_value.to_bits().to_le_bytes());
    let mut writer = BitWriter::default();
    let (mut time, mut delta, mut bits) = (first_time, 0i64, first_value.to_bits());
    let mut window: Option<(u32, u32)> = None;
    for &(next_time, value) in &samples[1..] {
        let next_delta = next_time.wrapping_sub(time);
        let dod = next_delta.wrapping_sub(delta);
        match dod {
            0 => writer.bit(false),
            -64..=63 => {
                writer.bits(0b10, 2);
                writer.bits(dod as u64, 7);
            }
            -256..=255 => {
                writer.bits(0b110, 3);
                writer.bits(dod as u64, 9);
            }
            -2048..=2047 => {
                writer.bits(0b1110, 4);
                writer.bits(dod as u64, 12);
            }
            _ => {
                writer.bits(0b1111, 4);
                writer.bits(dod as u64, 64);
            }
        }
        let x = value.to_bits() ^ bits;
        if x == 0 {
            writer.bit(false);
        } else {
            let lead = x.leading_zeros().min(31);
            let trail = x.trailing_zeros();
            match window {
                Some((l, t)) if lead >= l && trail >= t => {
                    writer.bits(0b10, 2);
                    writer.bits(x >> t, 64 - l - t);
                }
                _ => {
                    let width = 64 - lead - trail;
                    writer.bits(0b11, 2);
                    writer.bits(u64::from(lead), 5);
                    writer.bits(u64::from(width - 1), 6);
                    writer.bits(x >> trail, width);
                    window = Some((lead, trail));
                }
            }
        }
        (time, delta, bits) = (next_time, next_delta, value.to_bits());
    }
    out.extend_from_slice(&writer.bytes);
    out
}

/// The samples of a chunk [`encode`] wrote; `None` when it is damaged.
pub(crate) fn decode(chunk: &[u8]) -> Option<Vec<(i64, f64)>> {
    let count = u32::from_le_bytes(chunk.get(0..4)?.try_into().ok()?) as usize;
    let mut samples = Vec::with_capacity(count);
    if count == 0 {
        return Some(samples);
    }
    let mut time = i64::from_le_bytes(chunk.get(4..12)?.try_into().ok()?);
    let mut bits = u64::from_le_bytes(chunk.get(12..20)?.try_into().ok()?);
    samples.push((time, f64::from_bits(bits)));
    let mut reader = BitReader {
        bytes: chunk.get(HEADER_BYTES..)?,
        at: 0,
    };
    let (mut delta, mut window) = (0i64, (0u32, 0u32));
    let signed = |value: u64, width: u32| ((value << (64 - width)) as i64) >> (64 - width);
    for _ in 1..count {
        let dod = if !reader.bit()? {
            0
        } else if !reader.bit()? {
            signed(reader.bits(7)?, 7)
        } else if !reader.bit()? {
            signed(reader.bits(9)?, 9)
        } else if !reader.bit()? {
            signed(reader.bits(12)?, 12)
        } else {
            reader.bits(64)? as i64
        };
        delta = delta.wrapping_add(dod);
        time = time.wrapping_add(delta);
        if reader.bit()? {
            if reader.bit()? {
                let lead = reader.bits(5)? as u32;
                let width = reader.bits(6)? as u32 + 1;
                window = (lead, 64u32.checked_sub(lead + width)?);
            }
            let (lead, trail) = window;
            bits ^= reader.bits(64 - lead - trail)? << trail;
        }
        samples.push((time, f64::from_bits(bits)));
    }
    Some(samples)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Any timestamps (regular, jittered, far apart, backwards) and any
    /// value bits read back exactly; a counter at 1 s takes under a quarter
    /// of its plain bytes.
    #[test]
    fn chunks_read_back_exactly() {
        let counter: Vec<(i64, f64)> = (0..3600).map(|s| (s * 1000, (s * 3) as f64)).collect();
        let odd = vec![
            (5, f64::NAN),
            (7, -0.0),
            (1_000_000, f64::INFINITY),
            (999_999, f64::from_bits(0x7ff8_0000_0000_0001)),
            (i64::MIN / 2, 1e-300),
            (i64::MAX / 2, f64::NEG_INFINITY),
            (i64::MAX / 2 + 13, 0.1 + 0.2),
        ];
        let jittered: Vec<(i64, f64)> = (0..500)
            .map(|i| (i * 1000 + (i * 37 % 11) - 5, (i as f64).sin()))
            .collect();
        for samples in [vec![], vec![(42, 1.5)], counter.clone(), odd, jittered] {
            let read = decode(&encode(&samples)).unwrap();
            let bits = |s: &[(i64, f64)]| -> Vec<(i64, u64)> {
                s.iter().map(|&(t, v)| (t, v.to_bits())).collect()
            };
            assert_eq!(bits(&read), bits(&samples));
        }
        // Below the 16 bytes a sample takes as a time and a value.
        assert!(
            encode(&counter).len() < 3600 * 4,
            "{}",
            encode(&counter).len()
        );
    }
}
