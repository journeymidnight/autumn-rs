//! WAL record codec.
//!
//! Each `log_stream` record is one envelope:
//!
//! ```text
//! [0xff sentinel][length:4 LE][op:1][key_len:4 LE][val_len:4 LE][expires_at:8 LE][key][value][crc32c:4 LE]
//! ```
//!
//! `length` is the number of payload bytes (= 17 + key.len() + value.len()),
//! so the record is `1 + 4 + length + 4` bytes. `crc32c` covers `length_bytes`
//! || `payload_bytes`. A first byte other than `0xff` is not a record.
//!
//! The payload header repeats the lengths, which gives two things:
//!
//! - A record whose `length` field is damaged is still read: when the CRC
//!   matches under the length the payload header gives, the content is intact
//!   (`DecodedRecord::length_repaired`).
//! - The end of a sealed extent can be told apart from damage on one copy:
//!   an append that never finished leaves the start of a record whose two
//!   lengths agree and run past the end (`DecodeOne::Incomplete` there).
//!   Anything else that does not decode is damage (`DecodeOne::Corrupt`),
//!   a whole last record failing its CRC included.

use bytes::Bytes;

/// The first byte of every record.
pub(crate) const V1_SENTINEL: u8 = 0xff;
/// Inner-payload header size (op + key_len + val_len + expires_at).
pub(crate) const PAYLOAD_HEADER: usize = 17;
/// V1 envelope overhead = sentinel(1) + length(4) + crc(4).
pub(crate) const V1_ENVELOPE_OVERHEAD: usize = 9;
/// Above any record's payload: every writer refuses a value over the inline
/// cap, and a key is far smaller (an SST entry holds its length in 16 bits).
/// A length above it is damage, never something to wait for, so the decoder
/// never asks a caller to buffer more than one record of this size.
pub(crate) const MAX_PAYLOAD: usize = 2 * crate::AUTUMN_PS_MAX_INLINE_BYTES_DEFAULT as usize;

/// Byte offset of `value` within a record, from the record's first byte:
/// sentinel(1) + length(4) + payload header + key.
///
/// The one place that knows it. `decode_one` (whose `val_off` drives GC's
/// liveness match) and recovery's ValuePointer reconstruction must agree.
pub(crate) fn value_offset_in_record(key_len: usize) -> usize {
    1 + 4 + PAYLOAD_HEADER + key_len
}

/// Decoded WAL record — borrows from the input buffer for zero-copy.
pub(crate) struct DecodedRecord<'a> {
    pub op: u8,
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub expires_at: u64,
    /// Total bytes consumed from the input buffer (for cursor advancement).
    pub total: usize,
    /// Byte offset of `value` within this record (from the record's first
    /// byte). Lets GC compute a scanned record's absolute value offset and
    /// match it against a live `ValuePointer.offset`.
    pub val_off: usize,
    /// The envelope's `length` field was damaged; the record was read under
    /// the length its payload header gives, and its CRC matched there.
    pub length_repaired: bool,
}

/// Outcome of attempting to decode one record at the start of `bytes`.
pub(crate) enum DecodeOne<'a> {
    /// A record decoded.
    Ok(DecodedRecord<'a>),
    /// More bytes are needed to tell, and the extent has them: at most one
    /// record of `MAX_PAYLOAD`. At the extent's end (`more == 0`) this is a
    /// torn tail: the start of a record that runs past the end, its two
    /// lengths agreeing once both are there — an append that never finished,
    /// so never acked.
    Incomplete,
    /// Damage: the bytes do not start a record, or no length the record could
    /// have gives a whole record with a matching CRC inside the extent.
    Corrupt { reason: &'static str },
}

/// The payload length the payload header gives, once the header is all there.
fn inner_length(bytes: &[u8]) -> Option<usize> {
    let h = bytes.get(5..5 + PAYLOAD_HEADER)?;
    let key_len = u32::from_le_bytes(h[1..5].try_into().unwrap()) as usize;
    let val_len = u32::from_le_bytes(h[5..9].try_into().unwrap()) as usize;
    Some(PAYLOAD_HEADER + key_len + val_len)
}

/// Whether the record of payload length `length` at the start of `bytes`
/// (all of it present) carries the CRC of `length_bytes || payload`.
fn crc_matches(bytes: &[u8], length: usize, length_bytes: &[u8]) -> bool {
    let stored = u32::from_le_bytes(bytes[5 + length..5 + length + 4].try_into().unwrap());
    crc32c::crc32c_append(crc32c::crc32c(length_bytes), &bytes[5..5 + length]) == stored
}

fn record(bytes: &[u8], length: usize, length_repaired: bool) -> DecodedRecord<'_> {
    let p = &bytes[5..5 + length];
    let key_len = u32::from_le_bytes(p[1..5].try_into().unwrap()) as usize;
    DecodedRecord {
        op: p[0],
        key: &p[PAYLOAD_HEADER..PAYLOAD_HEADER + key_len],
        value: &p[PAYLOAD_HEADER + key_len..],
        expires_at: u64::from_le_bytes(p[9..17].try_into().unwrap()),
        total: V1_ENVELOPE_OVERHEAD + length,
        val_off: value_offset_in_record(key_len),
        length_repaired,
    }
}

/// Decode the record at the start of `bytes`. `more` is how many bytes of the
/// extent lie beyond `bytes` (0 at its end). A length is waited for only when
/// it could give a record: inside the extent and no larger than `MAX_PAYLOAD`.
pub(crate) fn decode_one(bytes: &[u8], more: u64) -> DecodeOne<'_> {
    if bytes.is_empty() {
        return DecodeOne::Incomplete;
    }
    if bytes[0] != V1_SENTINEL {
        return DecodeOne::Corrupt {
            reason: "not a record start",
        };
    }
    if bytes.len() < 1 + 4 {
        return DecodeOne::Incomplete;
    }
    let length = u32::from_le_bytes(bytes[1..5].try_into().unwrap()) as usize;
    let total = V1_ENVELOPE_OVERHEAD + length;
    let inner = inner_length(bytes);
    if bytes.len() >= total && crc_matches(bytes, length, &bytes[1..5]) {
        // The CRC vouches for the payload, so a disagreement here was written.
        return if inner == Some(length) {
            DecodeOne::Ok(record(bytes, length, false))
        } else {
            DecodeOne::Corrupt {
                reason: "payload header length disagrees with envelope",
            }
        };
    }
    // The envelope length does not check out: its record fails the CRC, or is
    // not all here.
    let Some(l) = inner else {
        // The payload header is not all here either. With more of the extent
        // to come, wait for it; at the end a record that runs past it is a
        // torn tail, and a whole one failed its CRC.
        return if more > 0 || bytes.len() < total {
            DecodeOne::Incomplete
        } else {
            DecodeOne::Corrupt {
                reason: "CRC mismatch",
            }
        };
    };
    if l != length {
        // The payload header gives another length, so the envelope's can no
        // longer give a record: the length field itself may be the damage.
        let repaired_total = V1_ENVELOPE_OVERHEAD + l;
        if l <= MAX_PAYLOAD {
            if bytes.len() >= repaired_total {
                if crc_matches(bytes, l, &(l as u32).to_le_bytes()) {
                    return DecodeOne::Ok(record(bytes, l, true));
                }
            } else if repaired_total as u64 <= (bytes.len() as u64).saturating_add(more) {
                return DecodeOne::Incomplete;
            }
        }
        return DecodeOne::Corrupt {
            reason: "lengths disagree and the payload header's gives no CRC match",
        };
    }
    // The two lengths agree.
    if bytes.len() >= total {
        DecodeOne::Corrupt {
            reason: "CRC mismatch",
        }
    } else if length > MAX_PAYLOAD {
        DecodeOne::Corrupt {
            reason: "length above any record's",
        }
    } else {
        DecodeOne::Incomplete
    }
}

/// Where a damaged record ends, as far as its own length fields say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DamagedSpan {
    /// It is this many bytes long.
    Known(usize),
    /// More of the extent has to be read before it can be told.
    NeedMore,
    /// Its length fields do not say, whatever is read.
    Unknown,
}

/// How far the damaged record at the start of `bytes` reaches (`decode_one`
/// said `Corrupt` there), for an operator to give up exactly that record.
///
/// Only its own length fields say: both agreeing gives its end; disagreeing,
/// the one whose end lands on a whole record that decodes, on the extent's
/// exact end, or (at the extent's end) on the start of a record. The bytes are
/// never searched for the next record: a value can hold bytes that look like
/// one. A candidate end past the bytes read, or one that lands on the start of
/// a record with more of the extent to come, is not judged yet.
pub(crate) fn damaged_record_span(bytes: &[u8], more: u64) -> DamagedSpan {
    // What is left at the extent's end and is shorter than any record.
    if more == 0 && bytes.len() < V1_ENVELOPE_OVERHEAD + PAYLOAD_HEADER {
        return DamagedSpan::Known(bytes.len());
    }
    let inner = inner_length(bytes);
    let (Some(inner), true) = (inner, bytes.len() >= 1 + 4) else {
        return DamagedSpan::NeedMore;
    };
    let outer = u32::from_le_bytes(bytes[1..5].try_into().unwrap()) as usize;
    let plausible = |l: usize| (PAYLOAD_HEADER..=MAX_PAYLOAD).contains(&l);
    if inner == outer {
        let total = V1_ENVELOPE_OVERHEAD + outer;
        return match (plausible(outer), total <= bytes.len(), more) {
            (false, ..) => DamagedSpan::Unknown,
            (true, true, _) => DamagedSpan::Known(total),
            // It runs past the extent's end: the rest of the extent.
            (true, false, 0) => DamagedSpan::Known(bytes.len()),
            (true, false, _) => DamagedSpan::NeedMore,
        };
    }
    // `Some(true)`: the candidate lands; `Some(false)`: it does not; `None`:
    // not judged yet.
    let lands = |l: usize| -> Option<bool> {
        if !plausible(l) {
            return Some(false);
        }
        let total = V1_ENVELOPE_OVERHEAD + l;
        if total >= bytes.len() {
            return match (more, total == bytes.len()) {
                (0, at_end) => Some(at_end),
                _ => None,
            };
        }
        match decode_one(&bytes[total..], more) {
            DecodeOne::Ok(_) => Some(true),
            DecodeOne::Incomplete if more == 0 => Some(true),
            DecodeOne::Incomplete => None,
            DecodeOne::Corrupt { .. } => Some(false),
        }
    };
    match (lands(outer), lands(inner)) {
        (None, _) | (_, None) => DamagedSpan::NeedMore,
        (Some(true), Some(false)) => DamagedSpan::Known(V1_ENVELOPE_OVERHEAD + outer),
        (Some(false), Some(true)) => DamagedSpan::Known(V1_ENVELOPE_OVERHEAD + inner),
        _ => DamagedSpan::Unknown,
    }
}

/// Encode one WAL record as a V1 envelope. Returns
/// `(header_bytes, value_bytes, crc_bytes)` — three segments suitable for
/// vectored I/O without copying `value`.
///
/// takes `value: Bytes` by value so the caller's owned buffer
/// flows into the returned value segment **without a memcpy**. The
/// original `Bytes::copy_from_slice(value)` was a wasted ~3 ms inline
/// memcpy on 8 MiB values (caller already owned a `Bytes` from the
/// PutReq decode path). Borrow `&value` for the CRC compute; move
/// the `Bytes` into the returned segment after.
pub(crate) fn encode_v1_segments(
    op: u8,
    key: &[u8],
    value: Bytes,
    expires_at: u64,
) -> (Bytes, Bytes, Bytes) {
    let (header, crc) = encode_v1_head_and_crc(op, key, &value, expires_at);
    (header, value, crc)
}

/// The record's head and CRC around a value the caller keeps as its own
/// segment (`encode_v1_segments` without moving the value).
pub(crate) fn encode_v1_head_and_crc(op: u8, key: &[u8], value: &[u8], expires_at: u64) -> (Bytes, Bytes) {
    let payload_len = PAYLOAD_HEADER + key.len() + value.len();
    let mut header = Vec::with_capacity(1 + 4 + PAYLOAD_HEADER + key.len());
    header.push(V1_SENTINEL);
    header.extend_from_slice(&(payload_len as u32).to_le_bytes());
    header.push(op);
    header.extend_from_slice(&(key.len() as u32).to_le_bytes());
    header.extend_from_slice(&(value.len() as u32).to_le_bytes());
    header.extend_from_slice(&expires_at.to_le_bytes());
    header.extend_from_slice(key);

    // CRC over [length_bytes || payload_bytes]:
    //   length_bytes = header[1..5]
    //   payload_bytes = header[5..] || value
    let mut crc = crc32c::crc32c(&header[1..5]);
    crc = crc32c::crc32c_append(crc, &header[5..]);
    crc = crc32c::crc32c_append(crc, &value);

    let crc_bytes = crc.to_le_bytes().to_vec();
    (Bytes::from(header), Bytes::from(crc_bytes))
}

/// A WAL batch as the append's segments (each record's head, its value when
/// not empty, its CRC), each record's encoded size, and the crc32c of the
/// segments — extended record by record while each is in cache, so the append
/// does not scan the batch again. One place decides both what is sent and
/// what is hashed.
pub(crate) fn encode_batch<'a>(
    records: impl ExactSizeIterator<Item = (u8, &'a [u8], &'a autumn_transport::RegBytes, u64)>,
) -> (Vec<autumn_transport::RegBytes>, Vec<u32>, u32) {
    let mut segments = Vec::with_capacity(records.len() * 3);
    let mut record_sizes = Vec::with_capacity(records.len());
    let mut crc = 0u32;
    for (op, key, value, expires_at) in records {
        let (head, record_crc) = encode_v1_head_and_crc(op, key, value, expires_at);
        crc = crc32c::crc32c_append(crc, &head);
        crc = crc32c::crc32c_append(crc, value);
        crc = crc32c::crc32c_append(crc, &record_crc);
        record_sizes.push((head.len() + value.len() + record_crc.len()) as u32);
        segments.push(head.into());
        if !value.is_empty() {
            segments.push(value.clone());
        }
        segments.push(record_crc.into());
    }
    (segments, record_sizes, crc)
}

/// Encode one WAL record as a single contiguous V1 envelope buffer. Used by
/// callers that don't need vectored I/O (mostly tests + GC-rewrite path).
#[allow(dead_code)]
pub(crate) fn encode_v1(op: u8, key: &[u8], value: &[u8], expires_at: u64) -> Vec<u8> {
    let value_bytes = Bytes::copy_from_slice(value);
    let (h, v, c) = encode_v1_segments(op, key, value_bytes, expires_at);
    let mut out = Vec::with_capacity(h.len() + v.len() + c.len());
    out.extend_from_slice(&h);
    out.extend_from_slice(&v);
    out.extend_from_slice(&c);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The batch crc is the crc of exactly the segments sent, an empty value
    /// (no segment of its own) included.
    #[test]
    fn a_batch_crc_covers_exactly_its_segments() {
        let values: Vec<autumn_transport::RegBytes> =
            [&b"first"[..], b"", &[7u8; 5000]].iter().map(|v| Bytes::copy_from_slice(v).into()).collect();
        let keys = [b"a".to_vec(), b"bb".to_vec(), b"ccc".to_vec()];
        let (segments, sizes, crc) =
            encode_batch(keys.iter().zip(&values).map(|(k, v)| (1u8, k.as_slice(), v, 0u64)));
        assert_eq!(segments.len(), 8, "head and crc per record, a value segment only when not empty");
        let sent: Vec<u8> = segments.iter().flat_map(|s| s.iter().copied()).collect();
        assert_eq!(crc, crc32c::crc32c(&sent));
        assert_eq!(sizes.iter().map(|&n| n as usize).sum::<usize>(), sent.len());
    }

    fn assert_round_trip(op: u8, key: &[u8], value: &[u8], expires_at: u64) {
        let buf = encode_v1(op, key, value, expires_at);
        match decode_one(&buf, 0) {
            DecodeOne::Ok(r) => {
                assert_eq!(r.op, op);
                assert_eq!(r.key, key);
                assert_eq!(r.value, value);
                assert_eq!(r.expires_at, expires_at);
                assert_eq!(r.total, buf.len());
                // val_off must point at the value bytes within the record.
                assert_eq!(
                    &buf[r.val_off..r.val_off + value.len()],
                    value,
                    "val_off must locate the value"
                );
                assert_eq!(r.val_off, value_offset_in_record(key.len()));
            }
            _ => panic!("V1 round-trip failed for {} bytes", buf.len()),
        }
    }

    #[test]
    fn v1_round_trip_basic() {
        assert_round_trip(1, b"key", b"value", 0);
        assert_round_trip(2, b"k", b"", 100);
        assert_round_trip(1 | 0x80, b"large-key", b"vp-bytes", 0);
    }

    #[test]
    fn v1_round_trip_empty_key_value() {
        assert_round_trip(1, b"", b"", 0);
    }

    #[test]
    fn v1_round_trip_large_value() {
        let v = vec![0xab; 100_000];
        assert_round_trip(1, b"big-key", &v, 1_700_000_000);
    }

    #[test]
    fn value_offset_matches_envelope() {
        assert_eq!(value_offset_in_record(3), 1 + 4 + 17 + 3);
        assert_eq!(value_offset_in_record(0), 1 + 4 + 17);
    }

    #[test]
    fn v1_corrupted_payload_byte_caught() {
        let mut buf = encode_v1(1, b"abc", b"defgh", 0);
        // Flip a payload byte (the value's first byte).
        let payload_start = 5; // sentinel + length
        let value_start = payload_start + PAYLOAD_HEADER + 3; // +key_len
        buf[value_start] ^= 0xff;
        match decode_one(&buf, 0) {
            DecodeOne::Corrupt { reason, .. } => {
                assert!(reason.contains("CRC"), "expected CRC error, got {reason}");
            }
            _ => panic!("expected Corrupt, got something else"),
        }
    }

    #[test]
    fn v1_corrupted_crc_byte_caught() {
        let mut buf = encode_v1(1, b"k", b"v", 0);
        let crc_start = buf.len() - 4;
        buf[crc_start] ^= 0xff;
        match decode_one(&buf, 0) {
            DecodeOne::Corrupt { .. } => {}
            _ => panic!("expected Corrupt"),
        }
    }

    /// A damaged length field, larger or smaller, costs nothing: the payload
    /// header gives the length and the CRC confirms the content.
    #[test]
    fn a_damaged_length_is_repaired_from_the_payload_header() {
        let clean = encode_v1(1, b"key", &[7u8; 300], 9);
        let next = encode_v1(2, b"after", b"", 0);
        for (byte, mask) in [(4usize, 0x40u8), (2, 0x01), (1, 0xff), (1, 0x08)] {
            let mut buf = clean.clone();
            buf[byte] ^= mask;
            buf.extend_from_slice(&next);
            let DecodeOne::Ok(r) = decode_one(&buf, 0) else {
                panic!("length byte {byte} ^ {mask:#x}: not repaired");
            };
            assert!(r.length_repaired);
            assert_eq!((r.op, r.key, r.value, r.expires_at), (1, &b"key"[..], &[7u8; 300][..], 9));
            assert_eq!(r.total, clean.len());
            assert_eq!(&buf[r.val_off..r.val_off + 300], &[7u8; 300][..]);
            let DecodeOne::Ok(n) = decode_one(&buf[r.total..], 0) else {
                panic!("the record after the repaired one must decode");
            };
            assert!(!n.length_repaired && n.key == b"after");
        }
        let DecodeOne::Ok(r) = decode_one(&clean, 0) else { panic!("clean record") };
        assert!(!r.length_repaired);
    }

    /// The repair needs the whole record under the payload header's length:
    /// until then it waits for bytes, and it never passes damaged content.
    #[test]
    fn a_damaged_length_is_not_repaired_over_damaged_content() {
        let clean = encode_v1(1, b"key", &[7u8; 300], 0);
        let mut inflated = clean.clone();
        inflated[4] ^= 0x40;
        let short = &inflated[..clean.len() - 1];
        assert!(matches!(decode_one(short, 1), DecodeOne::Incomplete), "one more byte is coming");
        assert!(matches!(decode_one(short, 0), DecodeOne::Corrupt { .. }), "the extent ends here");

        let mut both = inflated.clone();
        both[100] ^= 0x01;
        assert!(matches!(decode_one(&both, 0), DecodeOne::Corrupt { .. }));

        // The payload header damaged instead: neither length checks out.
        let mut header = clean.clone();
        header[6] ^= 0x01; // key_len
        header.extend_from_slice(&[0u8; 600]);
        assert!(matches!(decode_one(&header, 0), DecodeOne::Corrupt { .. }));
        // A payload header length is waited for only inside the extent, and
        // never above any record's size.
        let mut longer = clean.clone();
        longer[8] ^= 0x40; // key_len += 4 MiB
        assert!(matches!(decode_one(&longer, 1 << 20), DecodeOne::Corrupt { .. }));
        assert!(matches!(decode_one(&longer, 8 << 20), DecodeOne::Incomplete));
        let mut huge = clean.clone();
        huge[13] ^= 0x40; // val_len += 1 GiB
        assert!(matches!(decode_one(&huge, 8 << 30), DecodeOne::Corrupt { .. }));
    }

    /// Whatever the damage, the decoder never asks for more than one record
    /// of `MAX_PAYLOAD`: a caller cannot be made to buffer an extent.
    #[test]
    fn a_wait_is_bounded_by_the_largest_record() {
        let rec = encode_v1(1, b"key", &[7u8; 64], 0);
        let more = 16u64 << 30;
        // Both lengths damaged into agreeing on 1 GiB more: not a record.
        let mut both = rec.clone();
        both[4] ^= 0x40;
        both[13] ^= 0x40;
        assert!(matches!(decode_one(&both, more), DecodeOne::Corrupt { .. }));
        assert!(matches!(decode_one(&both, 0), DecodeOne::Corrupt { .. }), "nor a torn tail");
        // A record just under the bound is still waited for.
        let mut head = encode_v1(1, b"key", b"", 0);
        let big = (MAX_PAYLOAD - PAYLOAD_HEADER - 3) as u32;
        head[1..5].copy_from_slice(&((PAYLOAD_HEADER + 3) as u32 + big).to_le_bytes());
        head[10..14].copy_from_slice(&big.to_le_bytes());
        assert!(matches!(decode_one(&head[..25], more), DecodeOne::Incomplete));
    }

    /// A record whose length field is damaged, cut by a chunk edge before its
    /// payload header: wait for the header rather than judge the envelope.
    #[test]
    fn a_damaged_length_at_a_chunk_edge_waits_for_the_payload_header() {
        let mut rec = encode_v1(1, b"k", b"0123456789", 0);
        rec[1] ^= 0x10; // 28 -> 12: a whole "record" inside the first 21 bytes
        assert!(matches!(decode_one(&rec[..21], 100), DecodeOne::Incomplete));
        assert!(matches!(decode_one(&rec[..21], 0), DecodeOne::Corrupt { .. }));
        let DecodeOne::Ok(r) = decode_one(&rec, 0) else { panic!("repaired once whole") };
        assert!(r.length_repaired && r.value == b"0123456789");
    }

    #[test]
    fn a_first_byte_that_is_not_the_sentinel_is_damage() {
        let mut buf = encode_v1(1, b"k", b"v", 0);
        for first in [0x00u8, 0x01, 0x02, 0x81, 0x7f, 0xfe] {
            buf[0] = first;
            assert!(matches!(decode_one(&buf, 0), DecodeOne::Corrupt { .. }), "{first:#x}");
            assert!(matches!(decode_one(&buf[..3], 0), DecodeOne::Corrupt { .. }), "{first:#x}, cut short");
        }
    }

    /// At the end of the extent every proper prefix of a record is a torn
    /// tail. A whole record that does not decode is damage, and so is a
    /// prefix whose two lengths disagree.
    #[test]
    fn a_torn_tail_is_a_record_start_that_runs_past_the_end() {
        let torn = |b: &[u8]| matches!(decode_one(b, 0), DecodeOne::Incomplete);
        let damaged = |b: &[u8]| matches!(decode_one(b, 0), DecodeOne::Corrupt { .. });
        let rec = encode_v1(1, b"key", &[7u8; 64], 0);
        for n in 1..rec.len() {
            assert!(torn(&rec[..n]), "prefix of {n} bytes");
        }

        let mut rotted = rec.clone();
        rotted[40] ^= 0x01;
        assert!(damaged(&rotted), "a whole record failing its CRC, even the last one");

        let mut inflated = rec.clone();
        inflated[4] ^= 0x40;
        inflated[40] ^= 0x01;
        assert!(damaged(&inflated), "a length that disagrees with the payload header");
        assert!(damaged(&inflated[..30]), "also when cut short");
        assert!(torn(&inflated[..20]), "under 26 bytes there is no whole record to lose");

        assert!(damaged(&[0u8; 32]));
    }

    #[test]
    fn v1_truncated_at_tail_is_incomplete() {
        let buf = encode_v1(1, b"k", b"v", 0);
        // Drop the last few bytes.
        let truncated = &buf[..buf.len() - 3];
        match decode_one(truncated, 0) {
            DecodeOne::Incomplete => {}
            _ => panic!("expected Incomplete on truncated tail"),
        }
    }

    /// The span of a damaged record comes from its own length fields, never
    /// from searching the bytes after it.
    #[test]
    fn a_damaged_records_span_is_what_its_lengths_say() {
        use DamagedSpan::{Known, NeedMore, Unknown};
        let a = encode_v1(1, b"key-a", &[7u8; 40], 0);
        let b = encode_v1(1, b"key-b", &[8u8; 12], 0);
        let two = |a: &[u8]| [a, &b[..]].concat();

        // Content rot: both lengths agree, whatever follows.
        let mut rot = a.clone();
        rot[30] ^= 0x01;
        assert!(matches!(decode_one(&two(&rot), 0), DecodeOne::Corrupt { .. }));
        assert_eq!(damaged_record_span(&two(&rot), 0), Known(a.len()));
        assert_eq!(damaged_record_span(&rot, 0), Known(a.len()), "the last record");
        assert_eq!(damaged_record_span(&[&rot[..], &rot[..]].concat(), 0), Known(a.len()), "the next one damaged too");

        // The sentinel alone damaged: the lengths still agree. Cut by the
        // window, its end is past the bytes read; at the extent's end the
        // rest of the extent is all there is.
        let mut no_sentinel = a.clone();
        no_sentinel[0] = 0x7f;
        assert_eq!(damaged_record_span(&two(&no_sentinel), 0), Known(a.len()));
        assert_eq!(damaged_record_span(&no_sentinel[..30], 100), NeedMore);
        assert_eq!(damaged_record_span(&no_sentinel[..30], 0), Known(30));
        assert_eq!(damaged_record_span(&no_sentinel[..10], 100), NeedMore, "the payload header is not all there");
        assert_eq!(damaged_record_span(&no_sentinel[..10], 0), Known(10), "shorter than any record");

        // The payload header's length damaged: the envelope's lands on `b`.
        let mut header = a.clone();
        header[6] ^= 0x01; // key_len
        assert!(matches!(decode_one(&two(&header), 0), DecodeOne::Corrupt { .. }));
        assert_eq!(damaged_record_span(&two(&header), 0), Known(a.len()));
        assert_eq!(damaged_record_span(&header, 0), Known(a.len()), "it lands on the extent's end");
        assert_eq!(damaged_record_span(&header, 100), NeedMore, "more of the extent follows: not judged yet");
        // The start of a record at the candidate end is evidence only at the
        // extent's end (a torn tail).
        let torn = [&header[..], &b[..10]].concat();
        assert_eq!(damaged_record_span(&torn, 0), Known(a.len()));
        assert_eq!(damaged_record_span(&torn, 100), NeedMore);

        // Envelope length and content both damaged: the payload header's lands.
        let mut both = a.clone();
        both[1] ^= 0x04;
        both[30] ^= 0x01;
        assert!(matches!(decode_one(&two(&both), 0), DecodeOne::Corrupt { .. }));
        assert_eq!(damaged_record_span(&two(&both), 0), Known(a.len()));

        // Neither length lands on a record: not known, whatever is read. A
        // value that looks like a record is not searched for.
        let mut lost = a.clone();
        lost[1] ^= 0x04;
        lost[6] ^= 0x02;
        let embedded = [&lost[..], &b[..], &b[..]].concat();
        assert_eq!(damaged_record_span(&embedded, 0), Unknown);
        // Agreeing lengths no record can have.
        let mut absurd = a.clone();
        absurd[4] ^= 0x40;
        absurd[13] ^= 0x40;
        assert_eq!(damaged_record_span(&two(&absurd), 1 << 40), Unknown);
    }
}
