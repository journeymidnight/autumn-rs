//! The meta stream's checkpoint record: a `TableLocations` in an envelope.
//!
//! ```text
//! [magic b"ACK1"][len u32 LE][len u32 LE][payload][crc32c u32 LE]
//! ```
//!
//! `payload` is the rkyv `TableLocations`; the CRC covers one length and the
//! payload. The length is written twice: the payload has no length of its own,
//! and with one copy a flipped length bit that points past the extent's end
//! reads exactly like an append torn before its ack, whose record is dropped.
//!
//! A meta extent is read whole, so every judgement is made at the extent's
//! end: a record is readable (`Ok` — also when its magic or one length is
//! damaged and the CRC still matches), an append torn before its ack (`Torn`:
//! a prefix of a record, its lengths agreeing and running past the end), or
//! damaged. `Torn` has no check of its own: both lengths damaged the same way
//! read as it, so a reader that sees a torn tail asks the extent's other
//! copies whether one reads further.

use crate::partition_rpc::{rkyv_decode, rkyv_encode, TableLocations};

pub const MAGIC: [u8; 4] = *b"ACK1";
const HEADER: usize = 12;
/// Bytes of a record beyond its payload.
pub const OVERHEAD: usize = HEADER + 4;

fn crc(len: u32, payload: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(&len.to_le_bytes()), payload)
}

pub fn encode(t: &TableLocations) -> Vec<u8> {
    let payload = rkyv_encode(t);
    let len = payload.len() as u32;
    let mut out = Vec::with_capacity(OVERHEAD + payload.len());
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&payload);
    out.extend_from_slice(&crc(len, &payload).to_le_bytes());
    out
}

/// What the bytes from a record's start to the extent's end hold.
#[derive(Debug, PartialEq, Eq)]
pub enum DecodeOne<'a> {
    Ok {
        payload: &'a [u8],
        /// The record's whole length.
        total: usize,
        /// The magic or one of the two lengths was damaged; the CRC matched.
        repaired: bool,
    },
    /// The start of a record whose append never completed.
    Torn,
    Damaged {
        reason: &'static str,
        /// Where the record ends, when both of its lengths say the same and it
        /// lies inside the extent.
        span: Option<usize>,
    },
}

pub const NOT_A_RECORD: &str = "does not start with a checkpoint record";

pub fn decode_one(bytes: &[u8]) -> DecodeOne<'_> {
    let magic = bytes.len().min(MAGIC.len());
    let magic_ok = bytes[..magic] == MAGIC[..magic];
    let damaged = |reason: &'static str, span| DecodeOne::Damaged { reason: if magic_ok { reason } else { NOT_A_RECORD }, span };
    if bytes.len() < HEADER {
        return if magic_ok { DecodeOne::Torn } else { damaged("", None) };
    }
    let at = |i: usize| u32::from_le_bytes(bytes[i..i + 4].try_into().unwrap());
    let (a, b) = (at(4), at(8));
    let fits = |l: u32| HEADER + l as usize + 4 <= bytes.len();
    let read = |l: u32| {
        let payload = &bytes[HEADER..HEADER + l as usize];
        let stored = u32::from_le_bytes(bytes[HEADER + l as usize..OVERHEAD + l as usize].try_into().unwrap());
        (crc(l, payload) == stored).then_some(payload)
    };
    if a == b {
        if !fits(a) {
            return if magic_ok { DecodeOne::Torn } else { damaged("", None) };
        }
        let total = OVERHEAD + a as usize;
        return match read(a) {
            Some(payload) => DecodeOne::Ok { payload, total, repaired: !magic_ok },
            None => damaged("CRC mismatch", Some(total)),
        };
    }
    for l in [a, b] {
        if let Some(payload) = fits(l).then(|| read(l)).flatten() {
            return DecodeOne::Ok { payload, total: OVERHEAD + l as usize, repaired: true };
        }
    }
    damaged("its two lengths disagree and neither matches the CRC", None)
}

/// The last complete record of a meta extent, as one copy of it reads.
#[derive(Debug, PartialEq, Eq)]
pub struct LastRecord<'a> {
    /// `None`: the extent holds no complete record.
    pub payload: Option<&'a [u8]>,
    /// How far this copy reads: the extent's length, or where its torn tail
    /// starts.
    pub end: usize,
    /// The extent ends in an append that never completed.
    pub torn_tail: bool,
    /// Records read through a damaged magic or length.
    pub repaired: usize,
    /// Damaged records with a readable record after them.
    pub superseded_damaged: usize,
}

/// This copy cannot say what the extent's last record is.
#[derive(Debug, PartialEq, Eq)]
pub struct Damage {
    pub offset: usize,
    pub reason: &'static str,
}

/// Walk `data` (a meta extent, whole) to its last complete record. A damaged
/// record is stepped over by its own lengths when they agree, and forgiven
/// only if a readable record follows it: the last record is the checkpoint,
/// the ones before it are superseded. A damaged record with none after it may
/// be the checkpoint, and one whose end is unknown hides whatever follows.
pub fn last_record(data: &[u8]) -> Result<LastRecord<'_>, Damage> {
    let mut out = LastRecord { payload: None, end: data.len(), torn_tail: false, repaired: 0, superseded_damaged: 0 };
    let mut at = 0usize;
    // The first damaged record since the last readable one, and how many.
    let mut unresolved: Option<(Damage, usize)> = None;
    while at < data.len() {
        match decode_one(&data[at..]) {
            DecodeOne::Ok { payload, total, repaired } => {
                out.payload = Some(payload);
                out.repaired += repaired as usize;
                out.superseded_damaged += unresolved.take().map_or(0, |(_, n)| n);
                at += total;
            }
            DecodeOne::Torn => {
                out.torn_tail = true;
                out.end = at;
                break;
            }
            DecodeOne::Damaged { reason, span } => {
                match &mut unresolved {
                    Some((_, n)) => *n += 1,
                    None => unresolved = Some((Damage { offset: at, reason }, 1)),
                }
                match span {
                    Some(n) => at += n,
                    None => break,
                }
            }
        }
    }
    match unresolved {
        Some((damage, _)) => Err(damage),
        None => Ok(out),
    }
}

/// A record's payload, decoded.
pub fn decode_payload(payload: &[u8]) -> Result<TableLocations, String> {
    rkyv_decode::<TableLocations>(payload)
        .map_err(|e| format!("a checkpoint record ({} bytes) passes its CRC and does not decode: {e}", payload.len()))
}

/// Why a copy cannot say what its last record is.
pub fn describe(d: &Damage) -> String {
    if d.reason != NOT_A_RECORD {
        return format!("the record at offset {} is damaged: {}", d.offset, d.reason);
    }
    let hint = if d.offset == 0 {
        " (if written before 0.4.0: `autumn-convert checkpoint`, every PS stopped; that tool refuses a damaged record)"
    } else {
        ""
    };
    format!("offset {} {NOT_A_RECORD}{hint}", d.offset)
}

/// `last_record`, decoded.
pub fn last_checkpoint(data: &[u8]) -> Result<Option<TableLocations>, String> {
    let last = last_record(data).map_err(|d| describe(&d))?;
    last.payload.map(decode_payload).transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::partition_rpc::{SstLocation, CHECKPOINT_KIND_NORMAL};

    fn ckpt(vp: u64) -> TableLocations {
        TableLocations {
            locs: vec![SstLocation { extent_id: vp, offset: 0, len: 100 }],
            vp_extent_id: vp,
            kind: CHECKPOINT_KIND_NORMAL,
            ..Default::default()
        }
    }

    fn vp(data: &[u8]) -> Result<Option<u64>, String> {
        last_checkpoint(data).map(|t| t.map(|t| t.vp_extent_id))
    }

    #[test]
    fn the_last_complete_record_is_the_checkpoint() {
        assert_eq!(vp(&[]), Ok(None));
        let two = [encode(&ckpt(1)), encode(&ckpt(2))].concat();
        assert_eq!(vp(&two), Ok(Some(2)));
        let r = last_record(&two).unwrap();
        assert_eq!((r.torn_tail, r.end, r.repaired, r.superseded_damaged), (false, two.len(), 0, 0));
    }

    /// An append cut anywhere before its end was never acked: the record
    /// before it stands, on this copy alone.
    #[test]
    fn a_torn_append_leaves_the_record_before_it() {
        let a = encode(&ckpt(1));
        let b = encode(&ckpt(2));
        for cut in 1..b.len() {
            let data = [&a[..], &b[..cut]].concat();
            let r = last_record(&data).unwrap_or_else(|d| panic!("cut {cut}: {d:?}"));
            assert_eq!((r.torn_tail, r.end), (true, a.len()), "cut {cut}");
            assert_eq!(vp(&data), Ok(Some(1)), "cut {cut}");
            assert_eq!(vp(&b[..cut]), Ok(None), "cut {cut}: no record at all");
        }
    }

    /// One damaged length is read through the other. With a single length a
    /// bit flipped upward read as a torn append and the record before stood in.
    #[test]
    fn a_damaged_length_is_read_through_the_other() {
        let a = encode(&ckpt(1));
        let b = encode(&ckpt(2));
        for byte in 4..12 {
            for bit in 0..8 {
                let mut bad = b.clone();
                bad[byte] ^= 1 << bit;
                let data = [&a[..], &bad[..]].concat();
                let r = last_record(&data).unwrap_or_else(|d| panic!("byte {byte} bit {bit}: {d:?}"));
                assert_eq!((r.repaired, r.torn_tail), (1, false), "byte {byte} bit {bit}");
                assert_eq!(vp(&data), Ok(Some(2)), "byte {byte} bit {bit}");
            }
        }
    }

    /// A damaged magic is read through too: both lengths and the CRC vouch for
    /// the record.
    #[test]
    fn a_damaged_magic_is_read_through_the_crc() {
        let a = encode(&ckpt(1));
        let b = encode(&ckpt(2));
        for byte in 0..4 {
            let mut bad = b.clone();
            bad[byte] ^= 0x10;
            let data = [&a[..], &bad[..]].concat();
            assert_eq!(last_record(&data).map(|r| r.repaired), Ok(1), "byte {byte}");
            assert_eq!(vp(&data), Ok(Some(2)), "byte {byte}");
            // With the content damaged as well it is no record.
            bad[20] ^= 0x10;
            let data = [&a[..], &bad[..]].concat();
            assert_eq!(last_record(&data), Err(Damage { offset: a.len(), reason: NOT_A_RECORD }), "byte {byte}");
        }
    }

    /// Both lengths damaged the same way, pointing past the end, read as a
    /// torn append: this copy alone cannot tell, so `end` says how far it
    /// read and the reader compares it with the other copies.
    #[test]
    fn both_lengths_damaged_alike_read_as_a_torn_tail() {
        let a = encode(&ckpt(1));
        let mut bad = encode(&ckpt(2));
        bad[7] ^= 0x40;
        bad[11] ^= 0x40;
        let data = [&a[..], &bad[..]].concat();
        let r = last_record(&data).unwrap();
        assert_eq!((r.torn_tail, r.end), (true, a.len()));
        assert!(r.end < last_record(&[&a[..], &encode(&ckpt(2))[..]].concat()).unwrap().end, "an intact copy reads further");
    }

    /// Any flipped bit in the last record's content or CRC is damage: nothing
    /// stands in.
    #[test]
    fn a_damaged_last_record_is_an_error() {
        let a = encode(&ckpt(1));
        let b = encode(&ckpt(2));
        for byte in 12..b.len() {
            let mut bad = b.clone();
            bad[byte] ^= 0x10;
            let data = [&a[..], &bad[..]].concat();
            let d = last_record(&data).expect_err(&format!("byte {byte}"));
            assert_eq!(d.offset, a.len(), "byte {byte}");
            // Followed by a torn append it is still the last complete record.
            let torn = [&data[..], &encode(&ckpt(3))[..7]].concat();
            assert_eq!(last_record(&torn).expect_err("torn after").offset, a.len(), "byte {byte}");
        }
        // Both lengths damaged: where it ends is not known.
        let mut bad = b.clone();
        bad[4] ^= 1;
        bad[9] ^= 1;
        let data = [&a[..], &bad[..], &encode(&ckpt(3))[..]].concat();
        assert_eq!(last_record(&data), Err(Damage { offset: a.len(), reason: "its two lengths disagree and neither matches the CRC" }));
    }

    /// A damaged record that a readable one follows is superseded.
    #[test]
    fn a_damaged_record_before_the_last_is_superseded() {
        let a = encode(&ckpt(1));
        let c = encode(&ckpt(3));
        for byte in 12..a.len() {
            let mut bad = a.clone();
            bad[byte] ^= 0x10;
            let data = [&bad[..], &bad[..], &c[..]].concat();
            let r = last_record(&data).unwrap_or_else(|d| panic!("byte {byte}: {d:?}"));
            assert_eq!(r.superseded_damaged, 2, "byte {byte}");
            assert_eq!(vp(&data), Ok(Some(3)), "byte {byte}");
        }
    }

    /// A record in the form before the envelope is not read as anything.
    #[test]
    fn a_record_without_the_envelope_is_refused() {
        let payload = rkyv_encode(&ckpt(1));
        let old = [&(payload.len() as u32).to_le_bytes()[..], &payload[..]].concat();
        let e = vp(&old).unwrap_err();
        assert!(e.contains("autumn-convert checkpoint"), "{e}");
        // After a readable record it is damage like any other.
        let data = [&encode(&ckpt(1))[..], &old[..]].concat();
        assert!(!vp(&data).unwrap_err().contains("autumn-convert"));
        // Long runs of bytes that are no record (zeros) are one finding.
        let zeros = vec![0u8; 1 << 20];
        assert_eq!(last_record(&zeros), Err(Damage { offset: 0, reason: NOT_A_RECORD }));
    }

    /// The bytes are a stored format.
    #[test]
    fn the_envelope_is_frozen() {
        let rec = encode(&TableLocations { vp_extent_id: 7, vp_offset: 9, kind: CHECKPOINT_KIND_NORMAL, ..Default::default() });
        assert_eq!(&rec[..4], b"ACK1");
        let len = u32::from_le_bytes(rec[4..8].try_into().unwrap());
        assert_eq!(rec[4..8], rec[8..12]);
        assert_eq!(rec.len(), OVERHEAD + len as usize);
        let stored = u32::from_le_bytes(rec[rec.len() - 4..].try_into().unwrap());
        assert_eq!(stored, crc32c::crc32c(&rec[8..rec.len() - 4]), "the CRC covers one length and the payload");
    }
}
