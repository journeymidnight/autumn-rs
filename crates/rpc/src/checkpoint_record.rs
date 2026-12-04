//! The meta stream's checkpoint record: a `TableLocations` in an envelope.
//!
//! ```text
//! [magic b"ACK2"][len u32 LE][len u32 LE][payload][crc32c u32 LE]
//! ```
//!
//! `payload` is the rkyv `TableLocations`; the CRC covers the magic, one
//! length and the payload. The length is written twice: the payload has no
//! length of its own, and with one copy a flipped length bit that points past
//! the extent's end reads exactly like an append torn before its ack, whose
//! record is dropped.
//!
//! The CRC starts from the magic so that it says which form a record is in: a
//! damaged magic is read through the CRC, and a record of another form never
//! passes it. 0.4.x wrote `ACK1`, whose CRC does not cover its magic and whose
//! payload is another `TableLocations`; reading that payload as this one could
//! decode without an error and mean something else. So an intact `ACK1` record
//! is told apart (its own CRC matches) and refused, naming the converter
//! (`autumn-convert checkpoint`), which reads it with `ACK1`.
//!
//! A meta extent is read whole, so every judgement is made at the extent's
//! end: a record is readable (`Ok` — also when its magic or one length is
//! damaged and the CRC still matches), an append torn before its ack (`Torn`:
//! a prefix of a record, its lengths agreeing and running past the end), or
//! damaged. `Torn` has no check of its own: both lengths damaged the same way
//! read as it, so a reader that sees a torn tail asks the extent's other
//! copies whether one reads further.

use crate::partition_rpc::{rkyv_decode, rkyv_encode, TableLocations};

/// A record form: its magic, and whether its CRC starts from the magic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Form {
    pub magic: [u8; 4],
    seeded: bool,
}

/// The form this build writes and reads.
pub const CURRENT: Form = Form { magic: *b"ACK2", seeded: true };
/// 0.4.x's form: refused here, read by `autumn-convert checkpoint`.
pub const ACK1: Form = Form { magic: *b"ACK1", seeded: false };

pub const MAGIC: [u8; 4] = CURRENT.magic;
const HEADER: usize = 12;
/// Bytes of a record beyond its payload.
pub const OVERHEAD: usize = HEADER + 4;

fn crc(form: Form, len: u32, payload: &[u8]) -> u32 {
    let seed = if form.seeded { crc32c::crc32c(&form.magic) } else { 0 };
    crc32c::crc32c_append(crc32c::crc32c_append(seed, &len.to_le_bytes()), payload)
}

pub fn encode(t: &TableLocations) -> Vec<u8> {
    encode_payload(CURRENT, &rkyv_encode(t))
}

/// A record of `form` around `payload`.
pub fn encode_payload(form: Form, payload: &[u8]) -> Vec<u8> {
    let len = payload.len() as u32;
    let mut out = Vec::with_capacity(OVERHEAD + payload.len());
    out.extend_from_slice(&form.magic);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(payload);
    out.extend_from_slice(&crc(form, len, payload).to_le_bytes());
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
/// An intact `ACK1` record read as the current form.
pub const WRITTEN_BY_0_4: &str = "is a checkpoint record written by 0.4.x";

pub fn decode_one(bytes: &[u8]) -> DecodeOne<'_> {
    decode_one_in(CURRENT, bytes)
}

/// `decode_one` for records of `form`.
pub fn decode_one_in(form: Form, bytes: &[u8]) -> DecodeOne<'_> {
    let magic = bytes.len().min(form.magic.len());
    let magic_ok = bytes[..magic] == form.magic[..magic];
    // The current reader's view of an `ACK1` record: torn is torn whatever the
    // form, and an intact one is named.
    let older = (form == CURRENT).then_some(ACK1).filter(|o| bytes[..magic] == o.magic[..magic]);
    let damaged = |reason: &'static str, span| DecodeOne::Damaged {
        reason: if magic_ok { reason } else { NOT_A_RECORD },
        span,
    };
    if bytes.len() < HEADER {
        return if magic_ok || older.is_some() { DecodeOne::Torn } else { damaged("", None) };
    }
    let at = |i: usize| u32::from_le_bytes(bytes[i..i + 4].try_into().unwrap());
    let (a, b) = (at(4), at(8));
    let fits = |l: u32| HEADER + l as usize + 4 <= bytes.len();
    let read_as = |f: Form, l: u32| {
        let payload = &bytes[HEADER..HEADER + l as usize];
        let stored = u32::from_le_bytes(bytes[HEADER + l as usize..OVERHEAD + l as usize].try_into().unwrap());
        (crc(f, l, payload) == stored).then_some(payload)
    };
    // A record that passes `ACK1`'s CRC is 0.4.x's, whatever its magic or one
    // of its lengths says (the CRC covers neither).
    let older_crc = |l: u32| (form == CURRENT && fits(l) && read_as(ACK1, l).is_some()).then_some(OVERHEAD + l as usize);
    let written_by_0_4 = |total| DecodeOne::Damaged { reason: WRITTEN_BY_0_4, span: Some(total) };
    if a == b {
        if !fits(a) {
            return if magic_ok || older.is_some() { DecodeOne::Torn } else { damaged("", None) };
        }
        let total = OVERHEAD + a as usize;
        return match read_as(form, a) {
            Some(payload) => DecodeOne::Ok { payload, total, repaired: !magic_ok },
            None if older_crc(a).is_some() => written_by_0_4(total),
            None => damaged("CRC mismatch", Some(total)),
        };
    }
    for l in [a, b] {
        if let Some(payload) = fits(l).then(|| read_as(form, l)).flatten() {
            return DecodeOne::Ok { payload, total: OVERHEAD + l as usize, repaired: true };
        }
    }
    if let Some(total) = older_crc(a).or_else(|| older_crc(b)) {
        return written_by_0_4(total);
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
    last_record_in(CURRENT, data)
}

/// `last_record` for records of `form`.
pub fn last_record_in(form: Form, data: &[u8]) -> Result<LastRecord<'_>, Damage> {
    let mut out = LastRecord { payload: None, end: data.len(), torn_tail: false, repaired: 0, superseded_damaged: 0 };
    let mut at = 0usize;
    // The first damaged record since the last readable one, and how many.
    let mut unresolved: Option<(Damage, usize)> = None;
    while at < data.len() {
        match decode_one_in(form, &data[at..]) {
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
    if d.reason == WRITTEN_BY_0_4 {
        return format!(
            "the record at offset {} {WRITTEN_BY_0_4}: convert it with `autumn-convert checkpoint`, every PS stopped",
            d.offset
        );
    }
    if d.reason != NOT_A_RECORD {
        return format!("the record at offset {} is damaged: {}", d.offset, d.reason);
    }
    let hint = if d.offset == 0 {
        " (a record written before 0.4.0 converts with 0.4.x's `autumn-convert checkpoint` first)"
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
        assert!(e.contains("before 0.4.0"), "{e}");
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
        assert_eq!(&rec[..4], b"ACK2");
        let len = u32::from_le_bytes(rec[4..8].try_into().unwrap());
        assert_eq!(rec[4..8], rec[8..12]);
        assert_eq!(rec.len(), OVERHEAD + len as usize);
        let stored = u32::from_le_bytes(rec[rec.len() - 4..].try_into().unwrap());
        let covered = [&b"ACK2"[..], &rec[8..rec.len() - 4]].concat();
        assert_eq!(stored, crc32c::crc32c(&covered), "the CRC covers the magic, one length and the payload");
        // 0.4.x's form, as `autumn-convert checkpoint` reads it.
        let old = encode_payload(ACK1, &rec[12..rec.len() - 4]);
        assert_eq!(&old[..4], b"ACK1");
        let stored = u32::from_le_bytes(old[old.len() - 4..].try_into().unwrap());
        assert_eq!(stored, crc32c::crc32c(&old[8..old.len() - 4]), "ACK1's CRC covers one length and the payload");
    }

    /// An intact 0.4.x record is named, not read as this form; its torn
    /// append is a torn append; this form's damaged magic is still read.
    #[test]
    fn a_0_4_record_is_refused_and_names_the_converter() {
        let payload = rkyv_encode(&ckpt(3));
        let old = encode_payload(ACK1, &payload);
        assert_eq!(last_record(&old), Err(Damage { offset: 0, reason: WRITTEN_BY_0_4 }));
        assert!(vp(&old).unwrap_err().contains("autumn-convert checkpoint"));
        // The converter reads it.
        let r = last_record_in(ACK1, &old).unwrap();
        assert_eq!(r.payload, Some(&payload[..]));
        // A current record after it in the same extent supersedes it, as any
        // record does a damaged one; last, it is refused.
        let data = [&old[..], &encode(&ckpt(4))[..]].concat();
        assert_eq!(vp(&data), Ok(Some(4)), "superseded inside one extent");
        assert_eq!(vp(&[&encode(&ckpt(4))[..], &old[..]].concat()).map_err(|e| e.contains("0.4.x")), Err(true));
        for cut in 1..old.len() {
            assert_eq!(last_record(&old[..cut]).map(|r| r.torn_tail), Ok(true), "cut {cut}");
        }
        // A current record whose magic reads ACK1 is this form's, by its CRC.
        let mut bad = encode(&ckpt(5));
        bad[3] = b'1';
        assert_eq!(vp(&bad), Ok(Some(5)));
        // And an ACK1 record never passes the current CRC.
        assert!(matches!(decode_one(&old), DecodeOne::Damaged { reason: WRITTEN_BY_0_4, .. }));
        // Its own CRC names it through a damaged length or a damaged magic.
        for at in [5, 9, 0] {
            let mut bad = old.clone();
            bad[at] ^= 0x01;
            assert_eq!(last_record(&bad), Err(Damage { offset: 0, reason: WRITTEN_BY_0_4 }), "byte {at}");
        }
    }

}
