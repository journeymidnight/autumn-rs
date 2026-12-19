use std::collections::HashMap;

use bytes::Bytes;

use super::bloom::BloomFilterBuilder;
use super::format::{
    BlockOffset, EntryHeader, MetaBlock, BLOCK_SIZE_TARGET, ENTRY_VALUE_HEADER,
    MAX_ENTRIES_PER_BLOCK,
};


/// Builds a block-based SSTable in memory.
///
/// Call `add()` for each entry (internal keys in sorted order), then `finish()`
/// for the table as the segments its blocks were written into, appended as
/// they are (`append_segments_with_crc`, with `BuiltSst::crc`): no buffer ever
/// holds the whole table.
///
/// SSTable layout:
///   [Block 0][Block 1]...[Block N][MetaBlock bytes][meta_len: u32 LE]
pub struct SstBuilder {
    /// Full segments: runs of whole blocks, each at least `segment_bytes`.
    segments: Vec<Seg>,
    /// The segment being written; the open block is its tail from `block_start`.
    seg: Seg,
    /// Where each segment is written: the PS's arena (registered, so the
    /// append carries a memh) or the heap. `None` on TCP and in tests.
    arena: Option<std::sync::Arc<autumn_transport::Arena>>,
    block_start: usize,
    segment_bytes: usize,
    block_offsets: Vec<BlockOffset>,
    running_offset: u32,

    // Current block state
    entry_offsets: Vec<u32>, // byte offsets of entries in the open block
    base_key: Vec<u8>,       // index key of the open block (`block_base_key`)

    // Bloom filter over all entries
    bloom: BloomFilterBuilder,

    // Metadata
    seq_num: u64,
    vp_extent_id: u64,
    vp_offset: u64,
    smallest_key: Vec<u8>,
    biggest_key: Vec<u8>,
    total_raw_bytes: u64,
    /// Discard stats to embed in MetaBlock (set via set_discards before finish()).
    discards: HashMap<u64, i64>,
    /// Earliest non-zero expires_at seen across all entries.
    min_expires_at: u64,
    num_entries: u64,
    num_deletions: u64,
    /// Index each block by its real first key, as builders before
    /// `block_base_key` did (tables still in service are built that way).
    #[cfg(test)]
    first_key_index: bool,
}

impl SstBuilder {
    /// `expected_keys` sizes the bloom filter (1% FPR at that many keys); a
    /// table holding more keys degrades its filter, never its correctness.
    pub fn new(vp_extent_id: u64, vp_offset: u64, expected_keys: usize) -> Self {
        SstBuilder {
            segments: Vec::new(),
            seg: Seg::Unstarted,
            arena: None,
            block_start: 0,
            segment_bytes: crate::params().sst_segment_bytes.get(),
            block_offsets: Vec::new(),
            running_offset: 0,
            entry_offsets: Vec::new(),
            base_key: Vec::new(),
            bloom: BloomFilterBuilder::new(expected_keys, crate::params().sst_bloom_fp_rate.get()),
            seq_num: 0,
            vp_extent_id,
            vp_offset,
            smallest_key: Vec::new(),
            biggest_key: Vec::new(),
            total_raw_bytes: 0,
            discards: HashMap::new(),
            min_expires_at: 0,
            num_entries: 0,
            num_deletions: 0,
            #[cfg(test)]
            first_key_index: false,
        }
    }

    /// Write the segments into `arena` (the PS's, shared with the block
    /// cache), so each leaves with its chunk's memh and the append to the
    /// extent nodes is not staged into a pool buffer. The arena is offered
    /// only on UCX — on TCP a memh means nothing and the segments stay on the
    /// heap. A segment the arena has no room for falls back to the heap.
    pub fn in_arena(mut self, arena: Option<std::sync::Arc<autumn_transport::Arena>>) -> Self {
        self.arena = arena;
        self
    }

    #[cfg(test)]
    pub fn with_first_key_index(mut self) -> Self {
        self.first_key_index = true;
        self
    }

    /// Segments of `n` bytes instead of `--sst-segment-bytes`.
    #[cfg(test)]
    pub fn with_segment_bytes(mut self, n: usize) -> Self {
        self.segment_bytes = n;
        self
    }

    /// Set the discard map to embed in this SSTable's MetaBlock.
    /// Should be called before `finish()`.
    pub fn set_discards(&mut self, discards: HashMap<u64, i64>) {
        self.discards = discards;
    }

    /// Raise the table's seq to at least `seq`. A table's seq is the newest seq
    /// it accounts for, which a compaction output sets to its inputs' newest:
    /// the entries it dropped were written at those seqs and may still be in
    /// the log.
    pub fn cover_seq(&mut self, seq: u64) {
        self.seq_num = self.seq_num.max(seq);
    }

    /// Add one entry to the SSTable.
    ///
    /// `internal_key` is a MVCC key (user_key ++ 8-byte inverted-seq suffix);
    /// callers must add entries in `cmp_internal_keys` order.
    /// `op` = 1 for put, 2 for delete, 0x81 (1|OP_VALUE_POINTER) for value-pointer.
    /// `value` bytes are appended verbatim (may be actual value or 16-byte ValuePointer).
    /// `expires_at` = 0 means no expiry.
    pub fn add(&mut self, internal_key: &[u8], op: u8, value: &[u8], expires_at: u64) {
        // Estimate if adding this entry would exceed the block size target.
        let entry_size = EntryHeader::SIZE + internal_key.len() + ENTRY_VALUE_HEADER + value.len();
        if !self.entry_offsets.is_empty()
            && (self.block_len() + entry_size > BLOCK_SIZE_TARGET
                || self.entry_offsets.len() >= MAX_ENTRIES_PER_BLOCK)
        {
            self.finish_block();
        }
        if self.seg.is_unstarted() {
            // One buffer per segment, taken at its full size: arena memory
            // cannot grow, and a heap `Vec` that grew by doubling would copy
            // everything written so far at each step.
            self.seg = Seg::start(self.arena.as_deref(), self.segment_bytes);
        }

        // Track metadata
        self.num_entries += 1;
        if op & 0x7f == crate::OP_TOMBSTONE {
            self.num_deletions += 1;
        }
        let ts = crate::parse_ts(internal_key);
        if ts > self.seq_num {
            self.seq_num = ts;
        }

        if expires_at > 0 && (self.min_expires_at == 0 || expires_at < self.min_expires_at) {
            self.min_expires_at = expires_at;
        }

        if self.base_key.is_empty() {
            // `biggest_key` is still the previous block's last key here.
            self.base_key = block_base_key(&self.biggest_key, internal_key);
            #[cfg(test)]
            if self.first_key_index {
                self.base_key = internal_key.to_vec();
            }
        }
        if self.smallest_key.is_empty() {
            self.smallest_key = internal_key.to_vec();
        }
        self.biggest_key = internal_key.to_vec();

        // Bloom filter: hash on user key only (strip the fixed-width suffix)
        self.bloom.add_user_key(crate::parse_key(internal_key));

        // Prefix compression against the base key (the decoder's hint).
        let overlap = common_prefix_len(&self.base_key, internal_key);
        let diff_key = &internal_key[overlap..];

        // Record entry offset (from start of current block)
        self.entry_offsets.push(self.block_len() as u32);

        // Write entry: [header:4][diff_key][op:1][val_len:4][expires_at:8][value]
        let hdr = EntryHeader {
            overlap: overlap as u16,
            diff_len: diff_key.len() as u16,
        };
        self.seg.extend_from_slice(&hdr.encode());
        self.seg.extend_from_slice(diff_key);
        self.seg.push(op);
        self.seg.extend_from_slice(&(value.len() as u32).to_le_bytes());
        self.seg.extend_from_slice(&expires_at.to_le_bytes());
        self.seg.extend_from_slice(value);

        self.total_raw_bytes += entry_size as u64;
    }

    /// Encoded bytes so far: finished blocks plus the open block and its
    /// offset table (the MetaBlock, bloom and index come on top at `finish`).
    pub fn encoded_len(&self) -> u64 {
        self.running_offset as u64 + self.block_len() as u64 + 4 * self.entry_offsets.len() as u64
    }

    /// Returns `true` if no entries have been added yet.
    pub fn is_empty(&self) -> bool {
        self.block_offsets.is_empty() && self.entry_offsets.is_empty()
    }

    /// Bytes of the open block written so far (entries, before its footer).
    fn block_len(&self) -> usize {
        self.seg.len() - self.block_start
    }

    /// Finalise the SSTable: its segments, in order, the MetaBlock and its
    /// length closing the last.
    pub fn finish(mut self) -> BuiltSst {
        // Flush last block
        if !self.entry_offsets.is_empty() {
            self.finish_block();
        }

        let bloom_filter = self.bloom.finish();
        let meta = MetaBlock {
            block_offsets: self.block_offsets,
            bloom_data: bloom_filter.encode(),
            smallest_key: self.smallest_key,
            biggest_key: self.biggest_key,
            estimated_size: self.total_raw_bytes,
            seq_num: self.seq_num,
            vp_extent_id: self.vp_extent_id,
            vp_offset: self.vp_offset,
            discards: self.discards,
            min_expires_at: self.min_expires_at,
            num_entries: self.num_entries,
            num_deletions: self.num_deletions,
        };
        let meta_bytes = meta.encode();
        let meta_len = meta_bytes.len() as u32;
        let mut segments: Vec<autumn_transport::RegBytes> =
            self.segments.drain(..).map(Seg::freeze).collect();
        let open = std::mem::replace(&mut self.seg, Seg::Unstarted);
        if open.len() > 0 {
            segments.push(open.freeze());
        }
        // The MetaBlock and the trailer (meta_len, 4 bytes LE, where the
        // reader finds it) close the table in a segment of their own: the
        // MetaBlock carries the bloom and the block index, so it can be larger
        // than a data segment, and an arena buffer cannot grow.
        let mut tail = Seg::start(self.arena.as_deref(), meta_bytes.len() + 4);
        tail.extend_from_slice(&meta_bytes);
        tail.extend_from_slice(&meta_len.to_le_bytes());
        let last = tail.freeze();
        let meta = Bytes::clone(&last).slice(..meta_bytes.len());
        segments.push(last);
        // Every caller finishes in the blocking pool, so this scan stays off
        // the partition and SST threads; the append reuses it.
        let crc = segments.iter().fold(0, |c, s| crc32c::crc32c_append(c, &s[..]));
        BuiltSst { segments, meta, crc }
    }

    // -----------------------------------------------------------------------
    // Private helpers
    // -----------------------------------------------------------------------

    fn finish_block(&mut self) {
        if self.entry_offsets.is_empty() {
            return;
        }
        let block_start_offset = self.running_offset;

        // Append footer: [entry_offsets * 4B LE][num_entries: 4B LE]
        for &off in &self.entry_offsets {
            self.seg.extend_from_slice(&off.to_le_bytes());
        }
        let num = self.entry_offsets.len() as u32;
        self.seg.extend_from_slice(&num.to_le_bytes());

        // CRC32C over everything so far (entries + offsets + num_entries)
        let crc = crc32c::crc32c(self.seg.tail(self.block_start));
        self.seg.extend_from_slice(&crc.to_le_bytes());

        let block_len = self.block_len() as u32;
        let base_key = std::mem::take(&mut self.base_key);

        self.block_offsets.push(BlockOffset {
            key: base_key,
            relative_offset: block_start_offset,
            block_len,
        });

        self.running_offset += block_len;
        self.entry_offsets.clear();
        // Closed while it can no longer take a whole block, so it stays within
        // `segment_bytes` (a UCX send cuts anything larger into pieces).
        if self.seg.len() + MAX_BLOCK_BYTES > self.segment_bytes {
            self.segments.push(std::mem::replace(&mut self.seg, Seg::Unstarted));
        }
        self.block_start = self.seg.len();
    }
}

/// One segment under construction. `Reg` is arena memory, written through a
/// cursor of our own because the whole allocation reads as filled; `Heap` is a
/// plain `Vec`, which is what a builder with no arena, and one whose arena is
/// full, uses. A write that would pass the end of an arena buffer spills the
/// segment to the heap rather than being refused: a block holding one key
/// larger than `--sst-segment-bytes` is legal and must still be written.
enum Seg {
    /// Nothing written yet and no buffer taken (the old `capacity() == 0`).
    Unstarted,
    Reg {
        buf: autumn_transport::PooledBuf,
        len: usize,
    },
    Heap(Vec<u8>),
}

impl Seg {
    fn len(&self) -> usize {
        match self {
            Seg::Unstarted => 0,
            Seg::Reg { len, .. } => *len,
            Seg::Heap(v) => v.len(),
        }
    }

    fn is_unstarted(&self) -> bool {
        matches!(self, Seg::Unstarted)
    }

    /// Take `want` bytes of `arena`, or a heap buffer reserved once at that
    /// size (so it never grows by doubling, which copies everything written).
    fn start(arena: Option<&autumn_transport::Arena>, want: usize) -> Seg {
        match arena.and_then(|a| a.alloc(want)) {
            Some(buf) => Seg::Reg { buf, len: 0 },
            None => Seg::Heap(Vec::with_capacity(want)),
        }
    }

    /// Move an arena segment's bytes to the heap, for a write past its end.
    fn spill(&mut self, extra: usize) {
        if let Seg::Reg { buf, len } = self {
            let mut v = Vec::with_capacity(*len + extra);
            v.extend_from_slice(&buf.filled()[..*len]);
            *self = Seg::Heap(v);
        }
    }

    fn extend_from_slice(&mut self, bytes: &[u8]) {
        if let Seg::Reg { buf, len } = self {
            if *len + bytes.len() > buf.cap() {
                self.spill(bytes.len());
            } else {
                buf.dest_mut()[*len..*len + bytes.len()].copy_from_slice(bytes);
                *len += bytes.len();
                return;
            }
        }
        match self {
            Seg::Heap(v) => v.extend_from_slice(bytes),
            // `start` is called before the first write of every segment.
            Seg::Unstarted => unreachable!("a segment is started before it is written"),
            Seg::Reg { .. } => unreachable!("spilled just above"),
        }
    }

    fn push(&mut self, byte: u8) {
        self.extend_from_slice(&[byte]);
    }

    /// The bytes from `from` to the end, for the open block's CRC.
    fn tail(&self, from: usize) -> &[u8] {
        match self {
            Seg::Unstarted => &[],
            Seg::Reg { buf, len } => &buf.filled()[from..*len],
            Seg::Heap(v) => &v[from..],
        }
    }

    /// The segment as a value: arena memory keeps its chunk's memh (`slice`
    /// carries it), heap memory carries none and is staged at a UCX send.
    fn freeze(self) -> autumn_transport::RegBytes {
        match self {
            Seg::Unstarted => autumn_transport::RegBytes::default(),
            Seg::Reg { buf, len } => buf.freeze().slice(..len),
            Seg::Heap(v) => Bytes::from(v).into(),
        }
    }
}

/// A finished SSTable: `segments` in order are its bytes.
pub struct BuiltSst {
    pub segments: Vec<autumn_transport::RegBytes>,
    /// The MetaBlock (without the trailing length), a view into the last segment.
    meta: Bytes,
    /// crc32c of the segments in order: the append's payload crc.
    crc: u32,
}

impl BuiltSst {
    pub fn len(&self) -> u64 {
        self.segments.iter().map(|s| s.len() as u64).sum()
    }

    pub fn crc(&self) -> u32 {
        self.crc
    }

    /// The MetaBlock, for `SstReader::open_paged_from_meta`.
    pub fn meta(&self) -> &[u8] {
        &self.meta
    }

    /// The whole table in one buffer (a copy), for a reader over resident bytes.
    #[cfg(test)]
    pub fn to_bytes(&self) -> Bytes {
        if let [one] = self.segments.as_slice() {
            return Bytes::clone(one);
        }
        let mut all = Vec::with_capacity(self.len() as usize);
        for s in &self.segments {
            all.extend_from_slice(&s[..]);
        }
        Bytes::from(all)
    }
}

/// The largest ordinary block: its entries up to `BLOCK_SIZE_TARGET` (an entry
/// holds a ValuePointer or a value of at most 4 KiB) and its footer. A block
/// with one huge key can be larger; its segment then goes in two pieces.
const MAX_BLOCK_BYTES: usize = BLOCK_SIZE_TARGET + 4 * MAX_ENTRIES_PER_BLOCK + 8;

/// The index key of a block starting at `first`, after a block ending at
/// `prev` (empty for the first block): any key in `(prev, first]` finds the
/// block. When the boundary falls between two user keys it is `first`'s user
/// key with the smallest suffix, the key a point lookup seeks to, so a key at
/// the head of a block is found there without reading the block before it.
/// A boundary inside one user key's versions keeps `first`: the newer
/// versions are in the block before.
fn block_base_key(prev: &[u8], first: &[u8]) -> Vec<u8> {
    let user = crate::parse_key(first);
    if prev.is_empty() || crate::parse_key(prev) == user {
        first.to_vec()
    } else {
        crate::key_with_ts(user, u64::MAX)
    }
}

/// Length of the common prefix of two byte slices.
fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sstable::iterator::TableIterator;
    use crate::sstable::reader::SstReader;

    fn ikey(user_key: &[u8], seq: u64) -> Vec<u8> {
        crate::key_with_ts(user_key, seq)
    }

    #[test]
    fn build_and_read_round_trip() {
        let mut b = SstBuilder::new(0, 0, 1024);
        // Add entries in sorted order (higher seq = sorts first for same user key)
        let keys = vec![
            (b"apple".as_ref(), 10u64),
            (b"banana".as_ref(), 5u64),
            (b"cherry".as_ref(), 20u64),
        ];
        for (uk, seq) in &keys {
            b.add(&ikey(uk, *seq), 1, b"value", 0);
        }
        let data = b.finish().to_bytes().to_vec();
        assert!(!data.is_empty());

        let reader = SstReader::from_bytes(bytes::Bytes::from(data)).expect("reader");
        assert_eq!(
            reader.block_count(),
            1,
            "should be one block for 3 small entries"
        );
        assert_eq!(reader.seq_num(), 20);
        assert!(!reader.smallest_key().is_empty());
    }

    #[test]
    fn crc_corruption_detected() {
        let mut b = SstBuilder::new(0, 0, 1024);
        b.add(&ikey(b"key", 1), 1, b"val", 0);
        let mut data = b.finish().to_bytes().to_vec();
        // Corrupt a byte in the first block
        if data.len() > 5 {
            data[5] ^= 0xFF;
        }
        // Reading should fail with a CRC error
        let reader = SstReader::from_bytes(bytes::Bytes::from(data)).expect("reader opens");
        // Trying to read the first block should produce a CRC error
        let result = reader.read_block(0);
        assert!(result.is_err(), "expected CRC error");
    }

    #[test]
    fn discards_round_trip() {
        let mut b = SstBuilder::new(42, 100, 1024);
        b.add(&ikey(b"key", 1), 1, b"val", 0);
        let mut discards = HashMap::new();
        discards.insert(10u64, 500i64);
        discards.insert(20u64, 1024i64);
        b.set_discards(discards.clone());
        let data = b.finish().to_bytes().to_vec();

        let reader = SstReader::from_bytes(bytes::Bytes::from(data)).expect("reader");
        assert_eq!(reader.discards.get(&10), Some(&500i64));
        assert_eq!(reader.discards.get(&20), Some(&1024i64));
        assert_eq!(reader.discards.len(), 2);
    }

    #[test]
    fn min_expires_at_with_expiry() {
        let mut b = SstBuilder::new(0, 0, 1024);
        b.add(&ikey(b"a", 1), 1, b"v1", 1000);
        b.add(&ikey(b"b", 2), 1, b"v2", 500);
        b.add(&ikey(b"c", 3), 1, b"v3", 0); // no expiry
        b.add(&ikey(b"d", 4), 1, b"v4", 800);
        let data = b.finish().to_bytes().to_vec();
        let reader = SstReader::from_bytes(bytes::Bytes::from(data)).expect("reader");
        assert_eq!(reader.min_expires_at, 500);
    }

    #[test]
    fn mixed_gallery_like_keys_round_trip() {
        let mut b = SstBuilder::new(0, 0, 1024);
        let keys = [
            b".thumb/320/Patreon--leeesovely-October-2024-MissKON.com-241.jpg".as_ref(),
            b".thumb/320/Patreon--leeesovely-October-2024-MissKON.com-299.jpg".as_ref(),
            b"Patreon--leeesovely-October-2024-MissKON.com-003.jpg".as_ref(),
            b"Patreon--leeesovely-October-2024-MissKON.com-300.jpg".as_ref(),
            b"Patreon--leeesovely-October-2024-MissKON.com-301.jpg".as_ref(),
        ];
        for (seq, key) in keys.iter().enumerate() {
            b.add(&ikey(key, seq as u64 + 1), 1, b"value", 0);
        }

        let data = b.finish().to_bytes().to_vec();
        let reader =
            std::sync::Arc::new(SstReader::from_bytes(bytes::Bytes::from(data)).expect("reader"));
        let mut it = TableIterator::new(reader);
        it.rewind();

        let mut seen = Vec::new();
        while let Some(item) = it.item() {
            seen.push(crate::parse_key(&item.key).to_vec());
            it.next();
        }

        assert_eq!(seen, keys.iter().map(|k| k.to_vec()).collect::<Vec<_>>());
    }

    #[test]
    fn gallery_like_rightmost_slice_round_trip() {
        let mut b = SstBuilder::new(0, 0, 1024);
        let mut keys: Vec<Vec<u8>> = (241..=301)
            .map(|i| {
                format!(".thumb/320/Patreon--leeesovely-October-2024-MissKON.com-{i:03}.jpg")
                    .into_bytes()
            })
            .collect();
        keys.push(b"Patreon--leeesovely-October-2024-MissKON.com-003.jpg".to_vec());
        keys.extend((276..=301).map(|i| {
            format!("Patreon--leeesovely-October-2024-MissKON.com-{i:03}.jpg").into_bytes()
        }));

        for (seq, key) in keys.iter().enumerate() {
            b.add(&ikey(key, seq as u64 + 1), 1, b"value", 0);
        }

        let data = b.finish().to_bytes().to_vec();
        let reader =
            std::sync::Arc::new(SstReader::from_bytes(bytes::Bytes::from(data)).expect("reader"));
        let mut it = TableIterator::new(reader);
        it.rewind();

        let mut seen = Vec::new();
        while let Some(item) = it.item() {
            seen.push(crate::parse_key(&item.key).to_vec());
            it.next();
        }

        assert_eq!(seen, keys);
    }

    #[test]
    fn the_meta_block_counts_entries_and_deletions() {
        let mut b = SstBuilder::new(0, 0, 1024);
        let mut vp = vec![0u8; crate::VALUE_POINTER_SIZE];
        vp[0] = 7;
        b.add(&ikey(b"a", 9), 1, b"v", 0);
        b.add(&ikey(b"a", 3), 1, b"old", 0);
        b.add(&ikey(b"b", 8), crate::OP_TOMBSTONE, b"", 0);
        b.add(&ikey(b"b", 2), 1 | crate::OP_VALUE_POINTER, &vp, 0);
        b.add(&ikey(b"c", 7), crate::OP_TOMBSTONE, b"", 0);
        let reader = SstReader::from_bytes(b.finish().to_bytes()).expect("reader");
        assert_eq!(reader.num_entries, 5);
        assert_eq!(reader.num_deletions, 2);

        let empty = SstReader::from_bytes(SstBuilder::new(0, 0, 1024).finish().to_bytes())
            .expect("empty reader");
        assert_eq!((empty.num_entries, empty.num_deletions), (0, 0));
    }

    /// A table written into small segments is the table written into one:
    /// every segment ends on a block boundary, and a reader opened from the
    /// meta alone sees the blocks a reader of the whole bytes does.
    #[test]
    fn segments_join_into_the_same_table() {
        let build = |segment_bytes: Option<usize>| {
            let mut b = SstBuilder::new(7, 9, 20_000);
            if let Some(n) = segment_bytes {
                b = b.with_segment_bytes(n);
            }
            for i in 0..20_000u32 {
                let key = crate::key_with_ts(format!("key-{i:08}").as_bytes(), u64::from(i) + 1);
                b.add(&key, crate::OP_PUT, &vec![(i % 251) as u8; 200 + (i % 7) as usize * 40], 0);
            }
            b.finish()
        };
        let whole = build(Some(64 << 20)); // the blocks in one segment
        let cut = build(Some(1 << 20));
        // The MetaBlock closes the table in a segment of its own, so a table's
        // blocks are followed by exactly one more segment.
        assert_eq!(whole.segments.len(), 2);
        assert!(cut.segments.len() >= 5, "{} segments", cut.segments.len());
        assert_eq!(cut.to_bytes(), whole.to_bytes());
        // The append's payload crc is the table's, however it was cut.
        assert_eq!(cut.crc(), crc32c::crc32c(&whole.to_bytes()));
        assert_eq!(whole.crc(), cut.crc());
        let meta = MetaBlock::decode(cut.meta()).expect("meta");
        assert_eq!(meta.num_entries, 20_000);
        assert_eq!(
            cut.segments.last().expect("meta segment").len(),
            cut.meta().len() + 4,
            "the last segment is the MetaBlock and its length, nothing else"
        );
        let ends: Vec<u64> =
            meta.block_offsets.iter().map(|o| u64::from(o.relative_offset) + u64::from(o.block_len)).collect();
        // Every segment of blocks ends on a block boundary; all but the last
        // close only once another block no longer fits.
        let data = &cut.segments[..cut.segments.len() - 1];
        let mut at = 0u64;
        for (i, seg) in data.iter().enumerate() {
            assert!(seg.len() <= 1 << 20, "a segment stays within its size: {}", seg.len());
            if i + 1 < data.len() {
                assert!(seg.len() + 2 * MAX_BLOCK_BYTES > 1 << 20, "and closes only when a block no longer fits: {}", seg.len());
            }
            at += seg.len() as u64;
            assert!(ends.contains(&at), "segment ends at {at}, inside a block");
        }
        let resident = SstReader::from_bytes(whole.to_bytes()).expect("reader");
        let paged = SstReader::open_paged_from_meta(cut.meta(), 3, 0, cut.len()).expect("paged reader");
        assert_eq!(paged.block_count(), resident.block_count());
        assert_eq!((paged.smallest_key(), paged.biggest_key()), (resident.smallest_key(), resident.biggest_key()));
    }

    fn table(arena: Option<std::sync::Arc<autumn_transport::Arena>>, segment_bytes: usize, value_len: usize) -> BuiltSst {
        table_of(arena, segment_bytes, value_len, 2_000)
    }

    fn table_of(arena: Option<std::sync::Arc<autumn_transport::Arena>>, segment_bytes: usize, value_len: usize, n: u32) -> BuiltSst {
        let mut b = SstBuilder::new(7, 9, n as usize).in_arena(arena).with_segment_bytes(segment_bytes);
        for i in 0..n {
            let key = crate::key_with_ts(format!("key-{i:08}").as_bytes(), u64::from(i) + 1);
            b.add(&key, crate::OP_PUT, &vec![(i % 251) as u8; value_len], 0);
        }
        b.finish()
    }

    /// EVERY segment of a builder given an arena is written INTO that arena,
    /// so each leaves with its chunk's memh and a UCX append sends it as it
    /// lies. Red without `in_arena`: the arena stays empty.
    ///
    /// The arena's bytes in use are what makes this discriminate. `mapped_bytes`
    /// alone would pass with ONE segment in the arena and the rest on the heap,
    /// since a chunk is mapped whole on the first allocation.
    #[test]
    fn segments_are_written_into_the_arena() {
        let arena = std::sync::Arc::new(autumn_transport::Arena::new(256 << 20));
        assert_eq!(arena.used_bytes(), 0);
        // 64 KiB values and 1 MiB segments: several data segments, each full.
        let in_arena = table(Some(arena.clone()), 1 << 20, 64 << 10);
        assert!(in_arena.segments.len() >= 3, "{} segments", in_arena.segments.len());
        // A data segment holds the WHOLE buffer it was given until it drops
        // (`freeze` slices the view, not the range), so a table costs the
        // arena its data segments at full size plus the exact meta segment.
        // This is what an operator sizes against, and it is why the last
        // segment's unused tail is bounded by one `--sst-segment-bytes`.
        let meta_seg = in_arena.segments.last().expect("a table closes with its meta").len();
        let want = (in_arena.segments.len() - 1) * (1 << 20) + meta_seg.next_multiple_of(4 << 10);
        assert_eq!(arena.used_bytes(), want, "every segment is arena memory");
        // Byte for byte the table a heap build makes.
        assert_eq!(in_arena.to_bytes(), table(None, 1 << 20, 64 << 10).to_bytes());
        assert_eq!(in_arena.crc(), table(None, 1 << 20, 64 << 10).crc());
        // Dropping the table gives the arena its room back — what "the builds
        // in flight" means when the arena is sized against the block cache.
        drop(in_arena);
        assert_eq!(arena.used_bytes(), 0, "a finished table frees its segments");
    }

    /// An arena with room for part of a table hands that part out and leaves
    /// the rest on the heap: the segments are then mixed, and the table is
    /// still exact. The all-heap case alone would not cover the mixture.
    #[test]
    fn an_arena_that_fills_mid_table_leaves_the_rest_on_the_heap() {
        // A cap under one chunk still makes one (the floor), so the mixture
        // needs a table past 256 MiB: 5000 x 64 KiB = 312 MiB of values.
        let arena = std::sync::Arc::new(autumn_transport::Arena::new(1));
        let mixed = table_of(Some(arena.clone()), 1 << 20, 64 << 10, 5_000);
        assert_eq!(arena.mapped_bytes(), 256 << 20, "exactly one chunk, at the floor");
        let used = arena.used_bytes();
        assert!(used > 0, "some segments came from the arena");
        assert!(
            used < (mixed.segments.len() - 1) * (1 << 20),
            "and it ran out before the last ({used} for {} segments)",
            mixed.segments.len()
        );
        assert_eq!(mixed.to_bytes(), table_of(None, 1 << 20, 64 << 10, 5_000).to_bytes());
        assert_eq!(mixed.crc(), table_of(None, 1 << 20, 64 << 10, 5_000).crc());
    }

    /// A builder that was given an arena and never got an entry still closes
    /// the table: the MetaBlock segment is taken from the arena like any other.
    #[test]
    fn an_empty_builder_closes_its_table_from_the_arena() {
        let arena = std::sync::Arc::new(autumn_transport::Arena::new(256 << 20));
        let empty = SstBuilder::new(7, 9, 0).in_arena(Some(arena.clone())).finish();
        assert_eq!(empty.segments.len(), 1, "the meta segment alone");
        assert!(arena.used_bytes() > 0, "it came from the arena");
        {
            let reader = SstReader::from_bytes(empty.to_bytes()).expect("reader");
            assert_eq!(reader.block_count(), 0);
        }
        // `to_bytes` of a one-segment table CLONES the segment rather than
        // copying it, so the arena range is held while a reader over it lives.
        drop(empty);
        assert_eq!(arena.used_bytes(), 0);
    }

    /// An arena whose cap allows nothing hands out nothing, and the builder
    /// falls back to the heap — the table is the same either way.
    #[test]
    fn a_full_arena_leaves_the_table_on_the_heap() {
        let arena = std::sync::Arc::new(autumn_transport::Arena::new(0));
        let built = table(Some(arena.clone()), 1 << 20, 200);
        assert_eq!(arena.mapped_bytes(), 0, "a zero-cap arena maps nothing");
        assert_eq!(built.to_bytes(), table(None, 1 << 20, 200).to_bytes());
    }

    /// A block too large for a whole segment cannot fit the arena buffer taken
    /// for it (arena memory does not grow), so that segment spills to the
    /// heap. The table must still be exact. Red without `Seg::spill`.
    #[test]
    fn a_block_larger_than_a_segment_spills_to_the_heap() {
        let arena = std::sync::Arc::new(autumn_transport::Arena::new(256 << 20));
        // 64 KiB values with 8 KiB segments: every block is larger than the
        // segment it starts, so every segment is written past its buffer.
        let spilled = table(Some(arena), 8 << 10, 64 << 10);
        assert_eq!(spilled.to_bytes(), table(None, 8 << 10, 64 << 10).to_bytes());
        let reader = SstReader::from_bytes(spilled.to_bytes()).expect("reader");
        assert_eq!(reader.block_count(), spilled.segments.len() - 1, "one block per segment");
    }
}
