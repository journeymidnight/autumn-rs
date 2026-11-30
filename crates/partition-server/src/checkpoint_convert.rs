//! The partition half of `autumn-convert checkpoint`: a stopped partition's
//! checkpoint from the form before 0.4.0 — `[len u32][rkyv]`, no CRC, and
//! before 0.3.0 no kind either — to the enveloped record
//! (`autumn_rpc::checkpoint_record`). This module holds the old form; the
//! server reads only the new one. Delete it with that subcommand.
//!
//! Per partition: take the owner lock (fencing any PS still holding it, as an
//! open does), fence and seal the meta tail, append the record in the new
//! form (a kind-0 record becomes a normal one, every other field unchanged),
//! read it back from its extent, then cut the meta stream before it.
//!
//! Which old record is the checkpoint is what its kind says. A normal last
//! record supersedes everything before it. A last freeze record alone is a
//! split child's or an aborted freeze's; several are a merge's sources, whose
//! survivor has not opened since: that open publishes one record, so it is
//! done once on the old release. A kind-0 last record with others beside it
//! is refused unless the operator names the partition (`--keep-newest`: the
//! records are its own, left by a deferred cut, and the newest is converted).
//!
//! The old form has no CRC, and the record converted is the one that gets
//! one. So an old-form extent is read from every replica it has — a replica
//! that is down, dark or short counts as missing — and they must give the
//! same last record. A missing replica is refused until it is back; copies
//! that differ (rot, or an append one replica holds whole and another torn)
//! are refused, and the old release settles it — open the partition there and
//! flush, which writes a new last record on every replica.
//!
//! The tool cuts only behind a record it has written and read back. An extent
//! holding bytes that are a record in neither form is refused and left as it
//! is: the start of a first old-form checkpoint torn before its ack looks the
//! same as a current-form extent whose head is damaged, and that one may be
//! the partition's only checkpoint.
//!
//! A rerun finds the new record last (a run stopped before its cut) and makes
//! only the cut.

use std::rc::Rc;

use anyhow::{anyhow, bail, Context, Result};

use autumn_rpc::checkpoint_record;
use autumn_rpc::partition_rpc::{rkyv_decode, rkyv_encode, TableLocations, CHECKPOINT_KIND_FREEZE, CHECKPOINT_KIND_NORMAL};
use autumn_stream::{ConnPool, StreamClient};

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    /// No checkpoint yet: nothing to convert.
    Empty,
    /// The checkpoint is in the current form.
    Already,
    /// Appended the record in the current form (`dry_run`: would append).
    Converted,
    /// A stopped run's record is last; cut the old records before it
    /// (`dry_run`: would cut). The server refuses the partition until then.
    Cut,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Form {
    /// `[len u32][rkyv]`.
    Old,
    Current,
}

/// A record in the old form.
fn encode_old(t: &TableLocations) -> Vec<u8> {
    let payload = rkyv_encode(t);
    let mut rec = Vec::with_capacity(4 + payload.len());
    rec.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    rec.extend_from_slice(&payload);
    rec
}

/// The last complete old-form record of a meta extent, as the releases that
/// wrote it read it: a length running past the end is a torn append.
fn old_last(data: &[u8]) -> Result<Option<TableLocations>> {
    let mut last = None;
    let mut buf = data;
    while buf.len() >= 4 {
        let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
        let Some(payload) = buf.get(4..4 + len) else {
            break;
        };
        last = Some(payload);
        buf = &buf[4 + len..];
    }
    last.map(|p| rkyv_decode::<TableLocations>(p).map_err(|e| anyhow!("the last old-form record ({} bytes) does not decode: {e}", p.len())))
        .transpose()
}

/// What the copies of a meta extent hold.
#[derive(Debug)]
enum Held {
    /// Nothing the server reads as a record (empty, or a current-form append
    /// torn before its ack).
    Nothing,
    /// Current-form records: the server's reader decides.
    Current,
    /// The old-form record every copy agrees on.
    Old(TableLocations),
}

/// The record every copy of an old-form extent agrees on.
fn agreed(answers: Vec<Result<Option<TableLocations>>>) -> Result<Option<TableLocations>> {
    let mut answers = answers.into_iter();
    let first = answers.next().context("no copy")??;
    for other in answers {
        let other = other?;
        let equal = match (&first, &other) {
            (None, None) => true,
            (Some(a), Some(b)) => same(a, b),
            _ => false,
        };
        if !equal {
            bail!(
                "the copies give different last records (cursors {:?} and {:?})",
                first.as_ref().map(|t| (t.vp_extent_id, t.vp_offset)),
                other.as_ref().map(|t| (t.vp_extent_id, t.vp_offset))
            );
        }
    }
    Ok(first)
}

/// For bytes the old release wrote. Never for a damaged current-form record:
/// the old release reads its head as a torn append, opens with no tables and
/// publishes that.
const OLD_RELEASE_REMEDY: &str = "open the partition once on the old release and flush it (the new \
    last record is written to every replica), stop it, rerun";
const IF_THIS_RELEASE: &str = "If this release wrote it, it is damaged and needs a replica that still \
    holds the record";

/// What a non-empty meta extent holds, from its full copies; `missing` of its
/// replicas gave none.
fn classify(copies: &[&[u8]], missing: usize) -> Result<Held> {
    // What the server's reader makes of a copy: `Some(true)` a record,
    // `Some(false)` nothing (empty or a torn append), `None` it refuses.
    let server_reads = |c: &[u8]| checkpoint_record::last_record(c).ok().map(|r| r.payload.is_some());
    // Current form: the server reads a record there, or it starts as one.
    if copies.iter().any(|c| c.starts_with(&checkpoint_record::MAGIC) || server_reads(c) == Some(true)) {
        return Ok(Held::Current);
    }
    if !copies.is_empty() && copies.iter().all(|c| server_reads(c).is_some()) {
        return Ok(Held::Nothing);
    }
    // Old form: no CRC, so every replica has to say the same.
    if missing > 0 || copies.is_empty() {
        bail!(
            "{} of its {} replicas gave a full copy, and none is in the current form. The old form \
             has no CRC, so every replica is compared: bring the others back, or wait until the \
             manager has caught them up, and rerun",
            copies.len(),
            copies.len() + missing
        );
    }
    let old = agreed(copies.iter().map(|c| old_last(c)).collect()).with_context(|| {
        format!(
            "read as the old form (no CRC), its copies do not give one last record. If the old \
             release wrote it: {OLD_RELEASE_REMEDY}. {IF_THIS_RELEASE}"
        )
    })?;
    match old {
        Some(t) => Ok(Held::Old(t)),
        None => bail!(
            "it holds bytes that are a checkpoint record in neither form, and is left as it is. If \
             the old release wrote it (a first checkpoint torn before its ack): {OLD_RELEASE_REMEDY}. \
             {IF_THIS_RELEASE}"
        ),
    }
}

/// The last record of meta extent `eid` in either form, if it holds one.
async fn read_extent(sc: &StreamClient, eid: u64) -> Result<Option<(Form, TableLocations)>> {
    let (_, end) = sc.read_committed_bytes_from_extent(eid, 0, 0).await?;
    if end == 0 {
        return Ok(None);
    }
    let found = sc.read_range_copies(eid, 0, end).await?;
    // Every member, not only the ones in service: this run's own seal leaves
    // a replica that was down dark, and a dark replica is not read.
    let ex = sc.get_extent_info(eid).await?;
    let members = if ex.ec_converted { found.asked } else { ex.replicates.len() + ex.parity.len() };
    let copies: Vec<&[u8]> = found.copies.iter().map(|c| &c.bytes[..]).collect();
    let held = classify(&copies, members.saturating_sub(copies.len()))
        .with_context(|| format!("meta extent {eid} ({end} bytes; short copies: {:?})", found.short))?;
    Ok(match held {
        Held::Nothing => None,
        Held::Current => crate::read_last_checkpoint(sc, eid).await?.map(|t| (Form::Current, t)),
        Held::Old(t) => Some((Form::Old, t)),
    })
}

/// The last record of each meta extent holding one, with that extent, in
/// stream order.
async fn read_records(sc: &StreamClient, meta_stream: u64) -> Result<Vec<(u64, Form, TableLocations)>> {
    let info = sc.get_stream_info(meta_stream).await?;
    let mut out = Vec::new();
    for &eid in &info.extent_ids {
        if let Some((form, t)) = read_extent(sc, eid).await? {
            out.push((eid, form, t));
        }
    }
    Ok(out)
}

fn same(a: &TableLocations, b: &TableLocations) -> bool {
    (a.vp_extent_id, a.vp_offset, a.kind, &a.fence_floors) == (b.vp_extent_id, b.vp_offset, b.kind, &b.fence_floors)
        && a.locs.iter().map(|l| (l.extent_id, l.offset, l.len)).eq(b.locs.iter().map(|l| (l.extent_id, l.offset, l.len)))
}

/// The record a partition whose last record is in the old form opens from,
/// with its kind set.
fn checkpoint_of(records: &[(u64, Form, TableLocations)], part_id: u64, keep_newest: bool) -> Result<TableLocations> {
    let (_, _, last) = records.last().expect("non-empty");
    let listed = || records.iter().map(|(e, _, r)| (*e, r.kind, (r.vp_extent_id, r.vp_offset), r.locs.len())).collect::<Vec<_>>();
    match last.kind {
        CHECKPOINT_KIND_NORMAL => Ok(last.clone()),
        CHECKPOINT_KIND_FREEZE => {
            let run = records.iter().rev().take_while(|(_, _, r)| r.kind == CHECKPOINT_KIND_FREEZE).count();
            if run > 1 {
                bail!(
                    "{run} freeze records, (meta extent, kind, cursor, tables): {:?}; a merge whose \
                     survivor has not opened since. Open it once on the old release (that open \
                     publishes one record), stop it, rerun",
                    listed()
                );
            }
            if records.iter().any(|(_, _, r)| r.kind == 0) {
                bail!("a freeze record after a record with no kind, (meta extent, kind, cursor, tables): {:?}", listed());
            }
            Ok(last.clone())
        }
        0 => {
            if records.len() > 1 && !keep_newest {
                bail!(
                    "{} checkpoint records, (meta extent, kind, cursor, tables): {:?}; the last has no \
                     kind (written before 0.3.0), so nothing says which supersedes which. A merge's \
                     sources (the survivor has not opened since the merge): open it once on the old \
                     release, stop it, rerun. Records of this partition alone (a deferred cut; the \
                     old release would load both): rerun with --keep-newest {part_id}",
                    records.len(),
                    listed()
                );
            }
            Ok(TableLocations { kind: CHECKPOINT_KIND_NORMAL, ..last.clone() })
        }
        k => bail!("a checkpoint record of kind {k}, which no release wrote"),
    }
}

/// Truncate, retried while the manager answers a transient conflict: split
/// siblings share meta extents, and converted side by side their cuts race on
/// those extents' `refs`.
async fn truncate(sc: &StreamClient, stream_id: u64, extent_id: u64) -> Result<()> {
    let mut attempt = 0;
    loop {
        match sc.truncate(stream_id, extent_id).await {
            Ok(_) => return Ok(()),
            Err(e) if attempt < 20 && crate::manager_says_retry_later(&e) => {
                attempt += 1;
                compio::time::sleep(std::time::Duration::from_millis(100 * attempt)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

async fn owner_client(
    manager_endpoint: &str,
    pool: Rc<ConnPool>,
    part_id: u64,
    meta_stream: u64,
    max_extent_size: u64,
    dry_run: bool,
) -> Result<Rc<StreamClient>> {
    let owner_key = format!("partition/{part_id}");
    if dry_run {
        // Reads only: no owner lock, nothing fenced.
        return StreamClient::new_with_owner_epoch(manager_endpoint, owner_key, 0, max_extent_size, pool).await;
    }
    let sc = StreamClient::connect(manager_endpoint, owner_key, max_extent_size, pool)
        .await
        .context("owner lock")?;
    sc.fence_tail(meta_stream, sc.owner_epoch())
        .await
        .with_context(|| format!("fence meta stream {meta_stream}"))?;
    sc.seal_tail(meta_stream)
        .await
        .with_context(|| format!("seal meta stream {meta_stream}"))?;
    Ok(sc)
}

/// Convert one partition's checkpoint. Every PS must be stopped: one that
/// reopens the partition takes its owner lock and fences this run.
pub async fn convert_partition(
    manager_endpoint: &str,
    pool: Rc<ConnPool>,
    part_id: u64,
    meta_stream: u64,
    max_extent_size: u64,
    dry_run: bool,
    // The operator's word that several kind-0 records are this partition's own.
    keep_newest: bool,
) -> Result<Outcome> {
    let sc = owner_client(manager_endpoint, pool, part_id, meta_stream, max_extent_size, dry_run).await?;
    let records = read_records(&sc, meta_stream).await.context("read checkpoint")?;
    let Some((last_eid, last_form, _)) = records.last() else {
        return Ok(Outcome::Empty);
    };
    if *last_form == Form::Current {
        // A stopped run's record: only the cut of the old records before it
        // may be left.
        if records.iter().any(|(_, form, _)| *form == Form::Old) {
            if !dry_run {
                truncate(&sc, meta_stream, *last_eid)
                    .await
                    .context("truncate meta stream (rerun to finish)")?;
            }
            return Ok(Outcome::Cut);
        }
        return Ok(Outcome::Already);
    }
    let new = checkpoint_of(&records, part_id, keep_newest)?;
    if dry_run {
        return Ok(Outcome::Converted);
    }
    let r = sc
        .append(meta_stream, &checkpoint_record::encode(&new))
        .await
        .context("publish checkpoint")?;
    // Read it back from its extent, the way recovery will, before cutting.
    let back = crate::read_last_checkpoint(&sc, r.extent_id)
        .await
        .context("re-read checkpoint")?
        .context("re-read checkpoint: no complete record")?;
    if !same(&back, &new) {
        bail!("meta extent {} does not read back as the record just published; nothing was cut", r.extent_id);
    }
    let info = sc.get_stream_info(meta_stream).await?;
    if info.extent_ids.first() != Some(&r.extent_id) {
        truncate(&sc, meta_stream, r.extent_id)
            .await
            .context("truncate meta stream (rerun to finish)")?;
    }
    Ok(Outcome::Converted)
}

/// The reverse, for tests: the partition's last record appended again in the
/// old form (to a fresh meta extent: the tail is sealed first), with no kind
/// unless `keep_kind`, and, with `cut`, the meta stream cut before it — as the
/// release that wrote that form leaves it.
#[doc(hidden)]
pub async fn downgrade_partition_for_tests(
    manager_endpoint: &str,
    pool: Rc<ConnPool>,
    part_id: u64,
    meta_stream: u64,
    cut: bool,
    keep_kind: bool,
) -> Result<()> {
    let sc = owner_client(manager_endpoint, pool, part_id, meta_stream, 16 << 30, false).await?;
    let records = read_records(&sc, meta_stream).await?;
    let Some((_, _, last)) = records.last() else {
        bail!("no checkpoint to downgrade");
    };
    let old = TableLocations {
        kind: if keep_kind { last.kind } else { 0 },
        ..last.clone()
    };
    let r = sc.append(meta_stream, &encode_old(&old)).await?;
    let info = sc.get_stream_info(meta_stream).await?;
    if cut && info.extent_ids.first() != Some(&r.extent_id) {
        truncate(&sc, meta_stream, r.extent_id).await?;
    }
    Ok(())
}

/// For tests: (in the old form, kind) of the last record of each meta extent
/// holding one.
#[doc(hidden)]
pub async fn records_for_tests(sc: &StreamClient, meta_stream: u64) -> Result<Vec<(bool, u32)>> {
    Ok(read_records(sc, meta_stream).await?.into_iter().map(|(_, form, t)| (form == Form::Old, t.kind)).collect())
}

/// For tests: the start of an old-form record appended to the meta stream, as
/// a first checkpoint torn before its ack leaves it.
#[doc(hidden)]
pub async fn append_torn_old_record_for_tests(
    manager_endpoint: &str,
    pool: Rc<ConnPool>,
    part_id: u64,
    meta_stream: u64,
) -> Result<()> {
    let sc = owner_client(manager_endpoint, pool, part_id, meta_stream, 16 << 30, false).await?;
    let whole = encode_old(&TableLocations { kind: CHECKPOINT_KIND_NORMAL, vp_extent_id: 1, ..Default::default() });
    sc.append(meta_stream, &whole[..whole.len() - 3]).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(eid: u64, kind: u32) -> (u64, Form, TableLocations) {
        (eid, Form::Old, TableLocations { kind, vp_extent_id: eid, ..Default::default() })
    }

    #[test]
    fn the_kind_says_which_old_record_is_the_checkpoint() {
        let (n, f) = (CHECKPOINT_KIND_NORMAL, CHECKPOINT_KIND_FREEZE);
        let pick = |rs: &[(u64, Form, TableLocations)], keep| checkpoint_of(rs, 9, keep).map(|t| (t.vp_extent_id, t.kind));
        // A normal last record supersedes whatever precedes it.
        assert_eq!(pick(&[rec(1, 0), rec(2, n)], false).unwrap(), (2, n));
        assert_eq!(pick(&[rec(1, f), rec(2, n)], false).unwrap(), (2, n));
        // One freeze record after a normal one; several are a merge's sources.
        assert_eq!(pick(&[rec(1, n), rec(2, f)], false).unwrap(), (2, f));
        assert!(pick(&[rec(1, f), rec(2, f)], false).is_err());
        assert!(pick(&[rec(1, 0), rec(2, f)], false).is_err());
        // No kind: alone it becomes normal; beside others only on the operator's word.
        assert_eq!(pick(&[rec(1, 0)], false).unwrap(), (1, n));
        assert!(pick(&[rec(1, 0), rec(2, 0)], false).is_err());
        assert_eq!(pick(&[rec(1, 0), rec(2, 0)], true).unwrap(), (2, n));
        assert!(pick(&[rec(1, 7)], false).is_err());
    }

    fn t(vp: u64) -> TableLocations {
        TableLocations { kind: CHECKPOINT_KIND_NORMAL, vp_extent_id: vp, ..Default::default() }
    }

    fn old_vp(copies: &[&[u8]], missing: usize) -> Result<Option<u64>> {
        classify(copies, missing).map(|h| match h {
            Held::Old(t) => Some(t.vp_extent_id),
            other => panic!("not old form: {other:?}"),
        })
    }

    /// An old-form record has no CRC: only every replica agreeing vouches for it.
    #[test]
    fn old_form_copies_must_all_answer_and_give_the_same_last_record() {
        let two = [encode_old(&t(1)), encode_old(&t(2))].concat();
        assert_eq!(old_vp(&[&two], 0).unwrap(), Some(2));
        assert_eq!(old_vp(&[&two, &two, &two], 0).unwrap(), Some(2));
        // One copy's last length flipped upward: it reads as torn there, and
        // answers the record before.
        let mut stale = two.clone();
        stale[encode_old(&t(1)).len() + 3] ^= 0x40;
        assert_eq!(old_vp(&[&stale], 0).unwrap(), Some(1), "non-vacuity: alone it is believed");
        assert!(old_vp(&[&two, &stale, &two], 0).is_err());
        assert!(old_vp(&[&stale, &two], 0).is_err());
        // The same copy with the others unreachable or short is not "alone".
        assert!(old_vp(&[&stale], 2).is_err());
        assert!(old_vp(&[&two, &two], 1).is_err());
        assert!(old_vp(&[], 3).is_err());
        // A copy whose last record does not decode.
        let mut rotted = two.clone();
        let n = rotted.len();
        for b in &mut rotted[n - 20..] {
            *b ^= 0xA5;
        }
        assert!(old_vp(&[&two, &rotted], 0).is_err());
    }

    /// Bytes that are a record in neither form are refused, never cut: a
    /// first old-form checkpoint torn before its ack and a current-form
    /// extent with a damaged head look the same, and the second may be the
    /// partition's only checkpoint.
    #[test]
    fn bytes_that_are_no_record_in_either_form_are_refused() {
        let torn_old = &encode_old(&t(1))[..10];
        let e = classify(&[torn_old, torn_old], 0).unwrap_err();
        assert!(format!("{e:#}").contains("neither form"), "{e:#}");

        // The partition's only checkpoint, current form, its magic and its
        // CRC damaged on the only copy.
        let mut damaged = checkpoint_record::encode(&t(7));
        damaged[0] ^= 0x01;
        let n = damaged.len();
        damaged[n - 1] ^= 0x01;
        assert!(old_last(&damaged).unwrap().is_none(), "non-vacuity: as old form it reads as a torn first append");
        let e = classify(&[&damaged], 0).unwrap_err();
        assert!(format!("{e:#}").contains("neither form"), "{e:#}");
        // The same with the other replicas unreachable.
        assert!(classify(&[&damaged], 2).is_err());
    }

    #[test]
    fn a_current_form_extent_is_left_to_the_servers_reader() {
        let rec = checkpoint_record::encode(&t(5));
        assert!(matches!(classify(&[&rec], 0), Ok(Held::Current)));
        // Damaged past its magic: still current form (the reader refuses it).
        let mut bad = rec.clone();
        bad[20] ^= 0x01;
        assert!(matches!(classify(&[&bad], 0), Ok(Held::Current)));
        // Its magic damaged on every copy and the CRC still vouching for it.
        let mut no_magic = rec.clone();
        no_magic[1] ^= 0x01;
        assert!(matches!(classify(&[&no_magic, &no_magic], 0), Ok(Held::Current)));
        // Only a current-form append torn before its ack: the server reads
        // no record there, and neither does this.
        assert!(matches!(classify(&[&rec[..9]], 0), Ok(Held::Current)));
        assert!(matches!(classify(&[&rec[..2]], 0), Ok(Held::Nothing)));
        // One good copy is enough to say the form, whatever answered.
        assert!(matches!(classify(&[&rec], 2), Ok(Held::Current)));
    }
}
