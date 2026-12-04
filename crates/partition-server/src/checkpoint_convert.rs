//! The partition half of `autumn-convert checkpoint`: a stopped partition's
//! checkpoint from 0.4.x's form to this release's
//! (`autumn_rpc::checkpoint_record`). The envelope goes from `ACK1` to `ACK2`
//! and the record gains the lease table, empty: 0.4.x issued no leases from
//! partitions. This module holds the old form; the server refuses an `ACK1`
//! record. Conversions start only from the last release: a record written
//! before 0.4.0 converts with 0.4.x's tool first. Delete this module with that
//! subcommand.
//!
//! Per partition: take the owner lock (fencing any PS still holding it, as an
//! open does), fence and seal the meta tail, append the record in the new
//! form, read it back from its extent, then cut the meta stream before it.
//!
//! An old record is read the way the server reads its own
//! (`crate::read_last_record` with the old form): its CRC checked, and the copy
//! that reads furthest taken when copies differ. Which old record is the
//! checkpoint is what its kind says, as recovery would choose: a normal last
//! record supersedes everything before it; one freeze record last is a split
//! child's or an aborted freeze's; several are a merge's sources whose
//! survivor has not opened since, which one record cannot carry: refused,
//! open it once on 0.4.x (that open publishes one record).
//!
//! The tool cuts only behind a record it has written and read back. An extent
//! holding bytes that are a record in neither form is refused and left as it
//! is: a damaged record may be the partition's only checkpoint.
//!
//! A rerun finds the new record last (a run stopped before its cut) and makes
//! only the cut.

use std::rc::Rc;

use anyhow::{bail, Context, Result};
use rkyv::{Archive, Deserialize, Serialize};

use autumn_rpc::checkpoint_record as rec;
use autumn_rpc::partition_rpc::{rkyv_decode, rkyv_encode, SstLocation, TableLocations, CHECKPOINT_KIND_FREEZE, CHECKPOINT_KIND_NORMAL};
use autumn_stream::{ConnPool, StreamClient};

/// 0.4.x's `SstLocation`, field for field.
#[derive(Archive, Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct SstLocationV1 {
    pub extent_id: u64,
    pub offset: u64,
    pub len: u64,
}

/// 0.4.x's `TableLocations`, field for field.
#[derive(Archive, Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct TableLocationsV1 {
    pub locs: Vec<SstLocationV1>,
    pub vp_extent_id: u64,
    pub vp_offset: u64,
    pub kind: u32,
    pub fence_floors: Vec<(u64, u64)>,
}

impl TableLocationsV1 {
    /// The fence floors go: writes are checked against leases now, and the
    /// lease table starts empty.
    fn into_current(self) -> TableLocations {
        TableLocations {
            locs: self.locs.into_iter().map(|l| SstLocation { extent_id: l.extent_id, offset: l.offset, len: l.len }).collect(),
            vp_extent_id: self.vp_extent_id,
            vp_offset: self.vp_offset,
            kind: self.kind,
            leases: Default::default(),
        }
    }

    fn of(t: &TableLocations) -> TableLocationsV1 {
        TableLocationsV1 {
            locs: t.locs.iter().map(|l| SstLocationV1 { extent_id: l.extent_id, offset: l.offset, len: l.len }).collect(),
            vp_extent_id: t.vp_extent_id,
            vp_offset: t.vp_offset,
            kind: t.kind,
            fence_floors: Vec::new(),
        }
    }
}

fn decode_v1(payload: &[u8]) -> Result<TableLocationsV1, String> {
    rkyv_decode::<TableLocationsV1>(payload)
        .map_err(|e| format!("a 0.4.x checkpoint record ({} bytes) passes its CRC and does not decode: {e}", payload.len()))
}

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
    /// 0.4.x's `ACK1`.
    Old,
    Current,
}

/// The last record of meta extent `eid` in either form, if it holds one.
async fn read_extent(sc: &StreamClient, eid: u64) -> Result<Option<(Form, TableLocations)>> {
    let current = match crate::read_last_record(sc, eid, rec::CURRENT, rec::decode_payload).await {
        Ok(found) => return Ok(found.map(|t| (Form::Current, t))),
        Err(e) => e,
    };
    match crate::read_last_record(sc, eid, rec::ACK1, decode_v1).await {
        Ok(Some(old)) => Ok(Some((Form::Old, old.into_current()))),
        Ok(None) => bail!("meta extent {eid}: no record of 0.4.x's form, and as this release's: {current:#}"),
        Err(old) => bail!(
            "meta extent {eid} holds bytes that are a checkpoint record in neither form, and is left \
             as it is (a damaged record may be the partition's only checkpoint; it needs a replica \
             that still holds the record). As this release's: {current:#}. As 0.4.x's: {old:#}"
        ),
    }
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
    (a.vp_extent_id, a.vp_offset, a.kind, &a.leases) == (b.vp_extent_id, b.vp_offset, b.kind, &b.leases)
        && a.locs.iter().map(|l| (l.extent_id, l.offset, l.len)).eq(b.locs.iter().map(|l| (l.extent_id, l.offset, l.len)))
}

/// The record a partition whose last record is in the old form opens from.
fn checkpoint_of(records: &[(u64, Form, TableLocations)]) -> Result<TableLocations> {
    let (_, _, last) = records.last().expect("non-empty");
    let listed = || records.iter().map(|(e, _, r)| (*e, r.kind, (r.vp_extent_id, r.vp_offset), r.locs.len())).collect::<Vec<_>>();
    match last.kind {
        CHECKPOINT_KIND_NORMAL => Ok(last.clone()),
        CHECKPOINT_KIND_FREEZE => {
            let run = records.iter().rev().take_while(|(_, _, r)| r.kind == CHECKPOINT_KIND_FREEZE).count();
            if run > 1 {
                bail!(
                    "{run} freeze records, (meta extent, kind, cursor, tables): {:?}; a merge whose \
                     survivor has not opened since. Open it once on 0.4.x (that open publishes one \
                     record), stop it, rerun",
                    listed()
                );
            }
            Ok(last.clone())
        }
        0 => bail!("a checkpoint record with no kind, written before 0.3.0: convert it with 0.4.x's `autumn-convert checkpoint` first"),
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
    let new = checkpoint_of(&records)?;
    if dry_run {
        return Ok(Outcome::Converted);
    }
    let r = sc
        .append(meta_stream, &rec::encode(&new))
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

/// The reverse, for tests: the partition's last record appended again in
/// 0.4.x's form with `kind` (to a fresh meta extent: the tail is sealed
/// first), and, with `cut`, the meta stream cut before it — as 0.4.x leaves it.
#[doc(hidden)]
pub async fn downgrade_partition_for_tests(
    manager_endpoint: &str,
    pool: Rc<ConnPool>,
    part_id: u64,
    meta_stream: u64,
    cut: bool,
    kind: u32,
) -> Result<()> {
    let sc = owner_client(manager_endpoint, pool, part_id, meta_stream, 16 << 30, false).await?;
    let records = read_records(&sc, meta_stream).await?;
    let Some((_, _, last)) = records.last() else {
        bail!("no checkpoint to downgrade");
    };
    let old = TableLocationsV1 { kind, ..TableLocationsV1::of(last) };
    let r = sc.append(meta_stream, &rec::encode_payload(rec::ACK1, &rkyv_encode(&old))).await?;
    let info = sc.get_stream_info(meta_stream).await?;
    if cut && info.extent_ids.first() != Some(&r.extent_id) {
        truncate(&sc, meta_stream, r.extent_id).await?;
    }
    Ok(())
}

/// For tests: the first half of a conversion, as a run stopped before its
/// cut leaves it: the record appended in the current form, nothing cut.
#[doc(hidden)]
pub async fn append_converted_for_tests(manager_endpoint: &str, pool: Rc<ConnPool>, part_id: u64, meta_stream: u64) -> Result<()> {
    let sc = owner_client(manager_endpoint, pool, part_id, meta_stream, 16 << 30, false).await?;
    let records = read_records(&sc, meta_stream).await?;
    let new = checkpoint_of(&records)?;
    sc.append(meta_stream, &rec::encode(&new)).await?;
    Ok(())
}

/// For tests: (in 0.4.x's form, kind) of the last record of each meta extent
/// holding one.
#[doc(hidden)]
pub async fn records_for_tests(sc: &StreamClient, meta_stream: u64) -> Result<Vec<(bool, u32)>> {
    Ok(read_records(sc, meta_stream).await?.into_iter().map(|(_, form, t)| (form == Form::Old, t.kind)).collect())
}

/// For tests: the start of a 0.4.x record appended to the meta stream, as a
/// first checkpoint torn before its ack leaves it.
#[doc(hidden)]
pub async fn append_torn_old_record_for_tests(
    manager_endpoint: &str,
    pool: Rc<ConnPool>,
    part_id: u64,
    meta_stream: u64,
) -> Result<()> {
    let sc = owner_client(manager_endpoint, pool, part_id, meta_stream, 16 << 30, false).await?;
    let old = TableLocationsV1 { kind: CHECKPOINT_KIND_NORMAL, vp_extent_id: 1, ..Default::default() };
    let whole = rec::encode_payload(rec::ACK1, &rkyv_encode(&old));
    sc.append(meta_stream, &whole[..whole.len() - 3]).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec_of(eid: u64, kind: u32) -> (u64, Form, TableLocations) {
        (eid, Form::Old, TableLocations { kind, vp_extent_id: eid, ..Default::default() })
    }

    #[test]
    fn the_kind_says_which_old_record_is_the_checkpoint() {
        let (n, f) = (CHECKPOINT_KIND_NORMAL, CHECKPOINT_KIND_FREEZE);
        let pick = |rs: &[(u64, Form, TableLocations)]| checkpoint_of(rs).map(|t| (t.vp_extent_id, t.kind));
        // A normal last record supersedes whatever precedes it.
        assert_eq!(pick(&[rec_of(1, f), rec_of(2, n)]).unwrap(), (2, n));
        // One freeze record after a normal one; several are a merge's sources.
        assert_eq!(pick(&[rec_of(1, n), rec_of(2, f)]).unwrap(), (2, f));
        assert!(pick(&[rec_of(1, f), rec_of(2, f)]).is_err());
        // No kind: written before 0.3.0, not this tool's.
        assert!(pick(&[rec_of(1, 0)]).is_err());
        assert!(pick(&[rec_of(1, 7)]).is_err());
    }

    /// The bytes of a 0.4.x record: a `TableLocations` of 0.4.0's shape (one
    /// table (3, 4, 5), cursor (6, 7), normal, one fence floor (8, 9)) in the
    /// `ACK1` envelope, produced by encoding the frozen copy when it was made
    /// equal to 0.4.0's (same layout and rkyv version). A change to the frozen
    /// shape breaks this, not a 0.4.x cluster's conversion.
    const GOLDEN_0_4: &str = "41434b31500000005000000003000000000000000400000000000000050000000000000008000000000000000900000000000000d8ffffff010000000600000000000000070000000000000001000000d4ffffff0100000000000000c28a1d11";

    #[test]
    fn the_frozen_0_4_shape_reads_0_4_bytes() {
        let bytes: Vec<u8> = (0..GOLDEN_0_4.len()).step_by(2).map(|i| u8::from_str_radix(&GOLDEN_0_4[i..i + 2], 16).unwrap()).collect();
        let payload = rec::last_record_in(rec::ACK1, &bytes).unwrap().payload.unwrap();
        let old = decode_v1(payload).unwrap();
        assert_eq!(
            old,
            TableLocationsV1 {
                locs: vec![SstLocationV1 { extent_id: 3, offset: 4, len: 5 }],
                vp_extent_id: 6,
                vp_offset: 7,
                kind: CHECKPOINT_KIND_NORMAL,
                fence_floors: vec![(8, 9)],
            }
        );
        assert_eq!(rec::encode_payload(rec::ACK1, &rkyv_encode(&old)), bytes);
    }

    /// 0.4.x's record converts field for field, without its fence floors and
    /// with an empty lease table.
    #[test]
    fn a_0_4_record_converts_field_for_field() {
        let old = TableLocationsV1 {
            locs: vec![SstLocationV1 { extent_id: 3, offset: 4, len: 5 }],
            vp_extent_id: 6,
            vp_offset: 7,
            kind: CHECKPOINT_KIND_FREEZE,
            fence_floors: vec![(8, 9)],
        };
        let bytes = rec::encode_payload(rec::ACK1, &rkyv_encode(&old));
        let payload = rec::last_record_in(rec::ACK1, &bytes).unwrap().payload.unwrap();
        let new = decode_v1(payload).unwrap().into_current();
        assert_eq!(new.locs.iter().map(|l| (l.extent_id, l.offset, l.len)).collect::<Vec<_>>(), vec![(3, 4, 5)]);
        assert_eq!((new.vp_extent_id, new.vp_offset, new.kind), (6, 7, CHECKPOINT_KIND_FREEZE));
        assert_eq!(new.leases, Default::default());
        assert_eq!(TableLocationsV1::of(&new), TableLocationsV1 { fence_floors: Vec::new(), ..old });
        // This release refuses it and names the tool.
        let e = rec::last_checkpoint(&bytes).unwrap_err();
        assert!(e.contains("autumn-convert checkpoint"), "{e}");
    }
}
