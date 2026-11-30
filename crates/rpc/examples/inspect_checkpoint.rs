use autumn_rpc::checkpoint_record::{decode_one, DecodeOne};
use autumn_rpc::partition_rpc::{rkyv_decode, TableLocations};
use std::collections::BTreeMap;

/// Print every record of a meta extent's `.dat` file, then the last one.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args().nth(1).ok_or("missing path")?;
    let data = std::fs::read(path)?;
    let mut offset = 0usize;
    let mut count = 0usize;
    let mut last = None;
    while offset < data.len() {
        match decode_one(&data[offset..]) {
            DecodeOne::Ok { payload, total, repaired } => {
                let record: TableLocations = rkyv_decode(payload)?;
                count += 1;
                let mut ids: Vec<u64> = record.locs.iter().map(|loc| loc.extent_id).collect();
                ids.sort_unstable();
                ids.dedup();
                println!(
                    "record={count} offset={offset} vp={}:{} locs={} extents={ids:?}{}",
                    record.vp_extent_id,
                    record.vp_offset,
                    record.locs.len(),
                    if repaired { " (magic or one length damaged)" } else { "" }
                );
                last = Some(record);
                offset += total;
            }
            DecodeOne::Torn => {
                println!("torn append at {offset}");
                break;
            }
            DecodeOne::Damaged { reason, span } => {
                eprintln!("damaged record at {offset}: {reason}");
                match span {
                    Some(n) => offset += n,
                    None => break,
                }
            }
        }
    }
    println!("records={count} bytes={offset}/{}", data.len());
    let record = last.ok_or("no checkpoint")?;
    println!(
        "vp={}:{} kind={} locs={}",
        record.vp_extent_id,
        record.vp_offset,
        record.kind,
        record.locs.len()
    );
    let mut by_extent = BTreeMap::<u64, Vec<(u64, u64)>>::new();
    for loc in record.locs {
        by_extent
            .entry(loc.extent_id)
            .or_default()
            .push((loc.offset, loc.len));
    }
    for (extent_id, locs) in by_extent {
        println!("extent={extent_id} locs={locs:?}");
    }
    Ok(())
}
