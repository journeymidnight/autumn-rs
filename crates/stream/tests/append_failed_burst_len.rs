//! A burst whose write failed must not leave its reservation behind: the
//! next append, sent with the commit the failed one would have ended at,
//! would otherwise be written past the hole, fsynced and acknowledged, and
//! the replica would report a committed length covering bytes it never
//! wrote.
//!
//! The failure is the kernel's own: `RLIMIT_FSIZE` makes a write past the
//! limit fail (EFBIG, SIGXFSZ ignored). The limit is process-wide, so this
//! file holds this one test.

mod test_helpers;

use autumn_stream::extent_rpc::{CODE_OK, CODE_PRECONDITION};
use test_helpers::{pick_addr, start_node, TestConn};

fn set_file_size_limit(bytes: u64) {
    let lim = libc::rlimit { rlim_cur: bytes, rlim_max: libc::RLIM_INFINITY };
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &lim) }, 0);
}

#[compio::test]
async fn an_append_after_a_failed_burst_does_not_land_past_the_hole() {
    unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
    let dir = tempfile::tempdir().unwrap();
    let addr = pick_addr();
    let _node = start_node(dir.path(), addr).await;
    let conn = TestConn::new(addr);
    let eid = 7101u64;
    assert_eq!(conn.alloc_extent(eid).await.code, CODE_OK);
    assert_eq!(conn.append(eid, 1, 0, 30, vec![1u8; 4096]).await.code, CODE_OK);

    set_file_size_limit(8192);
    let failed = conn.try_append(eid, 1, 4096, 30, vec![2u8; 8192]).await;
    set_file_size_limit(libc::RLIM_INFINITY);
    assert!(failed.is_err(), "the write past the limit was not refused as a failure");

    // The pipelined next append: its commit is where the failed one ends.
    let next = conn.try_append(eid, 1, 4096 + 8192, 30, vec![3u8; 4096]).await;
    // Refused by the commit check alone: this replica's length is short of it.
    let next = next.expect("the append was answered");
    assert_eq!(
        next.code, CODE_PRECONDITION,
        "an append past the failed burst's hole was answered {} at {}..{}",
        next.code, next.offset, next.end
    );
    let len = conn.commit_length(eid, 30).await.length;
    assert_eq!(len, 4096, "the committed length covers bytes never written");
}
