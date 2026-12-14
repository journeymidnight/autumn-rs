//! The kernel's readahead window for this mount (`--readahead-kb`).
//!
//! The window is the bdi's `read_ahead_kb`, and the kernel resets it to its own
//! default (128 KiB) on every mount. INIT cannot raise it — the kernel takes
//! the min of its default and what the daemon asks — so the only way up is
//! sysfs, and only the daemon knows which bdi is its own.
//!
//! Timing: the kernel sets the bdi's `ra_pages` while it processes the INIT
//! reply, so anything written before that is overwritten (which is why
//! docs/ops.md used to tell the operator to `stat` the mount point first). The
//! first request that is not INIT is proof the reply has been processed, so the
//! write happens there, once (`ops.rs::submit`).
//!
//! Best effort, always: every failure is one WARN and the mount serves on. A
//! removed `--readahead-kb` once opened sysfs inside INIT and failed the mount
//! when it could not — in a non-privileged container, where `/sys` is read
//! only, that made the whole mount unusable (every operation ECONNREFUSED).
//! The lesson was "never make the mount depend on sysfs", not "never write it".
//!
//! No control loop: the best window is sharp and not monotonic (measured on a
//! 1930 MiB shard at 1 ms one way: 4 MiB is the best single-core window at
//! 823 MiB/s and collapses to 124-188 on nine cores, where the daemon's READs
//! fragment to ~36 KiB), the inflection sits between one core and several, and
//! the only signal a controller could read — throughput — is polluted by JIT
//! compilation, other tenants' I/O and the page cache. A one-shot write is also
//! testable, where "it converged on someone else's node" is not.

use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

/// Where the bdi attributes live. Every `/sys/class/bdi/<id>` is a symlink into
/// this directory, so the `class` path cannot work where this one does not — a
/// container that bind-mounts only `class` gets dangling links and needs this
/// one instead, which is what the missing-directory warning says.
const BDI_DIR: &str = "/sys/devices/virtual/bdi";

/// Why the window was not set. Three causes, told apart because each needs a
/// different fix: mount the bdi directory into the container, find out why the
/// number is missing, or give the daemon a writable `/sys`.
#[derive(Debug)]
enum NotSet {
    /// No bdi directory at all — a container that mounted none of them.
    NoBdiDir,
    /// The directories are there, this mount's number is not under them.
    NoSuchBdi,
    /// The file is there and the write failed.
    NotWritable(io::Error),
}

/// This mount's `read_ahead_kb`, remembered by `set_window` so the window can be
/// reported later. Set even when the write failed: a read-only `/sys` stops the
/// write and not the read.
static WINDOW_FILE: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();

/// The window the kernel has for this mount NOW, or `None` while the daemon
/// cannot read it (before the first request after INIT, or no bdi directory).
///
/// Read every time: what the daemon wrote at mount time is not evidence of what
/// is in force now — an operator, a sidecar or a DaemonSet writes the same file.
pub fn current_kb() -> Option<u64> {
    read_kb(WINDOW_FILE.get()?)
}

/// The window for a log line: the number, or `unknown` — never the value the
/// daemon asked for, which is what the line is there to be compared against.
pub fn current_display() -> String {
    current_kb().map_or_else(|| "unknown".to_string(), |kb| kb.to_string())
}

/// Report the window ten seconds in and every ten minutes after, so a mount's
/// current value is in any recent slice of its log rather than only in the line
/// it printed at mount time. Detached, like the prefetch sweeper: it ends with
/// the runtime.
///
/// Not an xattr on the mount (the obvious query channel): implementing
/// `getxattr` would un-cache the kernel's `no_getxattr`, after which the write
/// path's `security.capability` lookup becomes a request per write — the chain
/// this crate spent the most effort shortening. Not verified against the kernel
/// source, which is why it is a reason not to try it rather than a measurement.
/// A log line costs no request either way.
pub fn spawn_reporter() {
    compio::runtime::spawn(async {
        // The first report comes early, so a pod that lives minutes still says
        // what its window is, and the line is testable; then it is a slow
        // heartbeat.
        let mut next = std::time::Duration::from_secs(10);
        loop {
            compio::time::sleep(next).await;
            next = std::time::Duration::from_secs(600);
            // Printed even with no bdi resolved (no request since INIT, or this
            // mount is not in mountinfo): a line saying `unresolved`/`unknown`
            // is what makes "no line at all" mean an old build or a dead
            // daemon, which is the other half of how a pod ends up at 128 KiB.
            tracing::info!(
                path = %WINDOW_FILE.get().map_or_else(|| "unresolved".to_string(), |f| f.display().to_string()),
                requested_kb = crate::params().readahead_kb.get(),
                effective_kb = %current_display(),
                "readahead: kernel window for this mount"
            );
        }
    })
    .detach();
}

/// Set this mount's readahead window, or say why not. Called once, from the
/// first request after INIT.
pub fn set_window(mountpoint: &Path) {
    let kb = crate::params().readahead_kb.get();
    // `0` leaves the window to the kernel and the operator. The bdi is still
    // resolved and remembered — reporting the window is not setting it — and
    // every failure below stays silent, because nothing was asked for.
    let quiet = kb == 0;
    // Read as bytes: one mount elsewhere in the namespace whose path is not
    // UTF-8 would otherwise take the whole file down with it, and a lossy
    // conversion costs only the line it happens on.
    let mountinfo = match std::fs::read("/proc/self/mountinfo") {
        Ok(b) => String::from_utf8_lossy(&b).into_owned(),
        Err(e) => {
            if !quiet {
                tracing::warn!(error = %e, "readahead: cannot read /proc/self/mountinfo; the window stays at the kernel default");
            }
            return;
        }
    };
    let Some(id) = bdi_id(&mountinfo, mountpoint) else {
        if !quiet {
            tracing::warn!(
                mountpoint = %mountpoint.display(),
                "readahead: this mount is not in /proc/self/mountinfo; the window stays at the kernel default"
            );
        }
        return;
    };
    if WINDOW_FILE.set(Path::new(BDI_DIR).join(&id).join("read_ahead_kb")).is_err() {
        tracing::warn!("readahead: the bdi file is already remembered");
    }
    if quiet {
        return;
    }
    match apply(Path::new(BDI_DIR), &id, kb) {
        Ok((path, effective)) => {
            // Say "unknown" rather than echo the request: reading back what the
            // kernel kept is the whole point of the line.
            let effective = effective.map_or_else(|| "unknown".to_string(), |kb| kb.to_string());
            tracing::info!(
                path = %path.display(), requested_kb = kb, effective_kb = %effective,
                "readahead: kernel window set for this mount"
            );
        }
        Err(NotSet::NoBdiDir) => tracing::warn!(
            bdi = %id, dir = BDI_DIR,
            "readahead: the bdi directory is not mounted (a container needs /sys/devices/virtual/bdi); the window stays at the kernel default"
        ),
        Err(NotSet::NoSuchBdi) => tracing::warn!(
            bdi = %id, dir = BDI_DIR,
            "readahead: this mount's bdi number is not under the bdi directory; the window stays at the kernel default"
        ),
        Err(NotSet::NotWritable(e)) => tracing::warn!(
            bdi = %id, error = %e, requested_kb = kb,
            "readahead: the bdi window is not writable (a container's /sys is read-only unless privileged); the window stays at the kernel default"
        ),
    }
}

/// Write `kb` to `<dir>/<id>/read_ahead_kb`, and read back what the kernel kept
/// — the effective value is the one that matters, and this is the only place it
/// is visible without poking sysfs by hand.
fn apply(dir: &Path, id: &str, kb: u64) -> Result<(PathBuf, Option<u64>), NotSet> {
    if !dir.is_dir() {
        return Err(NotSet::NoBdiDir);
    }
    let file = dir.join(id).join("read_ahead_kb");
    // The write is the only probe: `exists()` reports a directory it may not
    // traverse exactly like a missing number, so it would blame the wrong thing.
    if let Err(e) = std::fs::write(&file, format!("{kb}\n")) {
        return Err(match e.kind() {
            io::ErrorKind::NotFound => NotSet::NoSuchBdi,
            _ => NotSet::NotWritable(e),
        });
    }
    let effective = read_kb(&file);
    Ok((file, effective))
}

/// The number in a `read_ahead_kb` file, or `None` when it cannot be read or
/// does not parse.
fn read_kb(file: &Path) -> Option<u64> {
    std::fs::read_to_string(file).ok()?.trim().parse().ok()
}

/// The `major:minor` of the mount at `path`, from the text of
/// `/proc/self/mountinfo`.
///
/// Not `stat`: the caller runs on fuser's session thread, and a `stat` of the
/// mount point would issue a GETATTR that only that thread can answer. It also
/// avoids decoding `st_dev` by hand — a FUSE minor exceeds 255 (`0:334` on the
/// test mount), so the classic `dev / 256` is wrong.
///
/// Fields are `id parent major:minor root mountpoint opts... - fstype src...`.
/// The last matching line wins: a later mount over the same path is the one the
/// kernel resolves.
fn bdi_id(mountinfo: &str, path: &Path) -> Option<String> {
    let mut found = None;
    for line in mountinfo.lines() {
        let Some((head, tail)) = line.split_once(" - ") else {
            continue;
        };
        let mut f = head.split(' ');
        let (Some(dev), Some(mount)) = (f.nth(2), f.nth(1)) else {
            continue;
        };
        if tail.split(' ').next().is_some_and(|fstype| fstype.starts_with("fuse"))
            && unescape(mount) == path.as_os_str().as_bytes()
        {
            found = Some(dev.to_string());
        }
    }
    found
}

/// mountinfo escapes space, tab, newline and backslash as octal. Decoded to
/// bytes, not to `char`s: a path is bytes, and widening each one to a `char`
/// would re-encode every multi-byte character into something that matches
/// nothing (`/mnt/数据` would never be found).
fn unescape(s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(s.len());
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\\' && i + 3 < b.len() {
            if let Some(c) = std::str::from_utf8(&b[i + 1..i + 4])
                .ok()
                .and_then(|o| u8::from_str_radix(o, 8).ok())
            {
                out.push(c);
                i += 4;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = "\
23 1 0:22 / /sys rw,nosuid - sysfs sysfs rw
3024 713 0:334 / /mnt/autumn-ra rw,nosuid,nodev,relatime - fuse autumn-fuse rw,user_id=0
41 1 259:1 / /data05 rw,relatime - ext4 /dev/nvme0n1p1 rw
77 1 0:51 / /mnt/with\\040space rw - fuse.autumnfs autumnfs rw
78 1 0:52 / /mnt/数据 rw - fuse autumn-fuse rw";

    #[test]
    fn the_bdi_number_comes_from_the_matching_fuse_line() {
        assert_eq!(bdi_id(SAMPLE, Path::new("/mnt/autumn-ra")).as_deref(), Some("0:334"));
        assert_eq!(bdi_id(SAMPLE, Path::new("/mnt/with space")).as_deref(), Some("0:51"), "escaped");
        // The kernel escapes only space, tab, newline and backslash, so the
        // rest of a path arrives as raw bytes and has to be compared as bytes.
        assert_eq!(bdi_id(SAMPLE, Path::new("/mnt/数据")).as_deref(), Some("0:52"), "multi-byte");
        assert_eq!(bdi_id(SAMPLE, Path::new("/data05")), None, "not a fuse mount");
        assert_eq!(bdi_id(SAMPLE, Path::new("/mnt/elsewhere")), None);
    }

    #[test]
    fn a_mount_over_the_same_path_wins() {
        let stacked = format!("{SAMPLE}\n9001 713 0:999 / /mnt/autumn-ra rw - fuse autumn-fuse rw");
        assert_eq!(bdi_id(&stacked, Path::new("/mnt/autumn-ra")).as_deref(), Some("0:999"));
    }

    /// A directory nobody else uses, removed when the test ends.
    struct Scratch(PathBuf);
    impl Scratch {
        fn new(name: &str) -> Self {
            let p = std::env::temp_dir().join(format!("autumn-ra-{}-{name}", std::process::id()));
            std::fs::create_dir_all(&p).expect("scratch");
            Scratch(p)
        }
    }
    impl Drop for Scratch {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).ok();
        }
    }

    #[test]
    fn the_three_causes_are_told_apart_and_a_writable_window_is_set() {
        let s = Scratch::new("causes");
        let bdi = s.0.join("bdi");

        // No bdi directory: a container that did not mount it.
        assert!(matches!(apply(&bdi, "0:334", 2048), Err(NotSet::NoBdiDir)));

        // The directory exists, this mount's number does not. A dangling
        // symlink, which is what bind-mounting only /sys/class/bdi leaves
        // behind, is this case too.
        std::fs::create_dir_all(&bdi).unwrap();
        assert!(matches!(apply(&bdi, "0:334", 2048), Err(NotSet::NoSuchBdi)));
        std::os::unix::fs::symlink("nowhere", bdi.join("0:9")).unwrap();
        assert!(matches!(apply(&bdi, "0:9", 2048), Err(NotSet::NoSuchBdi)), "dangling");

        // The number is there and the write fails (here: a directory).
        std::fs::create_dir_all(bdi.join("0:334").join("read_ahead_kb")).unwrap();
        assert!(matches!(apply(&bdi, "0:334", 2048), Err(NotSet::NotWritable(_))));

        // Writable: the value goes in and the read-back is what comes out.
        std::fs::create_dir_all(bdi.join("0:335")).unwrap();
        let f = bdi.join("0:335").join("read_ahead_kb");
        std::fs::write(&f, "128\n").unwrap();
        let (path, effective) = apply(&bdi, "0:335", 2048).expect("written");
        assert_eq!(path, f);
        assert_eq!(effective, Some(2048));
        assert_eq!(std::fs::read_to_string(&f).unwrap().trim(), "2048");
    }

    #[test]
    fn the_window_is_read_from_the_file_every_time_it_is_reported() {
        let s = Scratch::new("readback");
        let bdi = s.0.join("bdi");
        std::fs::create_dir_all(bdi.join("0:336")).unwrap();
        let f = bdi.join("0:336").join("read_ahead_kb");
        std::fs::write(&f, "128\n").unwrap();
        assert_eq!(apply(&bdi, "0:336", 2048).expect("written").1, Some(2048));

        // Somebody else writes the same file (an operator, a node-side
        // DaemonSet — ops.md tells them to). What the daemon reports has to
        // follow the file, not echo what it once asked for.
        std::fs::write(&f, "512\n").unwrap();
        assert_eq!(read_kb(&f), Some(512));

        std::fs::write(&f, "garbage\n").unwrap();
        assert_eq!(read_kb(&f), None, "unparsable reads as unknown, not as 0");
        std::fs::remove_file(&f).unwrap();
        assert_eq!(read_kb(&f), None, "gone");
    }
}
