//! Operating-system file locks that serialize writers across host processes.
//!
//! A bucket or container has 256 lock files, and a name locks the one a
//! stable hash of it picks. A lock file holds no data and is never deleted,
//! since unlinking one while another process waits on it lets two holders
//! lock different files.

use std::fs::{self, File};
use std::path::Path;

use anyhow::{Context as _, Result};

// Blocks until no other handle, in this or another process, holds the lock
// file `name` picks under `dir`. The lock is released when the returned file
// drops. Each call opens a handle of its own, since threads of one process
// exclude each other only through separate handles.
pub fn exclusive(dir: &Path, name: &str) -> Result<File> {
    fs::create_dir_all(dir).with_context(|| format!("creating the lock folder for `{name}`"))?;
    let file = File::options()
        .create(true)
        .write(true)
        .truncate(false)
        .open(dir.join(shard(name)))
        .with_context(|| format!("opening the lock file for `{name}`"))?;
    file.lock().with_context(|| format!("locking `{name}`"))?;
    Ok(file)
}

// Two hex digits: FNV-1a 64 of the name, folded to one byte. Every host that
// shares a root must pick the same file, so this never changes. Only ASCII
// letters are lowercased, since macOS and Windows store names that differ
// only in case in one file, and Unicode lowercasing follows the tables of
// the Rust version that built the host.
fn shard(name: &str) -> String {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0100_0000_01b3;

    let hash = name.bytes().fold(OFFSET, |hash, byte| {
        (hash ^ u64::from(byte.to_ascii_lowercase())).wrapping_mul(PRIME)
    });
    let folded = hash.to_le_bytes().into_iter().fold(0, |folded, byte| folded ^ byte);
    format!("{folded:02x}")
}
