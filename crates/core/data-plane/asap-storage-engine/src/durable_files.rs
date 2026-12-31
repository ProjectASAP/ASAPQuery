//! Files and directories that survive a process crash or a power loss: what
//! a directory entry names is durable once the directory is synced.

use std::io::Write;
use std::path::{Path, PathBuf};

/// Creates `dir` and its missing parents, each durable on return.
pub fn create_dir_durably(dir: &Path) -> std::io::Result<()> {
    let missing: Vec<PathBuf> = dir
        .ancestors()
        .take_while(|ancestor| !ancestor.as_os_str().is_empty() && !ancestor.exists())
        .map(Path::to_path_buf)
        .collect();
    std::fs::create_dir_all(dir)?;
    // Each directory created is durable once its parent is synced.
    missing
        .iter()
        .try_for_each(|created| sync_dir(parent(created)))
}

/// Writes `bytes` to `path` through a temporary file beside it, synced
/// before it is renamed over `path`: after a crash, `path` holds the old
/// bytes or the new ones.
pub fn write_durably(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut temp_path = path.as_os_str().to_owned();
    temp_path.push(".tmp");
    let mut temp = std::fs::File::create(&temp_path)?;
    temp.write_all(bytes)?;
    temp.sync_all()?;
    std::fs::rename(&temp_path, path)?;
    sync_dir(parent(path))
}

/// Syncs directory `dir`, so the entries created or renamed in it are
/// durable.
pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

/// The directory `path` is in; a relative path's top entry is in the current
/// directory.
fn parent(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if parent.as_os_str().is_empty() => Path::new("."),
        Some(parent) => parent,
        None => path,
    }
}
