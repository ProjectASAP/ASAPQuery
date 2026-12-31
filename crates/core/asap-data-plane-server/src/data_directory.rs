//! The server's data directory: the plan it made and its views.

use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};

use anyhow::Context;
use asap_storage_engine::create_dir_durably;

/// The file one server holds the lock of.
const LOCK_FILE_NAME: &str = "lock";

/// A data directory this process alone uses, until this is dropped or the
/// process ends, however it ends: the operating system releases the lock.
#[derive(Debug)]
pub struct DataDirectory {
    path: PathBuf,
    _lock: File,
}

impl DataDirectory {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Takes `dir` (created if missing). `Err` when it cannot be written or
    /// another server uses it.
    pub(crate) fn open(dir: &Path) -> anyhow::Result<Self> {
        let context = || format!("the data directory {}", dir.display());
        create_dir_durably(dir).with_context(context)?;
        // The lock file may be left by an earlier server, and opening it does
        // not say that the directory takes new files.
        let written = dir.join("write-test.tmp");
        File::create(&written)
            .and_then(|_| std::fs::remove_file(&written))
            .with_context(|| format!("{} cannot be written", context()))?;
        let lock = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(LOCK_FILE_NAME))
            .with_context(context)?;
        match lock.try_lock() {
            Ok(()) => Ok(Self {
                path: dir.to_owned(),
                _lock: lock,
            }),
            Err(TryLockError::WouldBlock) => anyhow::bail!(
                "{} is in use by another server; give this one its own (`--data-dir`)",
                context()
            ),
            Err(TryLockError::Error(error)) => {
                Err(error).with_context(|| format!("locking {}", context()))
            }
        }
    }
}
