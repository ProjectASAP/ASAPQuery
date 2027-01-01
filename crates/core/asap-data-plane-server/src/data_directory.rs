//! The server's data directory: the plan it made and its views.

use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};

use anyhow::Context;
use asap_storage_engine::create_dir_durably;

use crate::saved_plan::INPUTS_FILE_NAME;

/// The file one server holds the lock of.
const LOCK_FILE_NAME: &str = "lock";

/// A data directory this process alone uses, until this is dropped or the
/// process ends, however it ends: the operating system releases the lock.
#[derive(Debug)]
pub struct DataDirectory {
    path: PathBuf,
    used_before: bool,
    _lock: File,
}

impl DataDirectory {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Whether an earlier server left view data here, or what it made its
    /// plan from: this start is a restart. As of when this process took the
    /// directory, because planning and opening the views write such files.
    pub(crate) fn used_before(&self) -> bool {
        self.used_before
    }

    /// Where the views are written.
    pub(crate) fn views_dir(&self) -> PathBuf {
        self.path.join("views")
    }

    /// Checks that the views' directory takes new files, or is still to be
    /// created.
    pub(crate) fn ensure_views_can_be_written(&self) -> anyhow::Result<()> {
        let views = self.views_dir();
        if views.try_exists()? {
            write_test_file(&views)
                .with_context(|| format!("{} cannot be written", views.display()))?;
        }
        Ok(())
    }

    /// Takes `dir` (created if missing). `Err` when it cannot be written or
    /// another server uses it.
    pub(crate) fn open(dir: &Path) -> anyhow::Result<Self> {
        let context = || format!("the data directory {}", dir.display());
        create_dir_durably(dir).with_context(context)?;
        let lock = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(LOCK_FILE_NAME))
            .with_context(|| format!("{} cannot be written", context()))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => anyhow::bail!(
                "{} is in use by another server; give this one its own (`--data-dir`)",
                context()
            ),
            Err(TryLockError::Error(error)) => {
                return Err(error).with_context(|| format!("locking {}", context()))
            }
        }
        // With the lock, so that two servers do not use one test file. An
        // earlier server may have left the lock file, and opening it does not
        // say that the directory takes new files.
        write_test_file(dir).with_context(|| format!("{} cannot be written", context()))?;
        let mut directory = Self {
            path: dir.to_owned(),
            used_before: false,
            _lock: lock,
        };
        let views = directory.views_dir();
        let has_views =
            has_entries(&views).with_context(|| format!("{} cannot be read", views.display()))?;
        let has_plan_inputs = dir
            .join(INPUTS_FILE_NAME)
            .try_exists()
            .with_context(context)?;
        directory.used_before = has_views || has_plan_inputs;
        Ok(directory)
    }
}

/// Whether `dir` is a directory with anything in it.
fn has_entries(dir: &Path) -> std::io::Result<bool> {
    Ok(dir.is_dir() && std::fs::read_dir(dir)?.next().is_some())
}

/// Creates a file in `dir` and removes it.
fn write_test_file(dir: &Path) -> std::io::Result<()> {
    let path = dir.join("write-test.tmp");
    File::create(&path)?;
    std::fs::remove_file(&path)
}
