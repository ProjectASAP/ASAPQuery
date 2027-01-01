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
    held_plan_inputs: bool,
    _lock: File,
}

impl DataDirectory {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Whether an earlier server saved here what it made its plan from: this
    /// start is a restart. As of when this process took the directory,
    /// because planning writes that file.
    pub(crate) fn held_plan_inputs(&self) -> bool {
        self.held_plan_inputs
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
        Ok(Self {
            path: dir.to_owned(),
            held_plan_inputs: dir
                .join(INPUTS_FILE_NAME)
                .try_exists()
                .with_context(context)?,
            _lock: lock,
        })
    }
}

/// Creates a file in `dir` and removes it.
fn write_test_file(dir: &Path) -> std::io::Result<()> {
    let path = dir.join("write-test.tmp");
    File::create(&path)?;
    std::fs::remove_file(&path)
}
