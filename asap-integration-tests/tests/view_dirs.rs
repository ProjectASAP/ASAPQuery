//! Every test that gives a data plane a view directory gets it from the
//! shared helper (`common::TestDataPlane`), which stops the engine, waits
//! for its threads, and only then removes the directory
//! (docs/developer-guide/invariants.md, "Thread groups have one owner").
//! A test that creates or removes the directory itself can race the
//! engine's last writes, which then recreate files under a removed
//! directory, or reopen files the earlier engine still writes.
//!
//! The check is textual: a test file under `tests/` (other than
//! `tests/common/`) that mentions `view_dir` must not create or remove
//! directories itself.

use std::path::{Path, PathBuf};

/// What a test file that names a view directory must not call: making or
/// removing a directory is the helper's job.
const DIRECTORY_CALLS: [&str; 5] = [
    "remove_dir_all",
    "temp_dir()",
    "tempfile::",
    "TempDir",
    "create_dir",
];

/// The Rust files under `dir`, recursively.
fn rust_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(rust_files(&path));
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            files.push(path);
        }
    }
    files
}

#[test]
fn only_the_shared_helper_makes_and_removes_view_directories() {
    let tests = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let mut wrong = Vec::new();
    for file in rust_files(&tests) {
        let relative = file.strip_prefix(&tests).unwrap();
        if relative.starts_with("common") || relative == Path::new("view_dirs.rs") {
            continue;
        }
        let text = std::fs::read_to_string(&file).unwrap();
        if !text.contains("view_dir") {
            continue;
        }
        for call in DIRECTORY_CALLS {
            if text.contains(call) {
                wrong.push(format!("tests/{}: {call}", relative.display()));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "these test files name a view directory and make or remove directories themselves; \
         use common::TestDataPlane instead:\n{}",
        wrong.join("\n")
    );
}
