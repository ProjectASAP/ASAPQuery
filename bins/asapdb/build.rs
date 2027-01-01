//! `ASAPDB_VERSION`: the package version and the git commit it was built
//! from, for example `0.1.0 (1c67854cd5c6)`, which decides whether a server
//! reuses the plan an earlier build saved. `(1c67854cd5c6, uncommitted
//! changes)` says that a tracked file the build reads differed from the
//! commit. `ASAPDB_BUILT_FROM_COMMIT` is `true` when the version names the
//! exact sources: the commit is known and nothing differed from it.
//!
//! The commit is `ASAPDB_COMMIT` when that is set (an image build has no
//! `.git`), else the checkout's; with neither, the version is the package
//! version alone. `ASAPDB_COMMIT` ends in `-dirty` when the sources have
//! uncommitted changes, as `git describe --dirty` writes it.

use std::path::Path;
use std::process::Command;

/// What `cargo build -p asapdb` compiles, from this folder. Cargo looks for
/// a newer file in the whole folders.
const BUILD_INPUTS: [&str; 5] = [
    "../../bins",
    "../../crates",
    "../../Cargo.toml",
    "../../Cargo.lock",
    "../../.cargo",
];

fn main() {
    let (commit, uncommitted_changes) = match std::env::var("ASAPDB_COMMIT") {
        Ok(commit) if !commit.is_empty() => match commit.strip_suffix("-dirty") {
            Some(commit) => (Some(commit.to_owned()), true),
            None => (Some(commit), false),
        },
        _ => match checkout() {
            Some((commit, uncommitted_changes)) => (Some(commit), uncommitted_changes),
            None => (None, false),
        },
    };
    let package_version = env!("CARGO_PKG_VERSION");
    let built_from_commit = commit.is_some() && !uncommitted_changes;
    let commit = commit.as_deref().map(short);
    let version = match (commit, uncommitted_changes) {
        (Some(commit), true) => format!("{package_version} ({commit}, uncommitted changes)"),
        (Some(commit), false) => format!("{package_version} ({commit})"),
        (None, _) => package_version.to_owned(),
    };
    println!("cargo:rustc-env=ASAPDB_VERSION={version}");
    println!("cargo:rustc-env=ASAPDB_BUILT_FROM_COMMIT={built_from_commit}");
    println!("cargo:rerun-if-env-changed=ASAPDB_COMMIT");
    println!("cargo:rerun-if-changed=build.rs");
}

/// The checkout's commit, and whether [`BUILD_INPUTS`] differ from it;
/// `None` outside a checkout of this repository. Cargo runs this script
/// again when HEAD moves and when a file the build reads changes.
fn checkout() -> Option<(String, bool)> {
    // This folder's path from the checkout's root: another one means that
    // the sources were unpacked inside some other repository.
    if git(&["rev-parse", "--show-prefix"])? != "bins/asapdb/" {
        return None;
    }
    let commit = git(&["rev-parse", "HEAD"])?;
    // In a git worktree these are not all in the same directory. A file
    // that is missing would run this script at every build.
    let branch = git(&["symbolic-ref", "--quiet", "HEAD"]);
    for name in ["HEAD", "logs/HEAD", "packed-refs"]
        .into_iter()
        .chain(branch.as_deref())
    {
        let path = git(&["rev-parse", "--git-path", name])?;
        if Path::new(&path).exists() {
            println!("cargo:rerun-if-changed={path}");
        }
    }
    for path in BUILD_INPUTS {
        println!("cargo:rerun-if-changed={path}");
    }
    let status = ["status", "--porcelain", "--untracked-files=no", "--"];
    let changes = git(&[&status[..], &BUILD_INPUTS].concat())?;
    Some((commit, !changes.is_empty()))
}

fn short(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

/// What `git` prints, or `None` when it fails.
fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        // `status` must not write the index: that would be another change.
        .arg("--no-optional-locks")
        .args(args)
        .output()
        .ok()?;
    let text = String::from_utf8(output.stdout).ok()?;
    output.status.success().then(|| text.trim().to_owned())
}
