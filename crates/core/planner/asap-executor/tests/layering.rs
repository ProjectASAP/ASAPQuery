//! The crate's modules form three layers, each reading only the layers
//! below it, as the crates they will be split into will:
//!
//! 1. `src/values/`: the data that flows at run time (`Value`, errors, the
//!    summary state interface).
//! 2. `src/summaries/`: how each summary is maintained (kernels, state
//!    columns, the factory, capability checks).
//! 3. everything else: batches, expressions, operators, the physical
//!    planner, the plan, the runtime and sources.
//!
//! A file of a lower layer, its tests included, names no module of a
//! higher one: `crate::` paths in a `values` file start with
//! `crate::values`, those in a `summaries` file with `crate::values` or
//! `crate::summaries`, no `super::` (or `self::super::`) climbs out of
//! the layer's directory, and the crate is never aliased (`use crate as
//! root`). Comments are not read, so a doc may still mention a higher
//! layer in prose. `lib.rs` declares the layers and re-exports public
//! paths, so it belongs to none.

use std::path::{Path, PathBuf};

/// The layers below the executor layer: their directory under `src/`, and
/// the first segment each `crate::` path in them may start with.
const LOWER_LAYERS: [(&str, &[&str]); 2] = [
    ("values", &["values"]),
    ("summaries", &["values", "summaries"]),
];

/// Every `.rs` file under `dir`.
fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            out.push(path);
        }
    }
}

/// `source` without its comments (line and block) and with the contents of
/// its string and char literals blanked, so only code is read.
fn code_of(source: &str) -> String {
    let bytes = source.as_bytes();
    let mut out = String::with_capacity(source.len());
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'/' if bytes.get(at + 1) == Some(&b'/') => {
                while at < bytes.len() && bytes[at] != b'\n' {
                    at += 1;
                }
            }
            b'/' if bytes.get(at + 1) == Some(&b'*') => {
                let mut depth = 0;
                while at < bytes.len() {
                    if bytes[at..].starts_with(b"/*") {
                        depth += 1;
                        at += 2;
                    } else if bytes[at..].starts_with(b"*/") {
                        depth -= 1;
                        at += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        at += 1;
                    }
                }
            }
            b'r' if raw_string_hashes(bytes, at).is_some() => {
                // `r#"…"#`: ends at a quote followed by as many hashes.
                let hashes = raw_string_hashes(bytes, at).unwrap();
                let mut closing = vec![b'"'];
                closing.extend(std::iter::repeat_n(b'#', hashes));
                at += 2 + hashes;
                while at < bytes.len() && !bytes[at..].starts_with(&closing) {
                    at += 1;
                }
                out.push_str("\"\"");
                at += closing.len();
            }
            b'"' => {
                out.push('"');
                at += 1;
                while at < bytes.len() && bytes[at] != b'"' {
                    if bytes[at] == b'\\' {
                        at += 1;
                    }
                    at += 1;
                }
                out.push('"');
                at += 1;
            }
            b'\'' if bytes.get(at + 1) == Some(&b'\\') => {
                // An escaped char literal: `'\n'`, `'\''`, `'\x08'`, `'\u{1f}'`.
                at += 3;
                while at < bytes.len() && bytes[at] != b'\'' {
                    at += 1;
                }
                out.push_str("' '");
                at += 1;
            }
            b'\'' if bytes.get(at + 2) == Some(&b'\'') => {
                // `'x'`; a lifetime `'a` has no closing quote.
                out.push_str("' '");
                at += 3;
            }
            byte => {
                out.push(byte as char);
                at += 1;
            }
        }
    }
    out
}

/// The number of hashes of a raw string starting at `at` (`r"`, `r#"`, …),
/// or `None` when `at` does not start one (an identifier ending in `r`).
fn raw_string_hashes(bytes: &[u8], at: usize) -> Option<usize> {
    if at > 0 && (bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_') {
        // `br"…"` is a raw byte string; `for"` is not code anyway.
        if !(bytes[at - 1] == b'b' && (at < 2 || !bytes[at - 2].is_ascii_alphanumeric())) {
            return None;
        }
    }
    let hashes = bytes[at + 1..].iter().take_while(|&&b| b == b'#').count();
    (bytes.get(at + 1 + hashes) == Some(&b'"')).then_some(hashes)
}

/// The first segment of every path `code` starts at `crate::` (or
/// `$crate::`), expanding a `use crate::{a, b::c}` group into `a` and `b`.
fn crate_path_heads(code: &str) -> Vec<String> {
    let mut heads = Vec::new();
    let mut rest = code;
    while let Some(found) = rest.find("crate::") {
        let before = rest[..found].chars().next_back();
        rest = &rest[found + "crate::".len()..];
        if before.is_some_and(|c| c.is_alphanumeric() || c == '_') {
            continue;
        }
        let rest_trimmed = rest.trim_start();
        if let Some(group) = rest_trimmed.strip_prefix('{') {
            let mut depth = 1;
            let mut item = String::new();
            for c in group.chars() {
                match c {
                    '{' => depth += 1,
                    '}' => depth -= 1,
                    _ => {}
                }
                if depth == 0 || (depth == 1 && c == ',') {
                    if let Some(head) = path_head(&item) {
                        heads.push(head);
                    }
                    item.clear();
                    if depth == 0 {
                        break;
                    }
                } else {
                    item.push(c);
                }
            }
        } else if let Some(head) = path_head(rest_trimmed) {
            heads.push(head);
        }
    }
    heads
}

/// How many times `code` names the crate other than as the start of a
/// `crate::` path or in a `pub(crate)` visibility: `use crate as root;`
/// would let `root::batch::Batch` reach any layer unseen.
fn bare_crate_uses(code: &str) -> usize {
    let mut count = 0;
    let mut rest = code;
    while let Some(found) = rest.find("crate") {
        let before = rest[..found].chars().next_back();
        rest = &rest[found + "crate".len()..];
        let word_start = !before.is_some_and(|c| c.is_alphanumeric() || c == '_');
        let word_end = !rest.starts_with(|c: char| c.is_alphanumeric() || c == '_');
        let after = rest.trim_start();
        if !word_start || !word_end || after.starts_with("::") {
            continue;
        }
        if before == Some('(') && after.starts_with(')') {
            continue;
        }
        count += 1;
    }
    count
}

/// The first identifier of `path`.
fn path_head(path: &str) -> Option<String> {
    let head: String = path
        .trim_start()
        .chars()
        .take_while(|c| c.is_alphanumeric() || *c == '_')
        .collect();
    (!head.is_empty()).then_some(head)
}

/// The most `super::` segments any path in `code` starts with, a leading
/// `self::` included (`self::super::super::x` climbs two).
fn deepest_super(code: &str) -> usize {
    let code = code.replace("self::super::", "super::");
    let mut deepest = 0;
    let mut rest = code.as_str();
    while let Some(found) = rest.find("super::") {
        let before = rest[..found].chars().next_back();
        rest = &rest[found..];
        let mut depth = 0;
        while let Some(next) = rest.strip_prefix("super::") {
            depth += 1;
            rest = next;
        }
        if !before.is_some_and(|c| c.is_alphanumeric() || c == '_' || c == ':') {
            deepest = deepest.max(depth);
        }
    }
    deepest
}

/// How many `super::` steps a file at `relative` (to the layer directory)
/// may take without leaving the layer: its module's depth below the
/// layer's module. `kmv.rs` in `summary_kernels/` is two below, and a
/// directory's `mod.rs` is its directory's module.
fn allowed_super_depth(relative: &Path) -> usize {
    let depth = relative.components().count();
    if relative.file_name().is_some_and(|name| name == "mod.rs") {
        depth - 1
    } else {
        depth
    }
}

#[test]
fn lower_layers_never_name_a_higher_layer() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut violations = Vec::new();
    for (layer, allowed) in LOWER_LAYERS {
        let root = src.join(layer);
        let mut files = Vec::new();
        rust_files(&root, &mut files);
        assert!(!files.is_empty(), "no files under {}", root.display());
        for file in files {
            let relative = file.strip_prefix(&root).unwrap();
            let code = code_of(&std::fs::read_to_string(&file).unwrap());
            for head in crate_path_heads(&code) {
                if !allowed.contains(&head.as_str()) {
                    violations.push(format!(
                        "src/{layer}/{}: names `crate::{head}`, which is not in {allowed:?}",
                        relative.display()
                    ));
                }
            }
            if bare_crate_uses(&code) > 0 {
                violations.push(format!(
                    "src/{layer}/{}: names the crate other than by a `crate::` path \
                     (`use crate as …`), which this check cannot follow",
                    relative.display()
                ));
            }
            let depth = deepest_super(&code);
            if depth > allowed_super_depth(relative) {
                violations.push(format!(
                    "src/{layer}/{}: `super::` {depth} times climbs out of src/{layer}/",
                    relative.display()
                ));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "a lower layer names a higher one:\n{}",
        violations.join("\n")
    );
}

/// The checks above read what they are meant to: paths in code, `use`
/// groups and `$crate` included, `super::` depth after a `self::` too, and
/// a crate alias, but no path inside a comment, a string, a raw string or a
/// char literal.
#[test]
fn the_layer_check_reads_paths_not_prose() {
    let code = code_of(
        r##"use crate::{values::Value, summaries::StateColumn};
        // crate::operators::Operator
        /* crate::plan */
        let text = "crate::runtime \" crate::sources";
        let raw = r#"crate::plan "quoted""#;
        let quote = '"'; let escaped = '\''; let byte = b'\x08';
        $crate::values::AggregateCore;
        fn f<'a>(c: char) { crate::operators::Operator::scalar(); }"##,
    );
    assert_eq!(
        crate_path_heads(&code),
        ["values", "summaries", "values", "operators"]
    );
    assert_eq!(deepest_super("use super::super::x; a::super::b;"), 2);
    assert_eq!(
        deepest_super("use self::super::super::super::operators::Operator;"),
        3
    );
    assert_eq!(bare_crate_uses("use crate as root; root::batch::Batch;"), 1);
    // `crate::{self as root}` is a path whose head, `self`, no layer allows.
    assert_eq!(crate_path_heads("use crate::{self as root};"), ["self"]);
    assert_eq!(
        bare_crate_uses("pub(crate) fn f() {} pub(in crate::values) struct S; $crate::x;"),
        0
    );
    assert_eq!(allowed_super_depth(Path::new("mod.rs")), 0);
    assert_eq!(allowed_super_depth(Path::new("error.rs")), 1);
    assert_eq!(allowed_super_depth(Path::new("summary_kernels/mod.rs")), 1);
    assert_eq!(
        allowed_super_depth(Path::new("summary_kernels/state_column_updater/tests.rs")),
        3
    );
}
