#!/usr/bin/env python3
"""Check that the Docker build context keeps every workspace source file.

deployment/Dockerfile copies the repository root, filtered by
deployment/Dockerfile.dockerignore, and runs `cargo build`. A pattern that
drops a source file (such as `**/target`, which also drops asap-types'
`src/accuracy/target/` module) breaks the image build only when someone
builds it. This check fails instead: every git-tracked file in the folder of
a path package (a workspace member, or a path dependency that is not one,
such as the vendored `metricsql_parser`), every target source cargo names
for them, and the root manifest, lock and `.cargo/` must stay in the
context.

The matcher follows Docker's rules: patterns are relative to the context
root (a leading `/` is dropped), `*` and `?` stay within one path element,
`**` matches any number of elements, a pattern that matches a folder drops
everything in it, and a later `!pattern` keeps what an earlier one dropped.

Usage (from anywhere in the repository): python3 scripts/ci/check_docker_context.py
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOCKERIGNORE = ROOT / "deployment/Dockerfile.dockerignore"
ROOT_FILES = ("Cargo.toml", "Cargo.lock", ".cargo/")


def pattern_regex(pattern: str) -> re.Pattern[str]:
    """The regex a Docker ignore pattern matches a context-relative path with."""
    out = []
    i = 0
    while i < len(pattern):
        c = pattern[i]
        if pattern.startswith("**/", i):
            out.append("(?:.*/)?")
            i += 3
        elif pattern.startswith("**", i):
            out.append(".*")
            i += 2
        elif c == "*":
            out.append("[^/]*")
            i += 1
        elif c == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(c))
            i += 1
    return re.compile("".join(out) + r"\Z")


def parse_dockerignore(text: str) -> list[tuple[bool, re.Pattern[str]]]:
    """(keeps, regex) per pattern, in file order."""
    rules = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        keeps = line.startswith("!")
        pattern = line[1:].strip() if keeps else line
        pattern = pattern.strip("/")
        if pattern:
            rules.append((keeps, pattern_regex(pattern)))
    return rules


def excluded(path: str, rules: list[tuple[bool, re.Pattern[str]]]) -> bool:
    """Whether the context drops `path`: the last rule matching it or one of
    its parent folders decides."""
    parts = path.split("/")
    prefixes = ["/".join(parts[: n + 1]) for n in range(len(parts))]
    dropped = False
    for keeps, regex in rules:
        if any(regex.match(prefix) for prefix in prefixes):
            dropped = not keeps
    return dropped


def needed_files(metadata: dict, tracked: list[str], root: Path) -> list[str]:
    """The files of `tracked` (repository-relative) that `cargo build` in the
    image may read, given the full `cargo metadata` of the workspace rooted
    at `root`: those of every path package (`source` is null), members or
    not, and the root files."""
    folders = []
    sources = set()
    for package in metadata["packages"]:
        if package["source"] is not None:
            continue
        folders.append(Path(package["manifest_path"]).parent.relative_to(root).as_posix() + "/")
        for target in package["targets"]:
            sources.add(Path(target["src_path"]).relative_to(root).as_posix())
    return [
        f
        for f in tracked
        if f
        and (
            f in sources
            or any(f.startswith(folder) for folder in folders)
            or any(f == r or (r.endswith("/") and f.startswith(r)) for r in ROOT_FILES)
        )
    ]


def workspace_files() -> list[str]:
    """`needed_files` of this repository: its full `cargo metadata` (path
    dependencies included, not only members) and its git-tracked files."""
    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--format-version", "1", "--locked"], cwd=ROOT
        )
    )
    tracked = subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT).decode().split("\0")
    return needed_files(metadata, tracked, ROOT)


def main() -> int:
    rules = parse_dockerignore(DOCKERIGNORE.read_text())
    files = workspace_files()
    dropped = [f for f in files if excluded(f, rules)]
    if dropped:
        print(
            f"{DOCKERIGNORE.relative_to(ROOT)} drops {len(dropped)} workspace source file(s) "
            "the image build needs:",
            file=sys.stderr,
        )
        for f in dropped[:50]:
            print(f"  {f}", file=sys.stderr)
        return 1
    print(f"Docker context keeps all {len(files)} workspace source files")
    return 0


if __name__ == "__main__":
    sys.exit(main())
