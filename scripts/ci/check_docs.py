#!/usr/bin/env python3
"""Offline checks of the Markdown docs. Run from the repository root.

1. Every relative link in docs/**/*.md, README.md and crates/**/README.md
   resolves to a file or folder in the repository, and a `#anchor` into a
   Markdown file names one of its headings (GitHub's heading slugs).
2. Every flag in `asap_planner`'s usage line
   (crates/core/planner/asap-planner-cli/src/bin/asap_planner.rs) appears in
   the `asap_planner` section of docs/cli-reference/index.md, and that
   section names no flag the usage line lacks. The command is not a clap
   program, so its flags are not generated like the other commands'.
3. A code block in the docs marked `<!-- include: <path> -->` (path from
   the repository root) and closed by `<!-- end include -->` holds exactly
   that file, so a quoted example that CI runs cannot drift from its page.

Exits 1 and lists each problem when a check fails.
"""

import glob
import os
import re
import sys

LINK = re.compile(r"!?\[[^\]]*\]\(\s*<?([^)\s>]+)>?(?:\s+\"[^\"]*\")?\s*\)")
REFERENCE = re.compile(r"^\s*\[(?!\^)[^\]]+\]:\s*(\S+)")
HEADING = re.compile(r"^(#{1,6})\s+(.*?)\s*#*\s*$")
SCHEME = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")


def markdown_files():
    files = set(glob.glob("docs/**/*.md", recursive=True))
    files.add("README.md")
    files.update(glob.glob("crates/**/README.md", recursive=True))
    return sorted(f for f in files if os.path.isfile(f) and "/target/" not in f)


def lines_outside_code(text):
    """(line number, line) for each line outside fenced code blocks, with
    inline code spans blanked."""
    fence = None
    for number, line in enumerate(text.split("\n"), 1):
        stripped = line.lstrip()
        marker = re.match(r"(`{3,}|~{3,})", stripped)
        if marker:
            if fence is None:
                fence = marker.group(1)[0] * len(marker.group(1))
                continue
            if stripped.startswith(fence):
                fence = None
                continue
        if fence is not None:
            continue
        yield number, re.sub(r"`+[^`]*`+", "", line)


def slug(heading):
    """GitHub's anchor for a heading."""
    text = re.sub(r"<[^>]+>", "", heading)
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", text)
    text = text.replace("`", "").strip().lower()
    text = re.sub(r"[^\w\- ]", "", text, flags=re.UNICODE)
    return text.replace(" ", "-")


_anchors = {}


def anchors_of(path):
    if path not in _anchors:
        found = set()
        counts = {}
        with open(path, encoding="utf-8") as f:
            text = f.read()
        fence = None
        for line in text.split("\n"):
            stripped = line.lstrip()
            marker = re.match(r"(`{3,}|~{3,})", stripped)
            if marker:
                fence = None if fence else marker.group(1)
                continue
            if fence:
                continue
            m = HEADING.match(line)
            if m:
                base = slug(m.group(2))
                n = counts.get(base, 0)
                counts[base] = n + 1
                found.add(base if n == 0 else f"{base}-{n}")
            for explicit in re.findall(r"<a\s+(?:name|id)=\"([^\"]+)\"", line):
                found.add(explicit)
        _anchors[path] = found
    return _anchors[path]


def check_links():
    problems = []
    for path in markdown_files():
        with open(path, encoding="utf-8") as f:
            text = f.read()
        for number, line in lines_outside_code(text):
            targets = LINK.findall(line)
            ref = REFERENCE.match(line)
            if ref:
                targets.append(ref.group(1))
            for target in targets:
                if SCHEME.match(target) or target.startswith("//"):
                    continue
                file_part, _, anchor = target.partition("#")
                if file_part.startswith("/"):
                    problems.append(f"{path}:{number}: absolute link {target}")
                    continue
                resolved = (
                    os.path.normpath(os.path.join(os.path.dirname(path), file_part))
                    if file_part
                    else path
                )
                if not os.path.exists(resolved):
                    problems.append(f"{path}:{number}: {target} does not exist")
                    continue
                if anchor and resolved.endswith(".md") and os.path.isfile(resolved):
                    if anchor not in anchors_of(resolved):
                        problems.append(f"{path}:{number}: {target}: no heading #{anchor}")
    return problems


def check_asap_planner_flags():
    source = "crates/core/planner/asap-planner-cli/src/bin/asap_planner.rs"
    reference = "docs/cli-reference/index.md"
    with open(source, encoding="utf-8") as f:
        code = f.read()
    usage = re.search(r'const USAGE: &str = "(.*?)";', code, re.S)
    if not usage:
        return [f"{source}: no USAGE constant"]
    flags = set(re.findall(r"--[a-z][a-z-]*", usage.group(1)))
    with open(reference, encoding="utf-8") as f:
        page = f.read()
    section = re.search(r"^## `asap_planner`\n(.*?)(?=^## |\Z)", page, re.S | re.M)
    if not section:
        return [f"{reference}: no `asap_planner` section"]
    documented = set(re.findall(r"`(--[a-z][a-z-]*)", section.group(1)))
    problems = [f"{reference}: asap_planner flag {flag} is not documented" for flag in sorted(flags - documented)]
    problems += [
        f"{reference}: asap_planner section names {flag}, which {source}'s USAGE lacks"
        for flag in sorted(documented - flags)
    ]
    return problems


INCLUDE = re.compile(
    r"<!-- include: (\S+) -->\n```[a-z]*\n(.*?)```\n<!-- end include -->", re.S
)


def check_includes():
    problems = []
    for path in markdown_files():
        with open(path, encoding="utf-8") as f:
            text = f.read()
        markers = re.findall(r"^<!-- include:", text, re.M)
        if not markers:
            continue
        found = INCLUDE.findall(text)
        if len(found) != len(markers):
            problems.append(f"{path}: an include marker is not followed by one code block and <!-- end include -->")
        for source, quoted in found:
            if not os.path.isfile(source):
                problems.append(f"{path}: included file {source} does not exist")
                continue
            with open(source, encoding="utf-8") as f:
                if f.read() != quoted:
                    problems.append(f"{path}: the code block quoting {source} differs from the file")
    return problems


def main():
    problems = check_links() + check_asap_planner_flags() + check_includes()
    for problem in problems:
        print(problem)
    if problems:
        print(f"{len(problems)} problem(s)", file=sys.stderr)
        return 1
    print("docs check passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
