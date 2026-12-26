#!/usr/bin/env python3
"""Every file under tools/ and scripts/ has a caller. Run from the repository root.

A caller is another tracked file that names it: a workflow, a doc, code or
another script. Self-references (a usage line, a file's own docstring) do
not count, and neither does a Markdown file whose first lines mark it
historical.

1. Each tool folder (tools/planner/<tool>/, scripts/ci/) is named by its
   repository path in a file outside it.
2. Each entry point (*.py, *.sh, *.js, *.mjs, *.html, or a file with a
   shebang) is named by its repository path, or by its path from the tool
   folder (`planner-bench/cluster.sh`), anywhere; or by its file name (a
   Python module also by its stem) in another file of the same tool folder
   or in a file that also names the tool folder (a workflow step running
   `python3 -m unittest <stem>` there). With rule 1, this lets a tool's
   README and its sibling scripts call it.
3. Each data file (workloads, fixtures, cost inputs) is named anywhere by
   its file name or by its path from any folder above it, or follows a
   convention in CONVENTIONS. This rule is softer: a data file is usually
   named by a test, an index file or a README.

Exits 1 and lists each file without a caller.
"""

import os
import re
import subprocess
import sys

ROOTS = ("tools/", "scripts/")
ENTRY_SUFFIXES = (".py", ".sh", ".js", ".mjs", ".html")
# Files that are documentation or configuration of their folder, not units.
NOT_UNITS = ("README.md", ".gitignore")
# Data files read by a naming convention instead of by name. Each entry is
# (file name, why it needs no caller).
CONVENTIONS = {
    # dag-viewer/server.py reads the `tables.json` next to a SQL workload.
    "tables.json": "read by dag-viewer/server.py next to a SQL workload",
}
# Files allowed to have no caller, each with the reason. Keep it empty: a
# file nothing calls is deleted or gets a doc.
ALLOW = {}
# A Markdown file whose first lines contain one of these is a historical
# record, not a doc that runs anything.
HISTORICAL = re.compile(r"\bHistorical\b|\bwas deleted\b")


def tracked():
    out = subprocess.run(["git", "ls-files", "-z"], capture_output=True, text=True, check=True)
    return sorted(f for f in out.stdout.split("\0") if f and os.path.isfile(f))


def read(path):
    try:
        with open(path, encoding="utf-8") as f:
            return f.read()
    except (UnicodeDecodeError, OSError):
        return None


def tool_folder(path):
    """The folder a file's tool lives in: tools/<group>/<tool>/ or scripts/<sub>/,
    or None for a file directly under tools/<group>/ or scripts/."""
    parts = path.split("/")
    if parts[0] == "tools" and len(parts) > 3:
        return "/".join(parts[:3]) + "/"
    if parts[0] == "scripts" and len(parts) > 2:
        return "/".join(parts[:2]) + "/"
    return None


def is_entry_point(path, text):
    return path.endswith(ENTRY_SUFFIXES) or (text or "").startswith("#!")


def main():
    files = tracked()
    texts = {}
    for f in files:
        text = read(f)
        if text is None:
            continue
        if f.endswith(".md") and HISTORICAL.search("\n".join(text.split("\n")[:5])):
            continue
        texts[f] = text

    def named(needles, outside=lambda g: True, exclude=()):
        """The first caller naming one of `needles`, or None."""
        for g, text in texts.items():
            if g in exclude or not outside(g):
                continue
            for needle in needles:
                if isinstance(needle, re.Pattern):
                    if needle.search(text):
                        return g
                elif needle in text:
                    return g
        return None

    units = [f for f in files if f.startswith(ROOTS) and os.path.basename(f) not in NOT_UNITS]
    orphans = []

    folders = sorted({tool_folder(f) for f in units} - {None})
    for folder in folders:
        if folder in ALLOW:
            continue
        if not named([folder.rstrip("/")], outside=lambda g: not g.startswith(folder)):
            orphans.append((folder, "no file outside it names the folder"))

    for f in units:
        if f in ALLOW:
            continue
        name = os.path.basename(f)
        folder = tool_folder(f)
        from_tool = f[len(folder) - len(folder.rstrip("/").split("/")[-1]) - 1:] if folder else f
        if is_entry_point(f, texts.get(f)):
            needles = [f, from_tool]
            if named(needles, exclude=(f,)):
                continue
            local = [name]
            if name.endswith(".py"):
                local.append(re.compile(r"\b%s\b" % re.escape(name[:-3])))
            if folder and named(local, outside=lambda g: g.startswith(folder), exclude=(f,)):
                continue
            # A workflow step that runs `python3 -m unittest <stem>` in the
            # tool's folder names the folder and the stem apart.
            if folder and any(
                folder.rstrip("/") in texts[g] and any(
                    n.search(texts[g]) if isinstance(n, re.Pattern) else n in texts[g] for n in local
                )
                for g in texts
                if g != f and not g.startswith(folder)
            ):
                continue
            orphans.append((f, "entry point: no workflow, doc, code or script names it"))
        else:
            if name in CONVENTIONS:
                continue
            parts = f.split("/")
            needles = ["/".join(parts[i:]) for i in range(1, len(parts))]
            if named(needles, exclude=(f,)):
                continue
            orphans.append((f, "data file: nothing names it"))

    if orphans:
        print("Files under tools/ or scripts/ without a caller:")
        for f, why in orphans:
            print(f"  {f}: {why}")
        print("Name each in a workflow, a doc, code or a script that uses it, or delete it.")
        return 1
    print(f"tool callers check passed ({len(units)} files)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
