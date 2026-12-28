#!/usr/bin/env python3
"""Every file under tools/ and scripts/ has a caller. Run from the repository root.

A caller is a live file that names it. Files outside tools/ and scripts/
(workflows, docs, code) are live. A file under tools/ or scripts/ is live
once something live calls it, so files that only call each other (a
mutual-import cycle, a dead script and its helper) all fail.

1. A tool folder (tools/<group>/<tool>/, scripts/<sub>/) is named, by its
   path, by a live file outside it. Its README.md is then live.
2. File G names file F when G contains F's repository path, F's path
   relative to G's own folder (so index.html's `app.js` and a README's
   `test-fixtures/p90.json` count), or F's path from the tool folder
   (`planner-bench/cluster.sh`). A path matches only as a whole name: no
   letter, digit, `-` or `.` before it, and no letter, digit, `-` or `.x`
   after it.
   An entry point (*.py, *.sh, *.js, *.mjs, *.html, or a shebang) is also
   named by a Python file next to it that imports its module stem.
3. A data file (workloads, fixtures, cost inputs) is named the same way, or
   by a path of two or more parts that ends at it (`workloads/x/a.json`,
   as an index or a test builds it); never by its file name alone outside
   its folder. A path matching a convention in CONVENTIONS also counts.
4. A workflow step calls the files its command names relative to its
   `working-directory` (`python3 -m unittest test_x` runs test_x.py
   there), every test file `python3 -m unittest discover -s <dir>
   [-p <pattern>]` finds, and every `*.test.{js,mjs,cjs}` file in a folder
   given to `node --test`.

A Markdown file whose first lines carry a historical banner (`> Historical`
or `Status: historical`) is not live.

Exits 1 and lists each file without a caller.
"""

import fnmatch
import os
import re
import shlex
import subprocess
import sys

ROOTS = ("tools/", "scripts/")
ENTRY_SUFFIXES = (".py", ".sh", ".js", ".mjs", ".html")
# Documentation or configuration of their folder, not units.
NOT_UNITS = ("README.md", ".gitignore")
# Data files read by a naming convention instead of by path: a pattern over
# the repository path (fnmatch) -> who reads it.
CONVENTIONS = {
    "tools/planner/dag-viewer/*/tables.json": "dag-viewer/server.py reads the tables.json next to a SQL workload",
    "tools/planner/dag-viewer/cost-inputs/*.json": "dag-viewer/server.py reads cost-inputs/<cost model>.json",
    "tools/planner/planner-bench/results/*.jsonl": "past runs' output (raw/ from cluster.sh, analysis/ from analyze.py and compare_pruning.py); planner-bench/README.md links results/",
    "tools/planner/planner-bench/results/*.csv": "past runs' output (raw/ from cluster.sh, analysis/ from analyze.py and compare_pruning.py); planner-bench/README.md links results/",
    "tools/planner/planner-bench/results/*.md": "past runs' output (raw/ from cluster.sh, analysis/ from analyze.py and compare_pruning.py); planner-bench/README.md links results/",
    "tools/planner/planner-bench/results/*.png": "past runs' output (raw/ from cluster.sh, analysis/ from analyze.py and compare_pruning.py); planner-bench/README.md links results/",
}
# Files allowed to have no caller, each with the reason. Keep it empty: a
# file nothing calls is deleted or gets a doc.
ALLOW = {}
HISTORICAL = re.compile(r"^\s*(>\s*)?(\*\*)?(Status:\s*)?(\*\*)?Historical\b", re.I | re.M)
NAME_EDGE = r"[\w.-]"


def tracked(root):
    out = subprocess.run(
        ["git", "-C", root, "ls-files", "-z"], capture_output=True, text=True, check=True
    )
    return sorted(f for f in out.stdout.split("\0") if f and os.path.isfile(os.path.join(root, f)))


def read(path):
    try:
        with open(path, encoding="utf-8") as f:
            return f.read()
    except (UnicodeDecodeError, OSError):
        return None


def tool_folder(path):
    """tools/<group>/<tool>/ or scripts/<sub>/ for a file inside one, else None."""
    parts = path.split("/")
    if parts[0] == "tools" and len(parts) > 3:
        return "/".join(parts[:3]) + "/"
    if parts[0] == "scripts" and len(parts) > 2:
        return "/".join(parts[:2]) + "/"
    return None


def whole(name):
    # A sentence's full stop may follow a name; `.json` after `app.js` may not.
    return re.compile(r"(?<!%s)%s(?![\w-]|\.\w)" % (NAME_EDGE, re.escape(name)))


def is_entry_point(path, text):
    return path.endswith(ENTRY_SUFFIXES) or (text or "").startswith("#!")


def workflow_calls(text, files):
    """Files a workflow's steps run by relative name or test discovery."""
    fileset = set(files)
    called = set()
    steps, current = [], []
    for line in text.split("\n"):
        if re.match(r"^\s{4,}-\s", line) and current:
            steps.append("\n".join(current))
            current = []
        current.append(line)
    steps.append("\n".join(current))
    for step in steps:
        m = re.search(r"working-directory:\s*(\S+)", step)
        wds = [""]
        if m:
            wd = m.group(1).strip("'\"").rstrip("/")
            # A job that checks the repository out into a subfolder names it first.
            wds = [wd, wd.split("/", 1)[1] if "/" in wd else ""]
        run = step.split("run:", 1)[1] if "run:" in step else ""
        try:
            words = shlex.split(run.replace("|", " "), comments=True)
        except ValueError:
            words = run.split()
        for wd in wds:
            prefix = wd + "/" if wd else ""
            for i, w in enumerate(words):
                for cand in (prefix + w, prefix + w + ".py"):
                    if cand in fileset:
                        called.add(cand)
                if w == "discover" and i >= 2 and words[i - 1] == "unittest":
                    rest = words[i + 1:]
                    start = rest[rest.index("-s") + 1] if "-s" in rest else "."
                    pattern = rest[rest.index("-p") + 1] if "-p" in rest else "test*.py"
                    base = os.path.normpath(prefix + start)
                    base = "" if base == "." else base + "/"
                    called |= {f for f in files if f.startswith(base)
                               and fnmatch.fnmatch(os.path.basename(f), pattern)}
                if w == "--test" and i >= 1 and words[i - 1] == "node":
                    for d in words[i + 1:]:
                        base = os.path.normpath(prefix + d)
                        if any(f.startswith(base + "/") for f in files):
                            called |= {f for f in files if f.startswith(base + "/")
                                       and re.search(r"\.test\.[cm]?js$", f)}
    return called


def orphans(root="."):
    files = tracked(root)
    texts = {}
    for f in files:
        text = read(os.path.join(root, f))
        if text is not None:
            texts[f] = text

    def live_root(g):
        if g.startswith(ROOTS):
            return False
        if g.endswith(".md") and HISTORICAL.search("\n".join(texts[g].split("\n")[:5])):
            return False
        return True

    units = [f for f in files if f.startswith(ROOTS) and os.path.basename(f) not in NOT_UNITS]
    folders = sorted({tool_folder(f) for f in units} - {None})

    named_folders = set()
    for folder in folders:
        pattern = whole(folder.rstrip("/"))
        if any(live_root(g) and not g.startswith(folder) and pattern.search(t)
               for g, t in texts.items()):
            named_folders.add(folder)

    # callers[f]: the files that name unit f.
    callers = {f: set() for f in units}
    for f in units:
        parts = f.split("/")
        name = parts[-1]
        folder = tool_folder(f)
        entry = is_entry_point(f, texts.get(f))
        needles = {f}
        if folder:
            tool = folder.rstrip("/").split("/")[-1]
            needles.add(f[len(folder) - len(tool) - 1:])
        if not entry:
            needles |= {"/".join(parts[i:]) for i in range(1, len(parts) - 1)}
        stem = whole(name[:-3]) if name.endswith(".py") else None
        for g, text in texts.items():
            if g == f or name not in text and not (stem and name[:-3] in text):
                continue
            gdir = os.path.dirname(g)
            local = set(needles)
            if f.startswith(gdir + "/") if gdir else True:
                local.add(f[len(gdir) + 1:] if gdir else f)
            if any(whole(n).search(text) for n in local if name in n):
                callers[f].add(g)
            elif stem and g.endswith(".py") and gdir == os.path.dirname(f) and re.search(
                r"^\s*(from\s+%s\s+import|import\s+%s\b)" % ((re.escape(name[:-3]),) * 2), text, re.M
            ):
                callers[f].add(g)

    for g, text in texts.items():
        if g.startswith(".github/workflows/"):
            for f in workflow_calls(text, files):
                if f in callers:
                    callers[f].add(g)

    live = set()
    for folder in named_folders:
        if folder + "README.md" in texts:
            live.add(folder + "README.md")
    changed = True
    while changed:
        changed = False
        for f in units:
            if f in live:
                continue
            if any(live_root(g) or g in live for g in callers[f]):
                live.add(f)
                changed = True

    out = []
    for folder in folders:
        if folder not in named_folders and folder not in ALLOW:
            out.append((folder, "no live file outside it names the folder"))
    for f in units:
        if f in live or f in ALLOW or any(fnmatch.fnmatch(f, c) for c in CONVENTIONS):
            continue
        if callers[f]:
            why = "named only by files nothing live calls: " + ", ".join(sorted(callers[f]))
        elif is_entry_point(f, texts.get(f)):
            why = "entry point: no workflow, doc, code or script names it"
        else:
            why = "data file: nothing names it by path"
        out.append((f, why))
    return out


def main():
    found = orphans()
    if found:
        print("Files under tools/ or scripts/ without a caller:")
        for f, why in found:
            print(f"  {f}: {why}")
        print("Name each in a workflow, a doc, code or a script that uses it, or delete it.")
        return 1
    print("tool callers check passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
