#!/usr/bin/env python3
"""Print the planner's workspace packages as cargo arguments.

The planner's packages are the workspace members under crates/core/planner/,
read from `cargo metadata`, so CI's package lists follow the workspace
members without a copy.

    python3 scripts/ci/planner_packages.py -p          # -p asap-types -p ...
    python3 scripts/ci/planner_packages.py --exclude   # --exclude asap-types ...
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PLANNER = ROOT / "crates/core/planner"


def planner_packages() -> list[str]:
    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--format-version", "1", "--no-deps"], cwd=ROOT
        )
    )
    return sorted(
        package["name"]
        for package in metadata["packages"]
        if PLANNER in Path(package["manifest_path"]).parents
    )


def main() -> int:
    if len(sys.argv) != 2 or sys.argv[1] not in ("-p", "--exclude"):
        print("usage: planner_packages.py -p|--exclude", file=sys.stderr)
        return 2
    packages = planner_packages()
    if not packages:
        print("no workspace package under crates/core/planner/", file=sys.stderr)
        return 1
    print(" ".join(f"{sys.argv[1]} {name}" for name in packages))
    return 0


if __name__ == "__main__":
    sys.exit(main())
