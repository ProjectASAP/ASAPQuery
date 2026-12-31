#!/usr/bin/env python3
"""Tests of check_tool_callers.py on small throwaway repositories.

Run from the repository root: python3 -m unittest discover -s scripts/ci -p 'test_*.py'
"""

import os
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_tool_callers  # noqa: E402


class Repo:
    def __init__(self, files):
        self.dir = tempfile.TemporaryDirectory()
        for path, text in files.items():
            full = os.path.join(self.dir.name, path)
            os.makedirs(os.path.dirname(full), exist_ok=True)
            with open(full, "w", encoding="utf-8") as f:
                f.write(text)
        subprocess.run(["git", "init", "-q", self.dir.name], check=True)
        subprocess.run(["git", "-C", self.dir.name, "add", "-A"], check=True)

    def __del__(self):
        self.dir.cleanup()

    def orphans(self):
        return {f for f, _ in check_tool_callers.orphans(self.dir.name)}


TOOL_DOC = {"notes/tools.md": "Run `tools/planner/t/run.py`, see tools/planner/t/README.md.\n"}


class CheckToolCallers(unittest.TestCase):
    def test_a_called_tool_passes(self):
        repo = Repo({**TOOL_DOC, "tools/planner/t/run.py": "print(1)\n"})
        self.assertEqual(repo.orphans(), set())

    def test_a_folder_prefix_does_not_name_a_longer_folder(self):
        repo = Repo({
            "notes/a.md": "Old notes on tools/planner/dag.\n",
            "tools/planner/dag-viewer/server.py": "",
            "tools/planner/dag-viewer/README.md": "Run server.py.\n",
        })
        self.assertIn("tools/planner/dag-viewer/", repo.orphans())

    def test_files_that_only_import_each_other_fail(self):
        repo = Repo({
            **TOOL_DOC,
            "tools/planner/t/run.py": "",
            "tools/planner/t/a.py": "import b\n",
            "tools/planner/t/b.py": "from a import x\n",
        })
        self.assertEqual(repo.orphans(), {"tools/planner/t/a.py", "tools/planner/t/b.py"})

    def test_a_live_script_keeps_its_helper(self):
        repo = Repo({**TOOL_DOC, "tools/planner/t/run.py": "from helper import x\n",
                     "tools/planner/t/helper.py": ""})
        self.assertEqual(repo.orphans(), set())

    def test_a_data_file_is_not_named_by_its_file_name_alone(self):
        files = {**TOOL_DOC, "tools/planner/t/run.py": "", "tools/planner/t/workloads/w.json": "{}"}
        bare = Repo({**files, "src/a.rs": '// reads "w.json"\n'})
        self.assertEqual(bare.orphans(), {"tools/planner/t/workloads/w.json"})
        by_path = Repo({**files, "src/a.rs": '// reads "workloads/w.json"\n'})
        self.assertEqual(by_path.orphans(), set())

    def test_a_name_inside_a_longer_name_does_not_count(self):
        repo = Repo({**TOOL_DOC, "tools/planner/t/run.py": "",
                     "tools/planner/t/app.js": "", "tools/planner/t/README.md": "Loads app.json.\n"})
        self.assertEqual(repo.orphans(), {"tools/planner/t/app.js"})

    def test_only_a_historical_banner_disables_a_doc(self):
        files = {**TOOL_DOC, "tools/planner/t/run.py": ""}
        mention = Repo({**files, "notes/b.md": "# B\n\nThe old test was deleted.\nRun tools/planner/t/x.py.\n",
                        "tools/planner/t/x.py": ""})
        self.assertEqual(mention.orphans(), set())
        banner = Repo({**files, "notes/b.md": "# B\n\n> **Historical.** Kept for reference.\nRun tools/planner/t/x.py.\n",
                       "tools/planner/t/x.py": ""})
        self.assertEqual(banner.orphans(), {"tools/planner/t/x.py"})

    def test_workflow_test_discovery_calls_the_tests(self):
        repo = Repo({
            **TOOL_DOC,
            "tools/planner/t/run.py": "",
            "tools/planner/t/test_run.py": "",
            "tools/planner/t/web/page.test.mjs": "",
            "tools/planner/t/test_other.py": "",
            ".github/workflows/ci.yml": (
                "jobs:\n  a:\n    steps:\n"
                "      - run: python3 -m unittest discover -s tools/planner/t -p 'test_run*.py'\n"
                "      - run: node --test tools/planner/t/web\n"
                "      - name: other\n        working-directory: tools/planner/t\n"
                "        run: python3 -m unittest -v test_other\n"
            ),
        })
        self.assertEqual(repo.orphans(), set())

    def test_a_test_no_workflow_runs_fails(self):
        repo = Repo({**TOOL_DOC, "tools/planner/t/run.py": "", "tools/planner/t/test_run.py": "",
                     ".github/workflows/ci.yml": "jobs:\n  a:\n    steps:\n      - run: python3 -m unittest test_run\n"})
        self.assertEqual(repo.orphans(), {"tools/planner/t/test_run.py"})


if __name__ == "__main__":
    unittest.main()
