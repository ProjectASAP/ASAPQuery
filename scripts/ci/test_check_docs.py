"""Tests of check_docs.py's old-name and prompt checks."""

import unittest

from check_docs import old_name_problems, prompt_problems

# Any page under docs/.
DOC = "docs/user-guide/getting-started/installation.md"


class OldNamesTest(unittest.TestCase):
    def test_the_old_image_and_product_names_fail(self):
        """`asap-backend` anywhere, bare ASAPQuery-backend in docs/ or deployment/."""
        self.assertEqual(len(old_name_problems("deployment/docker-compose.yml", "    image: asap-backend\n")), 1)
        self.assertEqual(len(old_name_problems("scripts/run.sh", "docker run asap-backend\n")), 1)
        self.assertEqual(len(old_name_problems(DOC, "as ASAPQuery-backend stores it\n")), 1)

    def test_links_to_the_old_repository_and_other_folders_pass(self):
        """The old repository's URL and `#N` references stay; code outside docs/ may say it."""
        for text in (
            "[ASAPQuery-backend](https://github.com/ProjectASAP/ASAPQuery-backend)\n",
            "see ProjectASAP/ASAPQuery-backend#1020\n",
        ):
            self.assertEqual(old_name_problems(DOC, text), [])
        self.assertEqual(old_name_problems("asap-integration-tests/tests/crate_graph.rs", "//! ASAPQuery-backend):\n"), [])
        self.assertEqual(old_name_problems(DOC, "image: asapdb\n"), [])


# A CLI reference with one subcommand and its flags.
REFERENCE = """## `asapdb-cli plan`

| `--workload <WORKLOAD>` |  | The workload |
| `--out <OUT>` |  | The plan |

## `asapdb-server`

| `--plan <PLAN>` |  | The plan |
"""
PROMPT = "docs/prompts/example.md"


def exists(path):
    return path == "docs/user-guide/index.md"


class PromptsTest(unittest.TestCase):
    def test_known_commands_flags_and_paths_pass(self):
        text = (
            "Run `asapdb-cli plan --workload w.json --out plan.json`, then\n"
            "    asapdb-server --plan plan.json\n"
            "Read docs/user-guide/index.md. Build `asapdb-cli` if it is missing.\n"
        )
        self.assertEqual(prompt_problems(PROMPT, text, REFERENCE, exists), [])

    def test_an_unknown_subcommand_flag_or_path_fails(self):
        """Each mistake is one problem naming what is missing."""
        cases = {
            "Run `asapdb-cli verify --plan plan.json`.": "asapdb-cli verify",
            "Run `asapdb-cli plan --workload w.json --reprot r.json`.": "--reprot",
            "    asapdb-server --plan p.json \\\n      --no-such-flag\n": "--no-such-flag",
            "Read docs/user-guide/missing.md first.": "docs/user-guide/missing.md",
        }
        for text, named in cases.items():
            problems = prompt_problems(PROMPT, text, REFERENCE, exists)
            self.assertEqual(len(problems), 1, (text, problems))
            self.assertIn(named, problems[0])


if __name__ == "__main__":
    unittest.main()
