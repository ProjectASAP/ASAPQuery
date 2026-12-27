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


# A CLI reference with the command, one subcommand and their flags.
REFERENCE = """## `asapdb-cli`

| `--version` |  | The version |

## `asapdb-cli plan`

| `--workload <WORKLOAD>` |  | The workload |
| `--out <OUT>` |  | The plan |
| `--report <REPORT>` |  | The report |

## `asapdb-server`

| `--plan <PLAN>` |  | The plan |
"""
PACKAGES = {"asapdb-cli", "asapdb-server"}
PROMPT = "docs/prompts/example.md"


def exists(path):
    return path == "docs/user-guide/index.md"


def problems_of(text):
    return prompt_problems(PROMPT, text, REFERENCE, PACKAGES, exists)


class PromptsTest(unittest.TestCase):
    def test_known_commands_flags_packages_and_paths_pass(self):
        text = (
            "Run `asapdb-cli plan --workload w.json --out plan.json`, then\n"
            "    asapdb-server --plan plan.json\n"
            "Read docs/user-guide/index.md. Check `asapdb-cli --version`.\n"
            "If `asapdb-cli` is missing, run `cargo build --release -p asapdb-cli`.\n"
        )
        self.assertEqual(problems_of(text), [])

    def test_each_mistake_fails(self):
        """Each mistake is one problem naming what is wrong."""
        cases = {
            "Run `asapdb-cli verify --plan plan.json`.": "asapdb-cli verify",
            "Run `asapdb-cli plan --workload w.json --reprot r.json`.": "--reprot",
            # A whole flag token: `--report_json` is not `--report`.
            "Run `asapdb-cli plan --report_json r.json`.": "--report_json",
            # A flag of `asapdb-cli` alone.
            "Run `asapdb-cli --verbose`.": "--verbose",
            "    asapdb-server --plan p.json \\\n      --no-such-flag\n": "--no-such-flag",
            "Read docs/user-guide/missing.md first.": "docs/user-guide/missing.md",
            "Fetch it with `curl -O https://example.com/x`.": "curl",
            "Run `wget https://example.com/x`.": "wget",
            "Run `pip install mkdocs`.": "pip install",
            "Run `git clone https://example.com/r`.": "git clone",
        }
        for text, named in cases.items():
            problems = problems_of(text)
            self.assertEqual(len(problems), 1, (text, problems))
            self.assertIn(named, problems[0])

    def test_cargo_commands(self):
        """Only the documented build is allowed, and its packages must exist."""
        # Another package: unknown, and not the allowed build.
        problems = problems_of("Run `cargo build --release -p asapdb-clii`.")
        self.assertEqual(len(problems), 2, problems)
        self.assertIn("asapdb-clii", problems[0])
        # A cargo command that installs from crates.io.
        problems = problems_of("Run `cargo install ripgrep`.")
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("cargo install ripgrep", problems[0])


if __name__ == "__main__":
    unittest.main()
