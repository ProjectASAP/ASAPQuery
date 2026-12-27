"""Tests of check_docs.py's old-name and prompt checks."""

import unittest

from check_docs import (
    RepoFacts,
    old_name_problems,
    prompt_placement_problems,
    prompt_problems,
    quickstart_flag_problems,
)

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
| `--listen <LISTEN>` | `0.0.0.0:8088` | The address |
"""
PACKAGES = {"asapdb-cli", "asapdb-server"}
PROMPT = "docs/_includes/prompts/example.txt"


QUICKSTART_FLAGS = {"--build", "--port", "--yes", "-h", "--help"}
DOCKERFILE = "FROM rust:1.99.0-slim-bookworm AS build\n"
CARGO_TOML = '[workspace.package]\nedition = "2021"\n'


def exists(path):
    return path in ("docs/user-guide/index.md", "deployment/Dockerfile", "scripts/quickstart.sh")


def problems_of(text, exists=exists, cargo_toml=CARGO_TOML):
    facts = RepoFacts(REFERENCE, PACKAGES, QUICKSTART_FLAGS, DOCKERFILE, cargo_toml, exists)
    return prompt_problems(PROMPT, text, facts)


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


    def test_network_commands_need_an_exact_allowed_command(self):
        """The allowed commands pass only as written, to the end of their code
        span: an appended argument fails. Each other network or cargo command
        fails, including a full path to curl."""
        allowed = (
            "Check `curl --version`.\n"
            "Probe `curl -fsS --max-time 5 $PROMETHEUS_URL/api/v1/status/buildinfo` once.\n"
            "Build with `cargo build --release -p asapdb-cli`.\n"
            "Check docker buildx version and cargo --version.\n"
        )
        self.assertEqual(problems_of(allowed), [])
        cases = {
            "`curl -fsS --max-time 5 $PROMETHEUS_URL/api/v1/status/buildinfo -o out`": "curl",
            "`cargo build --release -p asapdb-cli --features x`": "cargo",
            "`/usr/bin/curl https://example.com`": "curl",
            "`cargo metadata --format-version 1`": "cargo",
            "`cargo tree`": "cargo",
            "`cargo add serde`": "cargo",
            "`docker buildx build -t asapdb .`": "docker buildx build",
            "`docker build -t asapdb .`": "docker build",
            "`docker-compose up`": "docker-compose",
            "`git ls-remote https://example.com/r`": "git ls-remote",
            "`pipx run x`": "pipx",
            "`npx something`": "npx",
            "`yarn add x`": "yarn",
            "`gh repo clone x`": "gh",
            "`go install example.com/x`": "go install",
            "`brew install cmake`": "brew",
            "`apt-get install cmake`": "apt-get",
            "`cargo +nightly install x`": "cargo",
            "`cargo --locked install x`": "cargo",
            "`podman pull x`": "podman",
            "`uvx ruff`": "uvx",
            "`nc -z example.com 80`": "nc",
        }
        for text, named in cases.items():
            problems = problems_of(text)
            self.assertEqual(len(problems), 1, (text, problems))
            self.assertIn(named, problems[0])

    def test_commands_run_by_a_path_are_checked(self):
        """`target/release/asapdb-cli` and `./asapdb-server` are the commands;
        a cargo `-p asapdb-cli` is a package, not a command."""
        self.assertEqual(problems_of("Run `target/release/asapdb-cli plan --out p.json`.\n"), [])
        for text, named in {
            "Run `target/release/asapdb-cli plan --bogus`.": "--bogus",
            "Run `./asapdb-server --bogus`.": "--bogus",
            "Run `target/release/asapdb-cli verify`.": "asapdb-cli verify",
        }.items():
            problems = problems_of(text)
            self.assertEqual(len(problems), 1, (text, problems))
            self.assertIn(named, problems[0])
        self.assertEqual(problems_of("Run `cargo build --release -p asapdb-cli`.\n"), [])

    def test_prose_after_a_command_in_backticks_is_not_a_subcommand(self):
        """`asapdb-cli` in a code span, then prose: no subcommand is read."""
        self.assertEqual(problems_of("If `asapdb-cli` is not on your PATH, build it.\n"), [])

    def test_quickstart_flags_come_from_its_help(self):
        """In prompts and on every page, scripts/quickstart.sh's flags are its --help's."""
        self.assertEqual(problems_of("Next: scripts/quickstart.sh --build source --port 18088 --yes.\n"), [])
        self.assertEqual(len(problems_of("Next: scripts/quickstart.sh --build source --fast.\n")), 1)
        page = "Run `scripts/quickstart.sh --yes`.\n\n```sh\nscripts/quickstart.sh --mode fast\n```\n"
        self.assertEqual(len(quickstart_flag_problems(DOC, page, QUICKSTART_FLAGS)), 1)

    def test_toolchain_and_port_claims_must_hold(self):
        """The Rust version is the Dockerfile's, the claimed absences hold,
        and the stated default port is --listen's."""
        true = (
            "deployment/Dockerfile builds with Rust 1.99; there is no rust-toolchain file and no\n"
            "rust-version in Cargo.toml. The port of asapdb-server (its --listen default, 0.0.0.0:8088).\n"
        )
        self.assertEqual(problems_of(true), [])
        self.assertEqual(len(problems_of("deployment/Dockerfile builds with Rust 1.98.\n")), 1)
        self.assertEqual(len(problems_of("There is no rust-toolchain file.\n", exists=lambda p: True)), 1)
        self.assertEqual(len(problems_of("no rust-version in Cargo.toml", cargo_toml='rust-version = "1.85"\n')), 1)
        self.assertEqual(len(problems_of("asapdb-server (its --listen default, 0.0.0.0:9000).\n")), 1)

    def test_a_missing_extensionless_path_fails(self):
        """Repository paths without an extension are checked too."""
        self.assertEqual(problems_of("Build from deployment/Dockerfile.\n"), [])
        self.assertEqual(len(problems_of("Build from deployment/Dockerfile2.\n")), 1)


if __name__ == "__main__":
    unittest.main()


class PromptPlacementTest(unittest.TestCase):
    """A prompt is quoted in a tip on a published page, never a page of its own."""

    QUOTE = "<!-- include: docs/_includes/prompts/example.txt -->\n```text\nhi\n```\n<!-- end include -->\n"

    def test_a_prompt_quoted_on_a_published_page_passes(self):
        self.assertEqual(prompt_placement_problems([PROMPT], {DOC: self.QUOTE}), [])

    def test_a_prompt_no_published_page_quotes_fails(self):
        self.assertEqual(len(prompt_placement_problems([PROMPT], {DOC: "no prompt here\n"})), 1)
        # A quote outside the published folders does not count.
        self.assertEqual(len(prompt_placement_problems([PROMPT], {"README.md": self.QUOTE})), 1)

    def test_a_link_to_a_prompt_fails(self):
        """A reader follows the tip on the page, not a link to the prompt file."""
        pages = {DOC: self.QUOTE, "README.md": "[prompt](docs/_includes/prompts/example.txt)\n"}
        self.assertEqual(len(prompt_placement_problems([PROMPT], pages)), 1)
