"""Tests of check_docker_context.py's Docker ignore matcher."""

import unittest
from pathlib import Path

from check_docker_context import excluded, needed_files, parse_dockerignore

SOURCE = "crates/core/planner/asap-types/src/accuracy/target/mod.rs"


class DockerignoreMatcherTest(unittest.TestCase):
    def test_any_depth_target_drops_a_source_folder_named_target(self):
        """`**/target` drops a crate's `target` module folder too."""
        self.assertTrue(excluded(SOURCE, parse_dockerignore("**/target\n")))

    def test_root_target_keeps_a_source_folder_named_target(self):
        """`/target` and `target` drop only the root build folder."""
        for pattern in ("/target\n", "target\n"):
            rules = parse_dockerignore(pattern)
            self.assertTrue(excluded("target/debug/asapdb-server", rules))
            self.assertFalse(excluded(SOURCE, rules))

    def test_a_later_exception_keeps_what_an_earlier_pattern_dropped(self):
        """`!pattern` after a pattern keeps the files it names."""
        rules = parse_dockerignore("docs\n!docs/keep.md\n")
        self.assertTrue(excluded("docs/drop.md", rules))
        self.assertFalse(excluded("docs/keep.md", rules))

    def test_star_stays_within_one_path_element(self):
        """`*` does not cross `/`."""
        rules = parse_dockerignore("crates/*.md\n")
        self.assertTrue(excluded("crates/README.md", rules))
        self.assertFalse(excluded("crates/asap-common/README.md", rules))

    def test_double_star_in_the_middle_matches_any_number_of_folders(self):
        """`a/**/b` matches `a/b`, `a/x/b` and `a/x/y/b`, and what is in them."""
        rules = parse_dockerignore("crates/**/fixtures\n")
        for path in ("crates/fixtures/a", "crates/x/fixtures/a", "crates/x/y/fixtures/a"):
            self.assertTrue(excluded(path, rules), path)
        self.assertFalse(excluded("crates/x/fixturesmore/a", rules))

    def test_an_exception_re_includes_a_folder_under_a_dropped_one(self):
        """`!eval/keep` after `eval` keeps the folder and what is in it."""
        rules = parse_dockerignore("eval\n!eval/keep\n")
        self.assertTrue(excluded("eval/drop/a.rs", rules))
        self.assertFalse(excluded("eval/keep/a.rs", rules))
        self.assertFalse(excluded("eval/keep/sub/b.rs", rules))


def package(name, folder, source=None):
    """A package of synthetic `cargo metadata` JSON rooted at /w."""
    return {
        "name": name,
        "source": source,
        "manifest_path": f"/w/{folder}/Cargo.toml",
        "targets": [{"src_path": f"/w/{folder}/src/lib.rs"}],
    }


class NeededFilesTest(unittest.TestCase):
    def test_a_path_dependency_that_is_not_a_member_is_needed(self):
        """A non-member path package (the vendored parser) is needed like a
        member; a registry or git package is not, nor an unrelated file."""
        metadata = {
            "workspace_members": ["asap-common"],
            "packages": [
                package("asap-common", "crates/asap-common"),
                package("metricsql_parser", "crates/core/planner/metricsql_parser"),
                package("serde", "registry/serde", source="registry+https://github.com/rust-lang/crates.io-index"),
            ],
        }
        tracked = [
            "Cargo.toml",
            "crates/asap-common/src/lib.rs",
            "crates/core/planner/metricsql_parser/src/parser/mod.rs",
            "docs/index.md",
        ]
        self.assertEqual(
            needed_files(metadata, tracked, Path("/w")),
            [
                "Cargo.toml",
                "crates/asap-common/src/lib.rs",
                "crates/core/planner/metricsql_parser/src/parser/mod.rs",
            ],
        )


if __name__ == "__main__":
    unittest.main()
