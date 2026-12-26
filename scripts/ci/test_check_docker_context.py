"""Tests of check_docker_context.py's Docker ignore matcher."""

import unittest

from check_docker_context import excluded, parse_dockerignore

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
        self.assertFalse(excluded("crates/common/README.md", rules))


if __name__ == "__main__":
    unittest.main()
