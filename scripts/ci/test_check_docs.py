"""Tests of check_docs.py's old-name check."""

import unittest

from check_docs import old_name_problems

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


if __name__ == "__main__":
    unittest.main()
