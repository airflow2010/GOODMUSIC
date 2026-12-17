"""Offline regression tests for deployment and application security."""

import unittest
from pathlib import Path


class DeploymentTests(unittest.TestCase):
    def test_build_inputs_are_explicit(self):
        rules = Path(".gcloudignore").read_text()
        self.assertEqual(rules, Path(".dockerignore").read_text())
        self.assertEqual(rules.splitlines()[1], "*")
        dockerfile = Path("Dockerfile").read_text()
        for line in dockerfile.splitlines():
            if line.startswith("COPY "):
                for source in line.split()[1:-1]:
                    self.assertIn("!" + source, rules.splitlines())
                    self.assertTrue(list(Path().glob(source)))
        for name in (".env", "token.pickle", "token.json", "client_secret.json", "cookies.txt", ".git"):
            self.assertNotIn("!" + name, rules)
            self.assertNotIn(name, dockerfile)
