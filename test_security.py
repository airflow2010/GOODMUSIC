"""Offline regression tests for deployment and application security."""

import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from test_stability import GuiTests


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


class LoginTests(GuiTests):
    def setUp(self):
        super().setUp()
        self.client = self.gui.app.test_client()
        self.google = self.enterContext(patch.object(self.gui, "google"))
        self.enterContext(patch.object(self.gui, "GOOGLE_AUTH_ENABLED", True))
        self.user = self.db.collection.return_value.document.return_value
        self.email = "listener@example.com"

    def callback(self, verified):
        with self.client.session_transaction() as state:
            state.update(google_attempted=True, _csrf_token="old")
        self.google.authorize_access_token.return_value = {
            "userinfo": {"email": self.email, "email_verified": verified}}
        return self.client.get("/google/callback")

    def test_denied_or_unverified_login_never_creates_session(self):
        for value in (None, False, "false", 1):
            self.assertEqual(self.callback(value).status_code, 403)
        self.user.get.assert_not_called()
        self.user.get.return_value.to_dict.return_value = {"status": "disabled"}
        self.assertEqual(self.callback(True).status_code, 403)
        self.google.authorize_access_token.side_effect = ValueError("state")
        self.assertEqual(self.callback(True).status_code, 403)
        self.user.set.assert_not_called()
        with self.client.session_transaction() as state:
            self.assertNotIn("google_user", state)

    def test_success_rotates_session_and_deleted_account_stays_deleted(self):
        self.user.get.return_value.exists = False
        self.assertEqual(self.callback(True).status_code, 302)
        with self.client.session_transaction() as state:
            self.assertNotIn("_csrf_token", state)
            self.assertEqual(state["google_user"], self.email)
        self.user.set.assert_called_once()
        self.assertEqual(self.client.get("/admin").status_code, 403)
        self.user.set.assert_called_once()
        self.user.update.assert_not_called()

    def test_logout_requires_post_and_csrf(self):
        with self.client.session_transaction() as state:
            state.update(google_user=self.email, _csrf_token="csrf")
        self.assertEqual(self.client.get("/logout").status_code, 405)
        self.assertEqual(self.client.post("/logout").status_code, 403)
        self.assertEqual(self.client.post("/logout", data={"csrf_token": "csrf"}).status_code, 302)
        with self.client.session_transaction() as state:
            self.assertFalse(state)

    def test_admin_requires_configured_credentials(self):
        self.user.get.return_value.exists = False
        self.assertIsNone(self.gui.resolve_basic_user("tester", "bad"))
        self.assertEqual(self.gui.resolve_basic_user("tester", "test")["role"], "admin")
