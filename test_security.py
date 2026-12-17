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


class RateTests(GuiTests):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.object(self.gui, "RATE_LIMIT_BUCKETS", {}))
        self.enterContext(patch.object(self.gui, "next_rate_cleanup", 0))
        self.enterContext(patch.object(self.gui, "GOOGLE_AUTH_ENABLED", False))

    def test_limit_is_shared_across_routes_and_ignores_forwarded_headers_locally(self):
        client = self.gui.app.test_client()
        with patch.object(self.gui, "LOGIN_RATE_LIMIT", 1):
            self.assertEqual(client.get("/login/legacy", auth=("tester", "bad")).status_code, 401)
            response = client.get("/rate", auth=("other", "bad"), headers={"X-Forwarded-For": "192.0.2.1"})
            self.assertEqual(response.status_code, 429)
            self.assertGreater(int(response.headers["Retry-After"]), 0)

    def test_concurrent_limit_and_expiry(self):
        from concurrent.futures import ThreadPoolExecutor

        def attempt(_):
            try:
                self.gui.reserve_attempt(("ip", "user"), 5, 60)
                return True
            except self.gui.TooManyRequests:
                return False

        with patch.object(self.gui.time, "monotonic", return_value=100) as clock:
            with ThreadPoolExecutor(max_workers=8) as pool:
                self.assertEqual(sum(pool.map(attempt, range(50))), 5)
            with patch.object(self.gui, "MAX_RATE_KEYS", 2):
                with self.assertRaises(self.gui.TooManyRequests):
                    self.gui.reserve_attempt(("new",), 5, 60)
                clock.return_value += 61
                self.gui.reserve_attempt(("new",), 5, 60)
                self.assertEqual(list(self.gui.RATE_LIMIT_BUCKETS), ["new"])

    def test_successful_logins_do_not_consume_quota(self):
        self.db.collection.return_value.document.return_value.get.return_value.exists = False
        with self.gui.app.test_request_context(headers={"Authorization": "Basic dGVzdGVyOnRlc3Q="}):
            self.assertEqual(self.gui.resolve_request_user()["role"], "admin")
        self.assertFalse(self.gui.RATE_LIMIT_BUCKETS)
