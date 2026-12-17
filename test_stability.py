"""Offline regression tests for catalog writes, caching and error handling."""

import unittest
from unittest.mock import Mock, patch

import migrate_ratings


class MigrationTests(unittest.TestCase):
    def setUp(self):
        self.db = Mock()
        self.user = self.db.collection.return_value.document.return_value
        self.video = Mock(id="video")
        self.db.collection.return_value.stream.return_value = [self.video]
        self.enterContext(patch.object(migrate_ratings, "init_firestore_db", return_value=self.db))
        self.bump = self.enterContext(patch.object(migrate_ratings, "bump_db_version"))

    def migrate(self, *args):
        with patch("sys.argv", ["migrate_ratings.py", "--admin-user", "demo", *args]):
            migrate_ratings.main()

    def test_dry_run_never_creates_admin_or_writes_ratings(self):
        self.user.get.return_value.exists = False
        self.video.to_dict.return_value = {"date_rated": 1}
        self.migrate("--dry-run", "--add-rand")
        self.user.set.assert_not_called()
        self.video.reference.update.assert_not_called()
        self.bump.assert_not_called()

    def test_dry_run_uses_existing_key_when_checking_legacy_removal(self):
        self.user.get.return_value.to_dict.return_value = {"rating_key": "custom"}
        self.video.to_dict.return_value = {"date_rated": 1, "ratings": {"custom": {"rated_at": 1}}}
        self.migrate("--dry-run", "--remove-legacy", "--add-rand")
        self.user.set.assert_not_called()
        self.video.reference.update.assert_not_called()
        self.bump.assert_not_called()

    def test_normal_migration_preserves_existing_key(self):
        self.user.get.return_value.to_dict.return_value = {"rating_key": "custom"}
        self.video.to_dict.return_value = {"date_rated": 1}
        self.migrate("--add-rand")
        self.user.set.assert_called_once()
        data = self.video.reference.update.call_args.args[0]
        self.assertIn("rand", data)
        self.assertEqual(data["ratings.custom"]["rated_at"], 1)


class GuiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from test_video_resolution import load_test_gui
        cls.gui = load_test_gui()

    def setUp(self):
        self.db = self.enterContext(patch.object(self.gui, "db"))
        self.bump = self.enterContext(patch.object(self.gui, "bump_db_version"))


class AuthenticationTests(GuiTests):
    def setUp(self):
        super().setUp()
        self.user = self.db.collection.return_value.document.return_value
        self.email = "listener@example.com"
        self.data = {"rating_key": "custom", "email": self.email, "role": "user",
                     "status": "active", "auth_provider": "google"}
        self.user.get.return_value.to_dict.return_value = self.data

    def tearDown(self):
        self.bump.assert_not_called()

    def test_existing_user_and_disabled_user_do_not_write(self):
        self.assertEqual(self.gui.resolve_google_user(self.email)["rating_key"], "custom")
        self.data["status"] = "disabled"
        self.assertIsNone(self.gui.resolve_google_user(self.email))
        self.user.set.assert_not_called()

    def test_new_user_created_and_role_change_only_updates_role(self):
        self.user.get.return_value.exists = False
        self.assertEqual(self.gui.resolve_google_user(self.email)["role"], "user")
        self.assertIn("created_at", self.user.set.call_args.args[0])
        self.user.get.return_value.exists = True
        with patch.object(self.gui, "ADMIN_USER", self.email):
            self.assertEqual(self.gui.resolve_google_user(self.email)["role"], "admin")
        self.user.set.assert_called_with({"role": "admin"}, merge=True)

    def test_activity_throttled_without_changing_catalog(self):
        with self.gui.app.test_request_context():
            self.gui.touch_user_activity({"id": self.email})
            self.gui.touch_user_activity({"id": self.email})
        self.user.set.assert_called_once_with({"last_seen_at": self.gui.firestore.SERVER_TIMESTAMP}, merge=True)
