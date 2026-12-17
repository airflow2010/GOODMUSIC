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
