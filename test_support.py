"""Shared offline Flask fixtures for unit tests and the local browser check."""

import importlib
import os
import unittest
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import ingestion


def video_cache(videos):
    return {"videos": videos, "by_id": {v["video_id"]: v for v in videos}}


def load_test_gui():
    exists = os.path.exists

    def without_credentials(path):
        return Path(path).name not in ("cookies.txt", ingestion.CLIENT_SECRETS_FILE) and exists(path)

    with (
        patch.dict(os.environ, ADMIN_USER="tester", ADMIN_PASSWORD="test", FLASK_SECRET_KEY="test",
                   TRUSTED_HOSTS="", TRUSTED_PROXY_HOPS="0", K_SERVICE="", FORCE_HTTPS="0"),
        patch("ingestion.init_firestore_db", return_value=MagicMock(project=None)),
        patch("subprocess.run", return_value=Mock(stdout="v22.0.0")),
        patch("os.path.exists", side_effect=without_credentials),
    ):
        return importlib.import_module("prism-gui")


class GuiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.gui = load_test_gui()

    def setUp(self):
        self.db = self.enterContext(patch.object(self.gui, "db"))
        self.enterContext(patch.object(self.gui.login, "db", self.db))
        self.enterContext(patch.object(self.gui.auth, "RATE_LIMIT_BUCKETS", {}))
        self.bump = self.enterContext(patch.object(self.gui, "commit_catalog_batch"))
