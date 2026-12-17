"""Offline regression tests for deployment and application security."""

import unittest
import json
import os
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

import ingestion
from test_support import GuiTests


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
        self.enterContext(patch.object(self.gui.login, "google_enabled", True))
        self.user = self.db.collection.return_value.document.return_value
        self.email = "listener@example.com"

    def callback(self, verified):
        with self.client.session_transaction() as state:
            state.update(google_attempted=True, _csrf_token="old")
        self.google.authorize_access_token.return_value = {
            "userinfo": {"email": self.email, "email_verified": verified}}
        return self.client.get("/google/callback")

    def test_oauth_config_prefers_local_web_client_and_only_falls_back_when_absent(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(self.gui, "get_gcp_secret") as secret:
            path = Path(folder, "offline.json")
            secret.return_value = json.dumps({"installed": {"client_id": "remote", "client_secret": "value"}})
            with patch.object(self.gui, "CLIENT_SECRET_FILE", path):
                path.write_text(json.dumps({"web": {"client_id": "local", "client_secret": "value"}}))
                self.assertEqual(self.gui.google_client_credentials("test"), ("local", "value"))
                path.write_text("invalid")
                self.assertEqual(self.gui.google_client_credentials("test"), (None, None))
                secret.assert_not_called()
                path.unlink()
                self.assertEqual(self.gui.google_client_credentials("test"), ("remote", "value"))
                secret.assert_called_once_with("CLIENT_SECRET_JSON", "test")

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

    def test_stored_role_cannot_elevate_a_google_session_and_disabled_access_is_revoked(self):
        data = {"auth_provider": "google", "status": "active", "role": "admin"}
        self.user.get.return_value.to_dict.return_value = data
        with self.gui.app.test_request_context():
            self.gui.session["google_user"] = self.email
            self.assertEqual(self.gui.login.resolve_request_user()["role"], "user")
            data["status"] = "disabled"
            self.assertIsNone(self.gui.login.resolve_request_user())
            self.assertNotIn("google_user", self.gui.session)
        self.user.set.assert_not_called()

    def test_logout_requires_post_and_csrf(self):
        with self.client.session_transaction() as state:
            state.update(google_user=self.email, _csrf_token="csrf")
        self.assertEqual(self.client.get("/logout").status_code, 405)
        self.assertEqual(self.client.post("/logout").status_code, 403)
        self.assertEqual(self.client.post("/logout", data={"csrf_token": "csrf"}).status_code, 302)
        with self.client.session_transaction() as state:
            self.assertFalse(state)

    def test_google_sign_in_does_not_replace_a_basic_only_account(self):
        self.user.get.return_value.to_dict.return_value = {"auth_provider": "basic", "status": "active"}
        self.assertEqual(self.callback(True).status_code, 403)
        self.user.set.assert_not_called()

    def test_admin_requires_configured_credentials(self):
        self.user.get.return_value.exists = False
        self.assertIsNone(self.gui.login.resolve_basic_user("tester", "bad"))
        self.assertEqual(self.gui.login.resolve_basic_user("tester", "test")["role"], "admin")


class RateTests(GuiTests):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.object(self.gui.auth, "RATE_LIMIT_BUCKETS", {}))
        self.enterContext(patch.object(self.gui.auth, "next_rate_cleanup", 0))
        self.enterContext(patch.object(self.gui.login, "google_enabled", False))

    def test_limit_is_shared_across_routes_and_ignores_forwarded_headers_locally(self):
        client = self.gui.app.test_client()
        with patch.object(self.gui.auth, "LOGIN_RATE_LIMIT", 1):
            self.assertEqual(client.get("/login/legacy", auth=("tester", "bad")).status_code, 401)
            response = client.get("/rate", auth=("other", "bad"), headers={"X-Forwarded-For": "192.0.2.1"})
            self.assertEqual(response.status_code, 429)
            self.assertGreater(int(response.headers["Retry-After"]), 0)

    def test_concurrent_limit_and_expiry(self):
        from concurrent.futures import ThreadPoolExecutor

        def attempt(_):
            try:
                self.gui.auth.reserve_attempt(("ip", "user"), 5, 60)
                return True
            except self.gui.auth.TooManyRequests:
                return False

        with patch.object(self.gui.time, "monotonic", return_value=100) as clock:
            with ThreadPoolExecutor(max_workers=8) as pool:
                self.assertEqual(sum(pool.map(attempt, range(50))), 5)
            with patch.object(self.gui.auth, "MAX_RATE_KEYS", 2):
                with self.assertRaises(self.gui.auth.TooManyRequests):
                    self.gui.auth.reserve_attempt(("new",), 5, 60)
                clock.return_value += 61
                self.gui.auth.reserve_attempt(("new",), 5, 60)
                self.assertEqual(list(self.gui.auth.RATE_LIMIT_BUCKETS), ["new"])

    def test_successful_logins_do_not_consume_quota(self):
        self.db.collection.return_value.document.return_value.get.return_value.exists = False
        with self.gui.app.test_request_context(headers={"Authorization": "Basic dGVzdGVyOnRlc3Q="}):
            self.assertEqual(self.gui.login.resolve_request_user()["role"], "admin")
        self.assertFalse(self.gui.auth.RATE_LIMIT_BUCKETS)


class InputTests(GuiTests):
    def setUp(self):
        super().setUp()
        self.client = self.gui.app.test_client()
        self.enterContext(patch.object(self.gui.login, "resolve_request_user", return_value={"id": "test", "role": "admin"}))
        self.enterContext(patch.object(self.gui.login, "touch_user_activity"))
        with self.client.session_transaction() as state:
            state["_csrf_token"] = "token"

    def post(self, url, **data):
        return self.client.post(url, data=dict(data, csrf_token="token"))

    def test_video_forms_and_duplicate_removal(self):
        raw = "abcdefghijk,https://youtu.be/abcdefghijk\nhttps://www.youtube.com/shorts/12345678901"
        self.assertEqual(self.gui.validate_import("video_ids", raw), ["abcdefghijk", "12345678901"])
        self.assertEqual(self.gui.validate_import("playlist", "https://youtube.com/watch?v=x&list=PLabc"), "PLabc")
        for value in ("bad", "https://not-youtu.be/abcdefghijk", "abcdefghijk,invalid",
                      ",".join(f"{i:011}" for i in range(51))):
            with self.assertRaises(self.gui.BadRequest):
                self.gui.validate_import("video_ids", value)

    def test_reject_before_starting_import(self):
        with patch.object(self.gui, "ingestion_get_youtube_service") as service, \
                patch.object(self.gui, "imports_restricted", return_value=False) as restricted:
            self.assertEqual(self.post("/admin/import-playlist", playlist_id="PLabc", limit="-1").status_code, 400)
            self.assertEqual(self.post("/admin/import-video", video_ids="bad").status_code, 400)
            self.assertEqual(self.post("/admin/run-scraper", substack_url="https://localhost/archive").status_code, 400)
            self.assertEqual(self.post("/request-import", request_type="video_ids", payload="bad").status_code, 400)
            self.assertEqual(self.post("/request-import", payload="x"*140000).status_code, 413)
            restricted.return_value = True
            for name in ("import-playlist", "import-video", "run-scraper"):
                self.assertEqual(self.post("/admin/" + name).status_code, 403)
            service.assert_not_called()
        self.db.batch.assert_not_called()

    def test_publication_redirects_and_nonpublic_addresses_are_blocked(self):
        from scrape_to_firestore import publication_get
        client = Mock()
        url = "https://goodmusic.substack.com/p/article"
        with patch("socket.getaddrinfo", return_value=[(0, 0, 0, "", ("127.0.0.1", 443))]) as dns:
            for bad in (url, "https://example.test/p", "http://goodmusic.substack.com", "https://user@a.substack.com"):
                with self.assertRaises(ValueError):
                    publication_get(client, bad)
            client.get.assert_not_called()
            dns.return_value = [(0, 0, 0, "", ("8.8.8.8", 443))]
            client.get.return_value.status_code = 302
            with self.assertRaises(ValueError):
                publication_get(client, url)
            client.get.assert_called_once_with(url, timeout=20, allow_redirects=False)

    def test_invalid_ratings_never_write(self):
        with patch.object(self.gui.catalog_cache, "get_cached_video", return_value={"genre": "Pop"}) as video:
            for invalid in ("0", "6", "NaN", "1.5"):
                self.assertEqual(self.post("/save_rating/id", rating_video="3", rating_music=invalid).status_code, 400)
            self.assertEqual(self.post("/save_play_rating/id", rating_video="3", rating_music="4",
                                       genre="x"*129).status_code, 400)
            video.return_value = None
            self.assertEqual(self.post("/save_rating/id").status_code, 404)
        self.db.batch.assert_not_called()


class ErrorTests(GuiTests):
    def setUp(self):
        super().setUp()
        self.client = self.gui.app.test_client()
        self.user = self.enterContext(patch.object(self.gui.login, "resolve_request_user", return_value={
            "id": "test", "role": "admin", "rating_key": "test"}))
        self.enterContext(patch.object(self.gui.login, "touch_user_activity"))
        with self.client.session_transaction() as state:
            state["_csrf_token"] = "token"

    def test_api_does_not_redirect_or_expose_exceptions(self):
        self.user.return_value = None
        self.assertEqual(self.client.get("/api/youtube_info").status_code, 401)
        self.user.return_value = {"id": "test", "role": "admin"}
        with patch.object(self.gui, "ingestion_get_youtube_service", side_effect=RuntimeError("sensitive")), \
                self.assertLogs(self.gui.app.logger, level="ERROR") as logs:
            response = self.client.get("/api/youtube_info")
            self.assertEqual(response.status_code, 500)
            self.assertNotIn("sensitive", response.text + str(logs.output))

    def test_stream_hides_diagnostics(self):
        with patch.object(self.gui, "imports_restricted", return_value=False), \
                patch.object(self.gui, "ingestion_get_youtube_service"), patch.object(self.gui, "init_ai_model"), \
                patch.object(ingestion, "ingest_single_video", side_effect=RuntimeError("sensitive")):
            response = self.client.post("/admin/import-video", data={"video_ids": "12345678901", "csrf_token": "token"})
            self.assertIn("interrupted", response.text)
            self.assertNotIn("sensitive", response.text)

    def test_both_web_imports_limit_input_and_publish_only_new_videos(self):
        for path, data in [
            ("video", {"video_ids": "12345678901,23456789012"}),
            ("playlist", {"playlist_id": "PLabc", "limit": "2"}),
        ]:
            with (
                self.subTest(path=path),
                patch.object(self.gui, "imports_restricted", return_value=False),
                patch.object(self.gui, "ingestion_get_youtube_service"),
                patch.object(self.gui, "init_ai_model") as model,
                patch.object(self.gui, "fetch_playlist_video_ids", return_value=["12345678901", "23456789012", "other"]),
                patch.object(ingestion, "ingest_single_video", side_effect=[
                    {"status": "exists"}, {"status": "added", "data": {"genre": "Pop"}, "version": 9}
                ]) as ingest,
                patch.object(self.gui.catalog_cache, "apply_catalog_change") as apply,
            ):
                response = self.client.post(f"/admin/import-{path}", data=dict(data, csrf_token="token"))
                self.assertIn("1 added, 1 existing, 0 unavailable, 0 errors.", response.text)
                self.assertEqual(ingest.call_count, 2)
                model.assert_called_once()
                apply.assert_called_once_with("23456789012", 9, new_video={"genre": "Pop"})

    def test_index_diagnostics_remain_admin_only(self):
        error = RuntimeError("requires an index https://console.firebase.google.com/project/secret")
        with self.gui.app.test_request_context(), patch.object(self.gui, "current_user") as user:
            user.return_value = {"role": "user"}
            self.assertNotIn("secret", str(self.gui.extract_index_error_info(error)))
            user.return_value = {"role": "admin"}
            self.assertIn("link", self.gui.extract_index_error_info(error))
            self.assertNotIn("raw", self.gui.extract_index_error_info(error))


class CredentialTests(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(folder, "token.json")
        self.enterContext(patch.dict(os.environ))
        os.environ.pop("K_SERVICE", None)
        self.enterContext(patch.object(ingestion, "_cloud_credentials", None))
        self.build = self.enterContext(patch.object(ingestion, "build"))
        self.secret = self.enterContext(patch.object(ingestion, "get_gcp_secret"))
        self.enterContext(patch.object(ingestion, "resolve_project_id", return_value="offline"))
        self.refresh = self.enterContext(patch.object(ingestion.Credentials, "refresh", autospec=True))
        self.creds = ingestion.Credentials("access", refresh_token="refresh", client_id="id", client_secret="secret")
        self.creds.expiry = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(hours=1)

    def test_roundtrip_restrictive_permissions_and_atomic_failure(self):
        ingestion.save_youtube_token(self.creds, self.path)
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
        ingestion.get_youtube_service(self.path)
        self.assertEqual(self.build.call_args.kwargs["http"].credentials.token, "access")
        self.refresh.assert_not_called()
        self.creds.token = "new"
        with patch("os.replace", side_effect=OSError), self.assertRaises(OSError):
            ingestion.save_youtube_token(self.creds, self.path)
        self.assertEqual(json.loads(self.path.read_text())["token"], "access")
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])
        self.secret.assert_not_called()

    def test_missing_corrupt_or_revoked_token_fails_closed(self):
        for data in ("", "broken", "{}", "[]"):
            self.path.write_text(data)
            self.assertIsNone(ingestion.get_youtube_service(self.path))
        self.creds.expiry = None
        ingestion.save_youtube_token(self.creds, self.path)
        self.refresh.side_effect = ValueError()
        self.assertIsNone(ingestion.get_youtube_service(self.path))
        self.build.assert_not_called()
        self.secret.assert_not_called()

    def test_cloud_refresh_once_across_threads_and_no_disk_write(self):
        from concurrent.futures import ThreadPoolExecutor

        def refresh(creds, request):
            creds.token = "renewed"
            creds.expiry = self.creds.expiry

        os.environ["K_SERVICE"] = "test"
        self.secret.return_value = self.creds.to_json(strip=["expiry"])
        self.refresh.side_effect = refresh
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(ingestion.get_youtube_service, [self.path] * 8))
        self.secret.assert_called_once_with("YOUTUBE_TOKEN_JSON", "offline")
        self.refresh.assert_called_once()
        self.assertEqual(self.build.call_count, 8)
        self.assertFalse(self.path.exists())

    def test_automatic_refresh_during_long_imports_is_serialized(self):
        from concurrent.futures import ThreadPoolExecutor
        import time

        def refresh(creds, request):
            time.sleep(0.01)
            creds.expiry = self.creds.expiry
            creds.token = "renewed"

        self.refresh.side_effect = refresh
        creds = ingestion.parse_youtube_token(self.creds.to_json(strip=["expiry"]))
        with ThreadPoolExecutor(max_workers=4) as pool:
            calls = [pool.submit(creds.before_request, Mock(), "GET", "https://example.test", {})
                     for _ in range(4)]
            for call in calls:
                call.result()
        self.refresh.assert_called_once()

    def test_explicit_migration_keeps_original_and_refuses_overwrite(self):
        import pickle
        import youtube_credentials
        source = self.path.with_suffix(".pickle")
        original = pickle.dumps(self.creds)
        source.write_bytes(original)
        with patch("sys.argv", ["tool", "--trusted-pickle", str(source)]), \
                patch.object(youtube_credentials, "TOKEN_FILE", self.path), \
                patch.object(youtube_credentials, "save_youtube_token",
                             side_effect=lambda creds: ingestion.save_youtube_token(creds, self.path)):
            youtube_credentials.main()
            with self.assertRaises(SystemExit):
                youtube_credentials.main()
        self.assertEqual(source.read_bytes(), original)
        self.assertEqual(json.loads(self.path.read_text())["refresh_token"], "refresh")
        self.secret.assert_not_called()


class NetworkTests(GuiTests):
    @patch("ingestion.time.sleep")
    def test_reads_back_off_on_timeout_and_retry_after(self, sleep):
        import requests
        response = Mock(status_code=503, headers={"Retry-After": "9"})
        operation = Mock(side_effect=[requests.Timeout(), requests.HTTPError(response=response), "ok"])
        self.assertEqual(ingestion.retry_read(operation), "ok")
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 9])
        for status, delay in [(403, "1"), (429, "120")]:
            response.status_code = status
            response.headers["Retry-After"] = delay
            operation = Mock(side_effect=requests.HTTPError(response=response))
            with self.assertRaises(requests.HTTPError):
                ingestion.retry_read(operation)
            operation.assert_called_once()

    @patch("ingestion.time.sleep")
    def test_generation_only_retries_explicit_quota_rejection(self, sleep):
        model = Mock()
        quota = RuntimeError()
        quota.code = 429
        quota.response = Mock(headers={"Retry-After": "20"})
        model.models.generate_content.side_effect = [quota, "ok"]
        self.assertEqual(ingestion.generate_content(model, contents="test"), "ok")
        sleep.assert_called_once_with(20)
        model.models.generate_content.reset_mock()
        model.models.generate_content.side_effect = TimeoutError("429")
        with self.assertRaises(TimeoutError):
            ingestion.generate_content(model)
        model.models.generate_content.assert_called_once()

    def test_disconnect_reaps_only_new_scraper(self):
        import subprocess
        import sys
        children = []
        popen = subprocess.Popen

        def start(*args, **kwargs):
            children.append(popen(*args, **kwargs))
            return children[-1]

        script = "import time; print('[1/2] Processing test', flush=True); time.sleep(20)"
        with patch.object(self.gui.subprocess, "Popen", side_effect=start):
            stream = self.gui.scraper_progress([sys.executable, "-c", script])
            try:
                self.assertEqual(next(stream), "Processing post 1 of 2\n")
            finally:
                stream.close()
            self.assertIsNotNone(children[0].returncode)
            self.assertTrue(children[0].stdout.closed)

    def test_scraper_hides_raw_output(self):
        import sys
        lines = list(self.gui.scraper_progress([sys.executable, "-c", "print('private')"]))
        self.assertEqual(lines, ["Import completed.\n"])

    def test_ambiguous_playlist_insert_is_not_replayed(self):
        client = self.gui.app.test_client()
        with client.session_transaction() as state:
            state["_csrf_token"] = "token"
        with patch.object(self.gui.login, "resolve_request_user", return_value={"id": "test", "role": "admin"}), \
                patch.object(self.gui.login, "touch_user_activity"), \
                patch.object(self.gui, "get_filtered_videos_list", return_value=([{"video_id": "id"}], None)), \
                patch.object(self.gui, "ingestion_get_youtube_service") as service:
            items = service.return_value.playlistItems.return_value
            items.list.return_value.execute.return_value = {"items": []}
            items.list_next.return_value = None
            items.insert.return_value.execute.side_effect = TimeoutError("private")
            response = client.post("/export_playlist", data={"csrf_token": "token", "playlist_id": "PLabc"})
            self.assertIn("Stopped", response.location)
            self.assertNotIn("private", response.location)
            items.insert.return_value.execute.assert_called_once()


class RouteTests(GuiTests):
    def setUp(self):
        super().setUp()
        self.client = self.gui.app.test_client()
        self.identity = self.enterContext(patch.object(self.gui.login, "resolve_request_user", return_value=None))
        self.enterContext(patch.object(self.gui.login, "touch_user_activity"))
        self.video = {"video_id": "test", "genre": "Pop", "youtube_max_resolution": 2160}
        self.enterContext(patch.object(self.gui.catalog_cache, "ensure_musicvideos_cache", return_value={
            "videos": [self.video], "by_id": {"test": self.video}}))
        self.enterContext(patch.object(self.gui.login, "google_enabled", False))
        self.user = {"id": "listener", "role": "user", "rating_key": "test"}
        self.admin = dict(self.user, role="admin")

    def test_access_and_csrf_for_every_protected_route(self):
        public = {"static", "index", "login_google", "auth_google_callback", "login_legacy", "privacy", "tos"}
        admin = {"admin_database", "update_import_request", "delete_user", "purge_inactive_users",
                 "api_youtube_info", "export_playlist", "import_playlist", "import_video", "run_scraper"}
        for rule in self.gui.app.url_map.iter_rules():
            if rule.endpoint in public:
                continue
            path = rule.rule.replace("<string:video_id>", "test").replace("<string:request_id>", "request")
            for method in {"GET", "POST"} & rule.methods:
                with self.subTest(path=path, method=method):
                    self.identity.return_value = None
                    if rule.endpoint != "logout":
                        self.assertEqual(self.client.open(path, method=method).status_code, 401)
                    if rule.endpoint in admin:
                        self.identity.return_value = self.user
                        self.assertEqual(self.client.open(path, method=method).status_code, 403)
                    if method == "POST":
                        self.identity.return_value = self.admin
                        for form in ({}, {"csrf_token": "wrong"}, {"csrf_token": "ü"}):
                            self.assertEqual(self.client.post(path, data=form).status_code, 403)
        self.db.batch.assert_not_called()

    def test_headers_and_untrusted_source(self):
        from bs4 import BeautifulSoup
        self.identity.return_value = self.user
        self.video["source"] = "file:///local"
        for path in ("/rate", "/play?include_unrated=true"):
            response = self.client.get(path, base_url="https://prism.test")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.headers["X-Content-Type-Options"], "nosniff")
            self.assertEqual(response.headers["X-Frame-Options"], "DENY")
            self.assertIn("no-store", response.headers["Cache-Control"])
            self.assertIn("Strict-Transport-Security", response.headers)
            self.assertEqual(response.headers["Referrer-Policy"], "strict-origin-when-cross-origin")
            page = BeautifulSoup(response.data, "html.parser")
            self.assertFalse(page.select('a[href^="file:"]'))
            nonce = page.select_one("script[nonce]")["nonce"]
            self.assertIn("nonce-" + nonce, response.headers["Content-Security-Policy-Report-Only"])
        self.assertTrue(self.gui.is_web_url("https://goodmusic.substack.com/"))
        self.assertFalse(self.gui.is_web_url("manual-import"))

    def test_script_settings_are_escaped_as_data(self):
        from bs4 import BeautifulSoup
        self.identity.return_value = self.user
        value = '"><script>alert(1)</script>'
        with patch.object(self.gui, "GOOGLE_CLIENT_ID", value):
            page = BeautifulSoup(self.client.get("/play?include_unrated=true").data, "html.parser")
        self.assertEqual(page.select_one("script[data-client-id]")["data-client-id"], value)
        self.assertFalse(page.select("script:not([src])"))

    def test_approved_genre_survives_reclassification_and_only_differences_are_marked(self):
        from bs4 import BeautifulSoup
        self.identity.return_value = self.admin
        form = {"genre": "Pop", "rating_music": "4", "rating_video": "3"}
        with patch.object(self.gui, "update_catalog_document", return_value=3) as write, \
                patch.object(self.gui.catalog_cache, "apply_catalog_change"):
            self.gui.save_video_rating("test", self.admin, form)
        approved = write.call_args.args[2]["ratings.test"]
        self.assertEqual(approved["genre_override"], "Pop")
        self.video["ratings"] = {"test": approved}
        for genre, highlighted in [("Pop", False), (" pop ", False), ("Rock", True), ("Pop", False)]:
            self.video["genre"] = genre
            page = BeautifulSoup(self.client.get("/admin/database").data, "html.parser")
            cell = page.select_one('td[data-label="genre"]')
            self.assertEqual(cell.text, "Pop")
            self.assertEqual("db-genre-overridden" in cell.get("class", []), highlighted)
