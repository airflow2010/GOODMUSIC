"""Offline regression tests for catalog writes, caching and error handling."""

import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import audio_download
import ingestion
import migrate_ratings
import ratings
import remove_rating_flags
from test_support import GuiTests


class MigrationTests(unittest.TestCase):
    def setUp(self):
        self.db = Mock()
        self.user = self.db.collection.return_value.document.return_value
        self.video = Mock(id="video")
        self.db.collection.return_value.stream.return_value = [self.video]
        self.enterContext(patch.object(migrate_ratings, "init_firestore_db", return_value=self.db))
        self.bump = self.enterContext(patch.object(migrate_ratings, "update_catalog_document"))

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
        data = self.bump.call_args.args[2]
        self.assertIn("rand", data)
        self.assertEqual(data["ratings.custom"]["rated_at"], 1)

    def test_legacy_migration_matches_admin_view_and_preserves_manual_choice(self):
        self.user.get.return_value.to_dict.return_value = {"rating_key": "custom"}
        data = {"date_rated": 1, "genre": "Pop", "favorite": True}
        self.video.to_dict.return_value = data
        self.migrate()
        saved = self.bump.call_args.args[2]["ratings.custom"]
        admin = {"role": "admin", "rating_key": "custom"}
        self.assertNotIn("favorite", saved)
        self.assertNotIn("rejected", saved)
        self.assertEqual(saved, dict(ratings.extract_user_rating(data, admin),
                                     updated_at=migrate_ratings.firestore.SERVER_TIMESTAMP))
        self.assertEqual(ratings.extract_user_rating(data, {"role": "user"}), {})
        self.bump.reset_mock()
        data.update(genre="Jazz", ratings={"custom": saved})
        self.migrate()
        self.bump.assert_not_called()
        self.assertEqual(ratings.effective_genre(data, ratings.extract_user_rating(data, admin)), "Pop")


class RemoveRatingFlagsTests(unittest.TestCase):
    def setUp(self):
        self.db = Mock()
        self.video = Mock()
        self.video.to_dict.return_value = {
            "favorite": False, "rejected": True, "genre": "Pop", "date_rated": 1,
            "ratings": {
                "other": {"favorite": True, "rating_music": 4, "genre_override": "Jazz"},
                "user.key": {"rejected": False, "rated_at": 2, "rating_video": 5},
            },
        }
        clean = Mock()
        clean.to_dict.return_value = {"ratings": {"user": {"rating_music": 3}}}
        self.db.collection.return_value.select.return_value.stream.return_value = [self.video, clean]
        self.commit = self.enterContext(patch.object(remove_rating_flags, "commit_catalog_batch"))

    def test_preview_counts_both_levels_without_writes(self):
        counts = remove_rating_flags.cleanup(self.db)
        self.assertEqual(counts["affected"], 1)
        self.assertEqual(counts["legacy"], 2)
        self.assertEqual(counts["favorite"], 2)
        self.assertEqual(counts["rejected"], 2)
        self.db.batch.assert_not_called()
        self.commit.assert_not_called()

    def test_apply_deletes_only_existing_leaf_fields_with_a_precondition(self):
        remove_rating_flags.cleanup(self.db, apply=True)
        self.db.write_option.assert_called_once_with(last_update_time=self.video.update_time)
        paths = ["favorite", "rejected", "ratings.other.favorite", "ratings.`user.key`.rejected"]
        batch = self.db.batch.return_value
        batch.update.assert_called_once_with(
            self.video.reference, dict.fromkeys(paths, ingestion.firestore.DELETE_FIELD),
            option=self.db.write_option.return_value,
        )
        self.commit.assert_called_once_with(self.db, batch)

    def test_clean_run_requires_no_commit(self):
        self.video.to_dict.return_value = {"ratings": {"user": {"genre_override": "Pop"}}}
        self.assertEqual(remove_rating_flags.cleanup(self.db, apply=True)["affected"], 0)
        self.db.batch.assert_not_called()
        self.commit.assert_not_called()


class FilterTests(unittest.TestCase):
    def test_filters_use_approved_genre_and_keep_choices_from_other_videos(self):
        from werkzeug.datastructures import MultiDict

        filters = ratings.play_filters(MultiDict({"genre_filter": "Pop", "four_k_only": "true"}), False)
        genres = {"Unknown", "Rock"}
        videos = [{"genre": "Rock", "youtube_max_resolution": quality,
                   "ratings": {"key": {"genre_override": genre, "rated_at": 1}}}
                  for quality, genre in [(1080, "Jazz"), (2160, "Pop"), (4320, "Soul")]]
        with patch.object(ratings, "extract_user_rating", wraps=ratings.extract_user_rating) as extract:
            matches = ratings.filter_videos(videos, filters, {"rating_key": "key"}, genres)
            self.assertEqual(extract.call_count, len(videos))
        self.assertEqual([v["genre"] for v in matches], ["Pop"])
        self.assertEqual(ratings.sorted_genres(genres), ["Jazz", "Pop", "Rock", "Soul"])
        self.assertEqual(videos[1]["genre"], "Rock")

    def test_redirect_whitelists_hidden_filters_and_preserves_false(self):
        self.assertEqual(ratings.play_filter_redirect({
            "include_unrated_hidden": "false", "four_k_only_hidden": "true", "next_hidden": "/admin",
            "exclude_rejected_hidden": "true", "favorite_only_hidden": "true",
        }), {"include_unrated": "false", "four_k_only": "true"})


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
        self.assertEqual(self.gui.login.resolve_google_user(self.email)["rating_key"], "custom")
        self.data["status"] = "disabled"
        self.assertIsNone(self.gui.login.resolve_google_user(self.email))
        self.user.set.assert_not_called()

    def test_new_user_created_and_role_change_only_updates_role(self):
        self.user.get.return_value.exists = False
        self.assertEqual(self.gui.login.resolve_google_user(self.email)["role"], "user")
        self.assertIn("created_at", self.user.set.call_args.args[0])
        self.user.get.return_value.exists = True
        with patch.object(self.gui.login, "admin_user", self.email):
            self.assertEqual(self.gui.login.resolve_google_user(self.email)["role"], "admin")
        self.user.set.assert_called_with({"role": "admin"}, merge=True)

    def test_activity_throttled_without_changing_catalog(self):
        with self.gui.app.test_request_context():
            self.gui.login.touch_user_activity({"id": self.email})
            self.gui.login.touch_user_activity({"id": self.email})
        self.user.update.assert_called_once_with({"last_seen_at": self.gui.firestore.SERVER_TIMESTAMP})


class CatalogTests(GuiTests):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.object(self.gui.catalog_cache, "MUSICVIDEOS_CACHE", {
            "videos": None, "by_id": {}, "base_genres": set(), "version": None,
            "loaded_at": 0, "last_version_check": 0,
        }))
        self.read = self.enterContext(patch.object(self.gui.catalog_cache, "read_db_version", return_value=8))
        self.stream = self.db.collection.return_value.stream
        self.doc = Mock(id="video", exists=True)
        self.doc.to_dict.return_value = {"genre": "Pop"}
        self.stream.return_value = [self.doc]

    def get_cache(self):
        return self.gui.catalog_cache.ensure_musicvideos_cache(self.db)

    def test_external_change_seen_after_check_interval(self):
        cache = self.get_cache()
        self.doc.to_dict.return_value = {"genre": "Pop", "youtube_max_resolution": 2160}
        self.read.return_value = 9
        self.assertIs(cache, self.get_cache())
        cache["last_version_check"] = -100
        self.assertEqual(self.get_cache()["by_id"]["video"]["youtube_max_resolution"], 2160)
        self.assertEqual(self.stream.call_count, 2)

    def test_local_rating_and_import_avoid_reload(self):
        self.get_cache()
        with patch.object(self.gui, "update_catalog_document", return_value=9):
            self.gui.save_video_rating("video", {"rating_key": "user"}, {"rating_music": "5", "rating_video": "3"})
        self.gui.catalog_cache.apply_catalog_change("second", 10, new_video={"genre": "Jazz"})
        cache = self.get_cache()
        self.assertEqual(cache["version"], 10)
        self.assertEqual(cache["by_id"]["video"]["ratings"]["user"]["rating_music"], 5)
        self.assertIn("Jazz", cache["base_genres"])
        self.assertEqual(len(cache["videos"]), 2)
        self.stream.assert_called_once()

    def test_version_gap_or_missing_result_requires_reload(self):
        self.get_cache()
        for version in (10, None):
            self.gui.catalog_cache.apply_catalog_change("second", version, new_video={"genre": "Jazz"})
            self.assertIsNone(self.gui.catalog_cache.MUSICVIDEOS_CACHE["version"])
            self.read.return_value += 2
            self.assertEqual(self.get_cache()["version"], self.read.return_value)
        self.assertEqual(self.stream.call_count, 3)

    def test_failed_reload_keeps_previous_snapshot_and_retries(self):
        cache = self.get_cache()
        cache["loaded_at"] = -10000
        self.stream.side_effect = RuntimeError("offline")
        self.assertIs(cache, self.get_cache())
        self.assertEqual(cache["version"], 8)
        self.assertIs(cache, self.get_cache())
        self.assertEqual(self.stream.call_count, 2)
        cache["retry_at"] = 0
        self.stream.side_effect = None
        self.assertIsNot(self.get_cache(), cache)

    def test_unavailable_cold_cache_returns_503(self):
        self.read.side_effect = RuntimeError("offline")
        with patch.object(self.gui.login, "resolve_request_user", return_value={"rating_key": "user"}), \
             patch.object(self.gui.login, "touch_user_activity"):
            for path in ("/rate", "/play", "/admin"):
                self.assertEqual(self.gui.app.test_client().get(path).status_code, 503)

    def test_concurrent_requests_share_one_reload(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event
        started, release = Event(), Event()

        def stream():
            started.set()
            release.wait(2)
            return [self.doc]

        self.stream.side_effect = stream
        with ThreadPoolExecutor(max_workers=4) as pool:
            calls = [pool.submit(self.get_cache) for _ in range(4)]
            self.assertTrue(started.wait(2))
            release.set()
            self.assertTrue(all(call.result()["version"] == 8 for call in calls))
        self.stream.assert_called_once()

    def test_catalog_commit_returns_actual_increment_without_extra_read(self):
        from google.cloud.firestore_v1.types import WriteResult, Value
        batch = self.db.batch.return_value
        batch.commit.return_value = [WriteResult(), WriteResult(
            transform_results=[Value(timestamp_value="2026-01-01T00:00:00Z"), Value(integer_value=9)]
        )]
        self.assertEqual(ingestion.update_catalog_document(self.db, self.doc, {"genre": "Jazz"}), 9)
        batch.update.assert_called_once_with(self.doc, {"genre": "Jazz"})
        batch.set.assert_called_once()
        batch.commit.assert_called_once()
        self.db.collection.return_value.document.return_value.get.assert_not_called()


class DeletionTests(GuiTests):
    def setUp(self):
        super().setUp()
        self.user = Mock()
        self.user.get.return_value.to_dict.return_value = {"rating_key": "custom", "role": "user"}
        self.videos, self.requests = Mock(), Mock()
        self.db.collection.side_effect = {
            "users": Mock(document=Mock(return_value=self.user)),
            "musicvideos": self.videos,
            "import_requests": self.requests,
        }.__getitem__
        self.target, self.other = Mock(), Mock()
        self.target.to_dict.return_value = {"ratings": {"custom": {}, "other": {}}}
        self.other.to_dict.return_value = {"ratings": {"other": {}}}
        self.stream = self.videos.select.return_value.stream
        self.stream.return_value = [self.target, self.other]
        self.requests.where.return_value.select.return_value.stream.return_value = []
        self.invalidate = self.enterContext(patch.object(self.gui.catalog_cache, "invalidate_catalog_cache"))
        self.enterContext(patch.object(self.gui.catalog_cache, "ensure_musicvideos_cache", side_effect=AssertionError))
        self.enterContext(patch.object(self.gui.app.logger, "exception"))

    def test_only_target_field_removed_and_account_deleted_last(self):
        submitted, reviewed = Mock(), Mock()
        self.requests.where.return_value.select.return_value.stream.side_effect = [[submitted], [reviewed]]
        ratings, requests, reviews = Mock(), Mock(), Mock()
        self.db.batch.side_effect = [ratings, requests, reviews]
        self.user.delete.side_effect = lambda **kw: reviews.commit.assert_called_once()
        result = self.gui.delete_user_and_ratings("demo")
        self.assertEqual(result, {"deleted": True, "ratings_removed": 1})
        self.videos.select.assert_called_once_with(["ratings.custom"])
        ratings.update.assert_called_once_with(self.target.reference, {"ratings.custom": self.gui.firestore.DELETE_FIELD})
        self.bump.assert_called_once_with(self.db, ratings)
        self.invalidate.assert_called_once()
        requests.delete.assert_called_once_with(submitted.reference)
        requests.commit.assert_called_once()
        reviews.update.assert_called_once_with(reviewed.reference, {"processed_by": self.gui.firestore.DELETE_FIELD})
        self.user.delete.assert_called_once()

    def test_projection_escapes_special_characters_in_rating_key(self):
        self.user.get.return_value.to_dict.return_value = {"rating_key": "user-2"}
        self.target.to_dict.return_value = {"ratings": {"user-2": {}}}
        result = self.gui.delete_user_and_ratings("demo")
        self.assertTrue(result["deleted"])
        self.videos.select.assert_called_once_with(["ratings.`user-2`"])
        self.db.batch.return_value.update.assert_called_once_with(
            self.target.reference, {"ratings.user-2": self.gui.firestore.DELETE_FIELD})

    def test_failed_commit_can_be_retried_without_stale_cache(self):
        self.bump.side_effect = [RuntimeError("offline"), 42]
        self.assertFalse(self.gui.delete_user_and_ratings("demo")["deleted"])
        self.invalidate.assert_not_called()
        self.user.delete.assert_not_called()
        self.assertTrue(self.gui.delete_user_and_ratings("demo")["deleted"])
        self.assertEqual(self.stream.call_count, 2)
        self.invalidate.assert_called_once()

    def test_partial_batch_failure_keeps_account(self):
        self.stream.return_value = [self.target] * 401
        self.bump.side_effect = [10, RuntimeError("offline")]
        result = self.gui.delete_user_and_ratings("demo")
        self.assertFalse(result["deleted"])
        self.assertEqual(result["ratings_removed"], 400)
        self.invalidate.assert_called_once()
        self.user.delete.assert_not_called()

    def test_request_cleanup_failure_keeps_account(self):
        self.stream.return_value = []
        self.requests.where.return_value.select.return_value.stream.return_value = [Mock()]
        self.db.batch.return_value.commit.side_effect = RuntimeError("offline")
        self.assertFalse(self.gui.delete_user_and_ratings("demo")["deleted"])
        self.user.delete.assert_not_called()
        self.bump.assert_not_called()

    def test_purge_skips_account_changed_since_inactivity_check(self):
        self.user.get.return_value.update_time = 2
        result = self.gui.delete_user_and_ratings("demo", expected_update_time=1)
        self.assertFalse(result["deleted"])
        self.stream.assert_not_called()
        self.user.delete.assert_not_called()

    def test_protected_admin_not_deleted(self):
        self.user.get.return_value.to_dict.return_value = {"role": "admin"}
        self.assertFalse(self.gui.delete_user_and_ratings("demo")["deleted"])
        self.stream.assert_not_called()
        self.user.delete.assert_not_called()


class ImportTests(unittest.TestCase):
    def setUp(self):
        self.ingest = ingestion.ingest_single_video
        self.db = Mock()
        self.ref = self.db.collection.return_value.document.return_value
        self.ref.get.return_value.exists = False
        self.predict = self.enterContext(patch.object(ingestion, "predict_genre",
                                                       return_value=(("Pop", 90, "", "A", "B"), None)))
        self.enterContext(patch.object(ingestion, "fetch_resolution", return_value=2160))

    def test_existing_video_skips_analysis(self):
        self.ref.get.return_value.exists = True
        result = self.ingest(self.db, None, "video", "test")
        self.assertEqual(result["status"], "exists")
        self.predict.assert_not_called()
        self.db.batch.assert_not_called()

    def test_concurrent_create_is_a_duplicate_and_never_replaces(self):
        from google.api_core.exceptions import AlreadyExists
        batch = self.db.batch.return_value
        batch.commit.side_effect = AlreadyExists("concurrent insert")
        result = self.ingest(self.db, None, "video", "test")
        self.assertEqual(result["status"], "exists")
        batch.create.assert_called_once()
        self.ref.set.assert_not_called()
        self.ref.update.assert_not_called()
        batch.commit.assert_called_once()

    def test_other_write_errors_are_not_reported_as_duplicates(self):
        self.db.batch.return_value.commit.side_effect = RuntimeError("offline")
        result = self.ingest(self.db, None, "video", "test")
        self.assertEqual(result["status"], "error")

    def test_audio_abort_uses_code_instead_of_message(self):
        self.predict.return_value = None, "audio_download_failed"
        result = self.ingest(self.db, None, "video", "test")
        self.assertEqual(result["error_code"], "audio_download_failed")
        result["message"] = "changed"
        with patch.object(ingestion, "ingest_single_video", return_value=result) as ingest:
            summary = ingestion.ingest_video_batch(self.db, None, "abcd", "test")
            self.assertTrue(summary["aborted"])
            self.assertEqual(ingest.call_count, 3)
            self.assertEqual(summary["errors"], 3)

    def test_batch_prompt_pacing_and_new_entry_limit(self):
        prompt = Mock(side_effect=[True, False])
        fail = {"status": "error", "error_code": "audio_download_failed"}
        with patch.object(ingestion, "ingest_single_video", side_effect=[
            fail, {"status": "exists"}, {"status": "added"}, fail, fail,
        ]), patch.object(ingestion.time, "sleep") as sleep:
            summary = ingestion.ingest_video_batch(self.db, None, iter("abcd"), "test", max_new_entries=1,
                                                   sleep_between=1, audio_failure_continue_prompt=prompt)
            self.assertEqual(summary, {"added": 1, "errors": 1, "exists": 1, "unavailable": 0, "aborted": False})
            self.assertEqual(sleep.call_count, 2)
            prompt.assert_called_once_with("a")
            summary = ingestion.ingest_video_batch(self.db, None, "ef", "test", audio_failure_continue_prompt=prompt)
            self.assertTrue(summary["aborted"])
            self.assertEqual(summary["errors"], 1)


class AnalysisTests(unittest.TestCase):
    def test_sdk_and_json_responses_share_genre_validation(self):
        import json
        data = dict(genre=" Pop ", fidelity=90, remarks="ok", artist="A", track="T")
        for parsed in (data, ingestion.MusicAnalysis(**data), None):
            response = Mock(parsed=parsed, text="```json\n" + json.dumps(data) + "\n```")
            self.assertEqual(ingestion.parse_music_analysis(response), ("Pop", 90, "ok", "A", "T"))
        data["genre"] = "Unrecognized"
        parts = [Mock(thought=True, text="ignored"), Mock(thought=False, text=json.dumps(data))]
        response = Mock(parsed=None, text=None, candidates=[Mock(content=Mock(parts=parts))])
        self.assertEqual(ingestion.parse_music_analysis(response)[0], "Unknown")
        with self.assertRaises(ValueError):
            ingestion.parse_music_analysis(Mock(parsed=None, text="", candidates=[]))


class AudioTests(unittest.TestCase):
    def setUp(self):
        self.directories = []
        self.download = self.enterContext(patch.object(audio_download, "_attempt_download", side_effect=self.write_audio))

    def write_audio(self, video_id, directory, use_cookies, video_fields):
        self.directories.append(directory)
        (directory / "media.webm.part").write_bytes(b"partial")
        path = directory / "media.webm"
        path.write_bytes(b"audio")
        return str(path), None

    def tearDown(self):
        for directory in self.directories:
            self.assertFalse(directory.exists())

    @patch("audio_download.yt_dlp.YoutubeDL")
    def test_cookie_probe_reads_only_metadata(self, ydl):
        audio_download.probe_youtube_cookies("offline.txt")
        self.assertEqual(ydl.call_args.args[0]["cookiefile"], "offline.txt")
        extract = ydl.return_value.__enter__.return_value.extract_info
        extract.assert_called_once()
        self.assertFalse(extract.call_args.kwargs["download"])

    def test_overlapping_downloads_of_same_video(self):
        with audio_download.download_audio_for_analysis("same") as (first, _):
            with audio_download.download_audio_for_analysis("same") as (second, _):
                self.assertNotEqual(first, second)
            self.assertFalse(Path(second).exists())
            self.assertEqual(Path(first).read_bytes(), b"audio")

    def test_api_failure_leaves_no_files(self):
        model = Mock()
        model.models.generate_content.side_effect = RuntimeError("offline")
        result, error = ingestion.predict_genre(model, "video", "title")
        self.assertIsNone(result)
        self.assertIn("api_error", error)
        model.models.generate_content.assert_called_once()

    def test_missing_or_empty_audio_skips_api(self):
        model = Mock()
        for missing in (True, False):
            def broken(*args):
                path, _ = self.write_audio(*args)
                if missing:
                    Path(path).unlink()
                else:
                    Path(path).write_bytes(b"")
                return path, None

            self.download.side_effect = broken
            self.assertEqual(ingestion.predict_genre(model, "video", "title"), (None, "audio_download_failed"))
        model.models.generate_content.assert_not_called()

    @patch("audio_download.os.path.exists", return_value=True)
    def test_cookie_retry_preserves_size_error(self, exists):
        self.download.side_effect = [(None, "progressive_fallback_too_large"), (None, "audio_download_failed")]
        with audio_download.download_audio_for_analysis("video") as result:
            self.assertEqual(result, (None, "progressive_fallback_too_large"))
        self.assertEqual([call.args[2] for call in self.download.call_args_list], [False, True])


class PlaySaveTests(GuiTests):
    def setUp(self):
        super().setUp()
        self.client = self.gui.app.test_client()
        self.enterContext(patch.object(self.gui.login, "resolve_request_user", return_value={"id": "test"}))
        self.enterContext(patch.object(self.gui.login, "touch_user_activity"))
        self.save = self.enterContext(patch.object(self.gui, "save_video_rating"))
        self.filter = self.enterContext(patch.object(self.gui, "get_filtered_videos_list"))
        with self.client.session_transaction() as session:
            session["_csrf_token"] = "token"

    def post(self, accept="application/json", csrf="token"):
        return self.client.post("/save_play_rating/video", headers={"Accept": accept},
                                data={"csrf_token": csrf, "four_k_only_hidden": "true", "rating_music": "4"})

    def test_json_save_does_not_redirect_or_rebuild_playlist(self):
        response = self.post()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json, {"saved": True})
        self.assertIsNone(response.location)
        self.filter.assert_not_called()
        self.save.assert_called_once()
        self.assertEqual(self.save.call_args.args[2]["rating_music"], "4")

    def test_plain_form_keeps_filter_redirect(self):
        response = self.post("text/html")
        self.assertEqual(response.status_code, 302)
        self.assertIn("four_k_only=true", response.location)

    def test_json_save_still_requires_csrf(self):
        self.assertEqual(self.post(csrf="bad").status_code, 403)
        self.save.assert_not_called()

    def test_json_failures_do_not_expose_details(self):
        for exc, code in [(RuntimeError("private"), 500), (self.gui.ServiceUnavailable(), 503)]:
            self.save.side_effect = exc
            response = self.post()
            self.assertEqual(response.status_code, code)
            self.assertEqual(response.json, {"saved": False})
