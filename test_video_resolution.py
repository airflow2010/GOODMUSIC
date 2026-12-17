"""Offline regression tests for video resolution ingestion, migration and play mode."""

import json
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import requests
from bs4 import BeautifulSoup

import backfill_resolutions
import ingestion
from test_support import GuiTests, video_cache
from video_resolution import fetch_resolution, max_resolution


class ResolutionTests(unittest.TestCase):
    def test_quality_labels_and_dimensions(self):
        self.assertEqual(max_resolution([
            {"format_note": "2160p60 HDR", "height": 1600},
            {"qualityLabel": "1080p", "height": 1920},
            {"vcodec": "none", "height": 4320},
            {"format_id": "sb0", "height": 4320},
        ]), 2160)
        self.assertEqual(max_resolution([{"height": 2160, "width": 1080}]), 1080)
        self.assertEqual(max_resolution([{"height": 4320, "width": 7680}]), 4320)
        self.assertIsNone(max_resolution([{}, {"vcodec": "none"}]))

    def test_watch_page_requires_matching_playable_video(self):
        session = Mock()
        player = {
            "videoDetails": {"videoId": "video"},
            "playabilityStatus": {"status": "OK"},
            "streamingData": {"adaptiveFormats": [{"qualityLabel": "2160p"}]},
        }
        response = session.get.return_value
        response.text = "var ytInitialPlayerResponse = " + json.dumps(player) + ";</script>"
        self.assertEqual(fetch_resolution("video", session), 2160)
        self.assertIsNone(fetch_resolution("other", session))
        player["playabilityStatus"]["status"] = "LOGIN_REQUIRED"
        response.text = "var ytInitialPlayerResponse = " + json.dumps(player)
        self.assertIsNone(fetch_resolution("video", session))

    @patch("ingestion.commit_catalog_batch")
    @patch("audio_download.shutil.which", return_value=None)
    @patch("audio_download.yt_dlp.YoutubeDL")
    def test_import_uses_full_list_even_when_downloading_audio(self, ydl, which, bump):
        db = Mock()
        doc = db.collection.return_value.document.return_value
        doc.get.return_value.exists = False
        model = Mock()
        model.models.generate_content.return_value.text = json.dumps({
            "genre": "Pop", "artist": "A", "track": "B", "fidelity": 90, "remarks": "Test",
        })
        extract = ydl.return_value.__enter__.return_value.extract_info

        def download(url, download):
            if download:
                path = Path(ydl.call_args.args[0]["outtmpl"].replace("%(ext)s", "m4a"))
                path.write_bytes(b"audio")
                return {"filepath": str(path)}
            return {"formats": [
                {"format_id": "401", "height": 2160, "acodec": "none", "vcodec": "av1"},
                {"format_id": "140", "vcodec": "none", "acodec": "aac"},
            ]}

        extract.side_effect = download
        result = ingestion.ingest_single_video(db, None, "video", "test", model, model_name="test-model")
        self.assertEqual(model.models.generate_content.call_args.kwargs["model"], "test-model")
        self.assertEqual(result["data"]["ai_model"], "test-model")
        self.assertEqual(result["status"], "added")
        self.assertEqual(db.batch.return_value.create.call_args.args[1]["youtube_max_resolution"], 2160)
        self.assertEqual(extract.call_count, 2)

    @patch("ingestion.commit_catalog_batch")
    @patch("ingestion.predict_genre", return_value=(("Pop", 90, "Test", "A", "B"), None))
    @patch("ingestion.fetch_resolution")
    def test_import_with_audio_only(self, fetch, predict, bump):
        db = Mock()
        db.collection.return_value.document.return_value.get.return_value.exists = False
        fetch.side_effect = [1440, requests.Timeout()]
        result = ingestion.ingest_single_video(db, None, "video", "test")
        self.assertEqual(result["data"]["youtube_max_resolution"], 1440)
        result = ingestion.ingest_single_video(db, None, "other", "test")
        self.assertEqual(result["status"], "added")
        self.assertIsNone(result["data"].get("youtube_max_resolution"))

    @patch("backfill_resolutions.time.sleep")
    @patch("backfill_resolutions.fetch_resolution")
    def test_retry_after(self, fetch, sleep):
        response = Mock(status_code=429, headers={"Retry-After": "120"})
        fetch.side_effect = [requests.HTTPError(response=response), 1080]
        self.assertEqual(backfill_resolutions.lookup("id", Mock()), 1080)
        sleep.assert_called_once_with(120)

    @patch("backfill_resolutions.time.sleep")
    @patch("backfill_resolutions.lookup")
    def test_empty_batch_recovers_without_double_counting(self, lookup, sleep):
        docs = [Mock(id=str(i)) for i in range(25)]
        lookup.side_effect = [None] * 25 + [None, 1080] + [2160] * 25
        results = backfill_resolutions.lookup_group(docs, Mock(), 4, "control")
        self.assertEqual(results, [2160] * 25)
        sleep.assert_any_call(600)
        sleep.assert_any_call(1800)
        self.assertEqual(lookup.call_args_list[25].args[0], "control")

    @patch("backfill_resolutions.time.sleep")
    @patch("backfill_resolutions.lookup")
    def test_unavailable_batch_does_not_block_next_video(self, lookup, sleep):
        db = Mock()
        docs = [Mock(id=str(i)) for i in range(27)]
        for doc in docs:
            doc.to_dict.return_value = {}
        docs[0].to_dict.return_value = {"youtube_max_resolution": 1080}
        db.collection.return_value.select.return_value.stream.return_value = docs
        lookup.side_effect = [None] * 25 + [1080] + [None] * 25 + [2160]
        with patch("backfill_resolutions.commit_catalog_batch") as bump:
            self.assertEqual(backfill_resolutions.backfill(db, Mock()), 25)
            bump.assert_called_once_with(db, db.batch.return_value)
        db.batch.return_value.update.assert_called_once_with(docs[-1].reference, {"youtube_max_resolution": 2160})

    @patch("backfill_resolutions.time.sleep")
    @patch("backfill_resolutions.lookup", return_value=None)
    def test_persistent_outage_stops_after_control_checks(self, lookup, sleep):
        docs = [Mock(id=str(i)) for i in range(25)]
        with self.assertRaisesRegex(RuntimeError, "after retries"):
            backfill_resolutions.lookup_group(docs, Mock(), 4, "control")
        self.assertEqual(lookup.call_count, 28)

    @patch("backfill_resolutions.commit_catalog_batch")
    @patch("backfill_resolutions.lookup")
    def test_backfill_only_updates_missing_successful_results(self, lookup, bump):
        db = Mock()
        docs = [Mock(id=str(i)) for i in range(3)]
        for doc, value in zip(docs, (720, None, None)):
            doc.to_dict.return_value = {"youtube_max_resolution": value} if value else {}
        db.collection.return_value.select.return_value.stream.return_value = docs
        lookup.side_effect = [2160, None, 2160, None]
        backfill_resolutions.backfill(db, Mock(), delay=0, dry_run=True)
        db.batch.assert_not_called()
        bump.assert_not_called()
        self.assertEqual(backfill_resolutions.backfill(db, Mock(), delay=0), 1)
        db.batch.return_value.update.assert_called_once_with(docs[1].reference, {"youtube_max_resolution": 2160})
        bump.assert_called_once_with(db, db.batch.return_value)


class PlayTests(GuiTests):
    def setUp(self):
        super().setUp()
        self.client = self.gui.app.test_client()
        self.videos = [
            {"video_id": "unknown"},
            {"video_id": "hd", "youtube_max_resolution": 1080},
            {"video_id": "uhd", "youtube_max_resolution": 2160, "genre": "Rock"},
            {"video_id": "8k", "youtube_max_resolution": 4320, "genre": "Pop"},
        ]
        cache = video_cache(self.videos)
        self.enterContext(patch.object(self.gui.catalog_cache, "ensure_musicvideos_cache", return_value=cache))
        self.enterContext(patch.object(self.gui.login, "resolve_request_user", return_value={
            "id": "test", "rating_key": "test", "role": "admin",
        }))
        self.enterContext(patch.object(self.gui.login, "touch_user_activity"))
        self.enterContext(patch.object(self.gui, "update_catalog_document", return_value=1))
        with self.client.session_transaction() as session:
            session["_csrf_token"] = "token"

    def playlist(self, response):
        self.assertEqual(response.status_code, 200)
        page = BeautifulSoup(response.data, "html.parser")
        return {o["value"] for o in page.select("#selected_video_id option") if o["value"]}

    def test_play_and_save(self):
        self.assertEqual(self.playlist(self.client.get("/play?include_unrated=true")), {"unknown", "hd", "uhd", "8k"})
        response = self.client.post("/play", data={
            "csrf_token": "token", "include_unrated": "on", "four_k_only": "on",
        })
        self.assertEqual(self.playlist(response), {"uhd", "8k"})
        page = BeautifulSoup(response.data, "html.parser")
        self.assertTrue(page.select_one("#four_k_only").has_attr("checked"))
        form = page.select_one("#rating-form")
        fields = {i["name"]: i["value"] for i in form.select("input[type=hidden]")}
        fields.update(rating_music="3", rating_video="3")
        saved = self.client.post(form["action"], data=fields, follow_redirects=True)
        self.assertEqual(self.playlist(saved), {"uhd", "8k"})
        self.assertEqual(self.playlist(self.client.get(
            "/play?include_unrated=true&four_k_only=true&genre_filter=Rock"
        )), {"uhd"})

    def test_old_flags_and_filter_links_have_no_effect(self):
        self.videos[2]["ratings"] = {"test": {
            "favorite": False, "rejected": True, "rating_music": 4, "rating_video": 3,
            "genre_override": "Pop", "rated_at": 1,
        }}
        response = self.client.get("/play?favorite_only=true&exclude_rejected=true&genre_filter=Pop")
        self.assertEqual(self.playlist(response), {"uhd"})
        self.assertFalse(self.playlist(self.client.get("/play?min_rating_music=5")))
        for page in [response, self.client.get("/rate?video_id=uhd")]:
            self.assertNotIn(b"favorite", page.data)
            self.assertNotIn(b"rejected", page.data)
        form = {"csrf_token": "token", "favorite": "on", "rejected": "on", "genre": "Pop",
                "rating_music": "5", "rating_video": "4"}
        for url in ("/save_rating/uhd", "/save_play_rating/uhd"):
            self.assertEqual(self.client.post(url, data=form).status_code, 302)
            saved = self.gui.update_catalog_document.call_args.args[2]["ratings.test"]
            self.assertEqual(saved, {"rating_music": 5, "rating_video": 4, "genre_override": "Pop",
                                     "rated_at": 1, "updated_at": self.gui.firestore.SERVER_TIMESTAMP})

    def test_export_uses_same_filter(self):
        with patch.object(self.gui, "ingestion_get_youtube_service") as service:
            yt = service.return_value
            yt.playlistItems.return_value.list.return_value.execute.return_value = {"items": []}
            yt.playlistItems.return_value.list_next.return_value = None
            response = self.client.post("/export_playlist", data={
                "csrf_token": "token", "include_unrated": "on", "four_k_only": "on", "playlist_id": "test",
            })
            calls = yt.playlistItems.return_value.insert.call_args_list
            self.assertEqual({call.kwargs["body"]["snippet"]["resourceId"]["videoId"] for call in calls}, {"uhd", "8k"})
            self.assertEqual(self.playlist(self.client.get(response.location)), {"uhd", "8k"})

    def test_quality_visible_in_rate_and_admin(self):
        self.assertIn(b"2160p", self.client.get("/rate?video_id=uhd").data)
        page = BeautifulSoup(self.client.get("/admin/database").data, "html.parser")
        self.assertEqual(page.select_one('td[data-sort="2160"]').text, "2160p")
