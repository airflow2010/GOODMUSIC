"""Offline Playwright smoke test. All requests go to Flask's test client or local stubs."""

import os
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

import ingestion
from test_support import load_test_gui, video_cache


def run(browser, width):
    gui = load_test_gui()
    google = Mock()
    google.authorize_redirect.side_effect = lambda url, **kwargs: gui.redirect("/google/callback")
    google.authorize_access_token.return_value = {"userinfo": {"email": "test@example.com", "email_verified": True}}
    db = Mock()
    doc = db.collection.return_value.document.return_value
    doc.get.return_value.to_dict.return_value = {
        "auth_provider": "google", "role": "admin", "status": "active", "rating_key": "test",
    }
    db.collection.return_value.stream.return_value = []
    db.collection.return_value.where.return_value.stream.return_value = []
    videos = [
        {"video_id": name, "youtube_max_resolution": quality, "genre": "Pop", "artist": name}
        for name, quality in (("hd", 1080), ("uhd", 2160), ("8k", 4320))
    ]
    cache = video_cache(videos)
    client = gui.app.test_client()
    errors, exported, saves = [], [], []
    origin = "https://prism.test"

    def capture(name):
        directory = os.getenv("SCREENSHOT_DIR")
        if directory:
            path = Path(directory) / f"{width}-{name}.png"
            path.parent.mkdir(parents=True, exist_ok=True)
            page.mouse.move(0, 0)
            page.screenshot(path=path, full_page=True, animations="disabled")

    def handle(route):
        req = route.request
        url = urlsplit(req.url)
        if req.url == "https://www.youtube.com/iframe_api":
            return route.fulfill(content_type="text/javascript", body="""
                window.YT = {Player: function(id, config) {
                    this.node = document.getElementById(id);
                    this.video = config.videoId;
                }};
                onYouTubeIframeAPIReady();
            """)
        if req.url == "https://accounts.google.com/gsi/client":
            return route.fulfill(content_type="text/javascript", body="""
                window.google = {accounts: {oauth2: {initTokenClient: () => ({
                    requestAccessToken() { this.callback({access_token: "offline"}); }
                })}}};
            """)
        if url.hostname == "www.googleapis.com":
            if req.method == "OPTIONS":
                return route.fulfill(headers={
                    "Access-Control-Allow-Origin": origin, "Access-Control-Allow-Headers": "authorization,content-type",
                    "Access-Control-Allow-Methods": "GET, POST",
                })
            items = []
            if req.method == "POST":
                exported.append(req.post_data_json["snippet"]["resourceId"]["videoId"])
            elif url.path.endswith("/playlists"):
                items = [{"id": "PLtest", "snippet": {"title": "Offline"}}]
            elif url.path.endswith("/channels"):
                items = [{"snippet": {"title": "Offline"}}]
            return route.fulfill(headers={"Access-Control-Allow-Origin": origin}, json={"items": items})
        if url.hostname == "fonts.googleapis.com":
            return route.fulfill(content_type="text/css", body="")
        if url.hostname != "prism.test":
            errors.append("Unexpected external request")
            return route.abort()
        if url.path.startswith("/save_play_rating/"):
            saves.append(req)
            if len(saves) == 1:
                return route.abort("internetdisconnected")
            if len(saves) == 2:
                return route.fulfill(status=503, json={"saved": False})
        response = client.open(
            url.path, base_url=origin, query_string=url.query, method=req.method, follow_redirects=True,
            data=req.post_data_buffer, content_type=req.headers.get("content-type"),
            headers={"Accept": req.headers.get("accept", "*/*")},
        )
        with response:
            headers = dict(response.headers)
            headers.pop("Set-Cookie", None)  # Flask's client manages its own cookie jar.
            policy = headers.pop("Content-Security-Policy-Report-Only", "")
            if policy:
                headers["Content-Security-Policy"] += "; " + policy
            route.fulfill(status=response.status_code, headers=headers, body=response.data)

    with ExitStack() as cleanup:
        cleanup.enter_context(patch.object(gui.random, "choice", side_effect=lambda values: values[0]))
        cleanup.enter_context(patch.object(gui, "time", Mock(wraps=gui.time, perf_counter=Mock(return_value=1.0))))
        cleanup.enter_context(patch.multiple(gui, ingestion_get_youtube_service=Mock(), init_ai_model=Mock()))
        ingest = cleanup.enter_context(patch.object(ingestion, "ingest_single_video", return_value={"status": "exists"}))
        cleanup.enter_context(patch.multiple(gui.login, db=db, google_enabled=True, admin_user="test@example.com"))
        cleanup.enter_context(patch.multiple(gui, GOOGLE_CLIENT_ID="offline", google=google, db=db,
                                             update_catalog_document=Mock(return_value=1)))
        cleanup.enter_context(patch.multiple(gui.catalog_cache, ensure_musicvideos_cache=Mock(return_value=cache),
                                             apply_catalog_change=Mock()))
        page = browser.new_page(viewport={"width": width, "height": 900}, service_workers="block")
        cleanup.callback(page.close)
        page.set_default_timeout(5000)
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.on("console", lambda msg: errors.append(msg.text) if "Content Security Policy" in msg.text else None)
        page.route("**/*", handle)
        page.goto(origin)
        capture("login")
        page.get_by_text("Continue with Google").click()
        expect(page.locator("#rating_music")).to_be_visible()
        page.wait_for_function("() => window.player?.video === 'hd'")
        capture("rate")
        page.locator("#rating_music").select_option("5")
        page.locator("form button[type=submit]").click()
        expect(page.locator("#rating_music")).to_have_value("3")
        gui.update_catalog_document.assert_called_once()
        page.locator(".nav-select").select_option("/play")
        page.wait_for_url("**/play")
        page.check("#include_unrated")
        page.check("#four_k_only")
        page.get_by_text("Apply", exact=True).click()
        expect(page.locator("#selected_video_id option")).to_have_count(3)
        page.wait_for_function("() => player && player.node && player.video")
        capture("play")
        page.evaluate("window.original = player")
        for message in ["Could not save", "Could not save", "Saved"]:
            button = page.locator("#rating-form .save-button")
            button.click()
            expect(page.locator("#rating-status")).to_contain_text(message)
            expect(button).to_be_enabled()
            assert page.evaluate("player === window.original && player.node === document.getElementById('player')")
            assert page.is_checked("#four_k_only")
        assert len(saves) == 3
        page.click("#toggle-export")
        page.click("#yt-connect-btn")
        page.select_option("#export_playlist_id", "PLtest")
        page.click("#yt-export-btn")
        expect(page.locator("#export-status")).to_contain_text("Added: 2")
        assert sorted(exported) == ["8k", "uhd"]
        capture("export")
        page.locator(".nav-select").select_option("/admin")
        page.wait_for_url("**/admin")
        capture("admin")
        page.fill("#video_ids", "12345678901")
        page.locator("#single-video-form button").click()
        expect(page.locator("#single-video-output")).to_contain_text("1 existing")
        ingest.assert_called_once()
        page.get_by_text("load complete database into table").click()
        expect(page.locator("tbody tr")).to_have_count(3)
        capture("database")
        page.fill("#db-filter", "2160p")
        expect(page.locator("tbody tr:visible")).to_have_count(1)
        page.click(".db-filter-clear")
        expect(page.locator("tbody tr:visible")).to_have_count(3)
        column = page.get_by_text("YouTube quality", exact=True)
        column.click()
        column.click()
        expect(page.locator("tbody tr").first).to_contain_text("4320p")
        page.go_back()
        page.get_by_text("Log out", exact=True).click()
        expect(page.get_by_text("Continue with Google")).to_be_visible()
        assert not errors, errors
        print(f"{width}px OK. Login, rating, playback, 4K export, admin and logout.")


if __name__ == "__main__":
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel=os.getenv("BROWSER_CHANNEL", "chromium"), headless=True,
                                             args=["--disable-background-networking"])
        try:
            for width in (1024, 390):
                run(browser, width)
        finally:
            browser.close()
