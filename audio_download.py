"""Select and download YouTube audio with bounded, temporary fallbacks."""

import os
import shutil
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional

import yt_dlp
from dotenv import load_dotenv

from video_resolution import max_resolution

load_dotenv()

DOWNLOAD_MAX_FILESIZE_MB = int(os.environ.get("DOWNLOAD_MAX_FILESIZE_MB", 100))
DOWNLOAD_LAST_RESORT_FILESIZE_MB = int(os.environ.get("DOWNLOAD_LAST_RESORT_FILESIZE_MB", 400))


@dataclass(frozen=True)
class DownloadCandidate:
    format_selector: str
    max_filesize_mb: int
    kind: str


class QuietYtdlpLogger:
    def debug(self, msg):
        pass

    def warning(self, msg):
        pass

    def error(self, msg):
        pass


def probe_youtube_cookies(cookies_path: str = "cookies.txt") -> None:
    """Check one age-restricted video without downloading media."""
    test_video_id = os.environ.get("YOUTUBE_COOKIE_TEST_VIDEO_ID", "BgK_Er7WZVg")
    test_url = f"https://www.youtube.com/watch?v={test_video_id}"
    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "cookiefile": cookies_path,
        "socket_timeout": 10,
        "js_runtimes": {"node": {}},
        "remote_components": ["ejs:github"],
    }
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        ydl.extract_info(test_url, download=False)
    print(f"✅ cookies.txt validated for age-restricted access (video {test_video_id}).")


def is_hls_format(fmt: dict) -> bool:
    return fmt.get("protocol") in {"m3u8", "m3u8_native"}


def get_format_filesize(fmt: dict):
    return fmt.get("filesize") or fmt.get("filesize_approx")


def is_audio_only_format(fmt: dict) -> bool:
    return (
        (fmt.get("vcodec") == "none" or not fmt.get("vcodec"))
        and fmt.get("acodec") != "none"
        and not is_hls_format(fmt)
    )


def is_progressive_format(fmt: dict) -> bool:
    return (
        fmt.get("vcodec") != "none"
        and fmt.get("acodec") != "none"
        and not is_hls_format(fmt)
    )


def is_hls_only_non_live_fallback(info: dict) -> bool:
    downloadable_formats = [
        f
        for f in info.get("formats", [])
        if f.get("format_id")
        and not str(f.get("format_id", "")).startswith("sb")
        and (f.get("vcodec") != "none" or f.get("acodec") != "none")
    ]
    if not downloadable_formats:
        return False
    if info.get("is_live") or info.get("live_status") == "is_live":
        return False
    return all(is_hls_format(f) for f in downloadable_formats)


def select_download_format_candidates(
    formats: list,
    max_size_mb: int = 25,
    max_download_size_mb: int = DOWNLOAD_MAX_FILESIZE_MB,
) -> List[str]:
    """
    Builds an ordered list of format selectors to try.
    We prefer audio-only formats up to the real download budget to avoid pulling
    oversized progressive video files for long uploads. Small progressive
    formats remain as fallbacks when audio-only URLs are blocked.
    """

    def add_candidates(source_formats: list, *, limit: int) -> None:
        for f in source_formats[:limit]:
            fmt = f.get("format_id")
            if fmt and fmt not in candidates:
                candidates.append(fmt)

    max_bytes = max_size_mb * 1024 * 1024 if max_size_mb > 0 else float('inf')
    max_download_bytes = max_download_size_mb * 1024 * 1024 if max_download_size_mb > 0 else float('inf')

    candidates: List[str] = []

    all_video_formats = [
        f for f in formats if is_progressive_format(f)
    ]

    all_audio_formats = [
        f for f in formats if is_audio_only_format(f)
    ]

    # 1) Audio-only formats within the actual download budget.
    suitable_audio_known_size = [
        f for f in all_audio_formats if get_format_filesize(f) and get_format_filesize(f) < max_download_bytes
    ]
    suitable_audio_known_size.sort(
        key=lambda f: (
            0 if get_format_filesize(f) and get_format_filesize(f) < max_bytes else 1,
            -(f.get("abr", 0) or 0),
            get_format_filesize(f) or float("inf"),
        )
    )
    add_candidates(suitable_audio_known_size, limit=4)

    # 2) Audio-only unknown size as a later audio fallback.
    audio_unknown_size = [f for f in all_audio_formats if not get_format_filesize(f)]
    audio_unknown_size.sort(key=lambda f: f.get("abr", 0) or 0, reverse=True)
    add_candidates(audio_unknown_size, limit=2)

    # 3) Progressive video+audio with known small size.
    progressive_known_size = [
        f for f in all_video_formats
        if get_format_filesize(f) and get_format_filesize(f) < max_bytes and f.get("height", float("inf")) <= 480
    ]
    progressive_known_size.sort(
        key=lambda f: (get_format_filesize(f) or float("inf"), f.get("height", 0) or 0, f.get("tbr", 0) or 0)
    )
    add_candidates(progressive_known_size, limit=4)

    # 4) Larger progressive fallbacks within the downloader budget.
    progressive_within_download_limit = [
        f for f in all_video_formats
        if get_format_filesize(f) and get_format_filesize(f) < max_download_bytes and f.get("height", float("inf")) <= 480
    ]
    progressive_within_download_limit.sort(
        key=lambda f: (get_format_filesize(f) or float("inf"), f.get("height", 0) or 0, f.get("tbr", 0) or 0)
    )
    add_candidates(progressive_within_download_limit, limit=3)

    # 5) Progressive low-res unknown size (last resort before broad selectors).
    video_unknown_size_low_res = [
        f for f in all_video_formats if not get_format_filesize(f) and f.get("height", float("inf")) <= 480
    ]
    video_unknown_size_low_res.sort(
        key=lambda f: (f.get("height", 0) or 0, f.get("tbr", 0) or 0)
    )
    add_candidates(video_unknown_size_low_res, limit=2)

    return candidates


def select_large_progressive_last_resort_candidates(
    formats: list,
    min_size_mb: int = DOWNLOAD_MAX_FILESIZE_MB,
    max_size_mb: int = DOWNLOAD_LAST_RESORT_FILESIZE_MB,
) -> List[str]:
    """Select low-res progressive formats above the normal budget as a last resort."""

    min_bytes = min_size_mb * 1024 * 1024
    max_bytes = max_size_mb * 1024 * 1024 if max_size_mb > 0 else float('inf')

    candidates: List[str] = []
    large_progressive_formats = [
        f
        for f in formats
        if (
            is_progressive_format(f)
            and f.get("height", float("inf")) <= 480
            and get_format_filesize(f)
            and min_bytes <= get_format_filesize(f) <= max_bytes
        )
    ]
    large_progressive_formats.sort(
        key=lambda f: (get_format_filesize(f) or float("inf"), f.get("height", 0) or 0, f.get("tbr", 0) or 0)
    )
    for f in large_progressive_formats[:2]:
        fmt = f.get("format_id")
        if fmt and fmt not in candidates:
            candidates.append(fmt)

    return candidates


def has_oversized_progressive_fallback(
    formats: list,
    min_size_mb: int = DOWNLOAD_LAST_RESORT_FILESIZE_MB,
) -> bool:
    """Whether only even larger low-res progressive fallbacks remain beyond the last-resort budget."""

    min_bytes = min_size_mb * 1024 * 1024
    for f in formats:
        if (
            is_progressive_format(f)
            and f.get("height", float("inf")) <= 480
            and get_format_filesize(f)
            and get_format_filesize(f) > min_bytes
        ):
            return True
    return False


def is_video_unavailable_error(error_text: str) -> bool:
    lowered = error_text.lower()
    availability_phrases = (
        "video unavailable",
        "this video is not available",
        "private video",
        "video is private",
        "not available in your country",
        "not available in your location",
        "blocked in your country",
        "blocked in your region",
        "blocked on copyright grounds",
        "blocked it on copyright grounds",
        "copyright grounds",
    )
    if any(phrase in lowered for phrase in availability_phrases):
        return True
    if "contains content from" in lowered and "blocked" in lowered:
        return True
    return False


def classify_download_error(error_text: str) -> str:
    lowered = error_text.lower()
    if is_video_unavailable_error(error_text):
        return "video_unavailable"
    if "sign in to confirm your age" in lowered or "confirm your age" in lowered:
        return "auth_required"
    if (
        "http error 403" in lowered
        or "forbidden" in lowered
        or "po token" in lowered
        or "sabr" in lowered
        or "not a bot" in lowered
    ):
        return "stream_restricted"
    if "requested format is not available" in lowered:
        return "format_unavailable"
    if "max-filesize" in lowered or "file is larger than" in lowered:
        return "too_large"
    return "unknown"


def download_candidate_kind(format_selector: str, formats_by_id: Dict[str, dict]) -> str:
    fmt = formats_by_id.get(format_selector)
    if not fmt:
        return "mixed"
    if is_audio_only_format(fmt):
        return "audio"
    if is_progressive_format(fmt):
        return "progressive"
    return "mixed"


def summarize_download_attempt_plan(attempt_plan: List[DownloadCandidate]) -> str:
    labels = {
        "audio": "audio-only",
        "progressive": "progressive",
        "large_progressive": "large progressive",
        "mixed": "mixed",
    }
    groups = []
    for kind in ("audio", "progressive", "large_progressive", "mixed"):
        selectors = [c.format_selector for c in attempt_plan if c.kind == kind]
        if selectors:
            groups.append(f"{labels[kind]}: {', '.join(selectors)}")
    return "; ".join(groups)


def _attempt_download(
    video_id: str, directory: Path, use_cookies: bool, video_fields: Optional[dict] = None,
) -> tuple[Optional[str], Optional[str]]:
    """A single download attempt, with or without cookies. Returns (path, error_code)."""
    # Enable JS challenge solving for YouTube (requires Node + EJS remote components).
    js_runtime_opts = {
        "socket_timeout": 20,
        "retries": 2,
        "fragment_retries": 2,
        "extractor_retries": 2,
        "js_runtimes": {"node": {}},
        "remote_components": ["ejs:github"],
    }

    has_ffmpeg = shutil.which("ffmpeg") is not None

    # --- Step 1: Get video info without downloading ---
    info_opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "logger": QuietYtdlpLogger(),
    }
    info_opts.update(js_runtime_opts)
    if use_cookies and os.path.exists("cookies.txt"):
        info_opts["cookiefile"] = "cookies.txt"
        print(f"     - ℹ️  Using cookies from {os.path.abspath('cookies.txt')}")

    info = None
    try:
        with yt_dlp.YoutubeDL(info_opts) as ydl:
            info = ydl.extract_info(f"https://www.youtube.com/watch?v={video_id}", download=False)
    except Exception as e:
        error_text = str(e)
        if "Sign in to confirm your age" in error_text:
            print("     - ⚠️  YouTube requires sign-in (Age-gated). Cookies might be invalid or account not verified.")
        print(f"     - ⚠️ Could not fetch video formats: {type(e).__name__}")
        if is_video_unavailable_error(error_text):
            return None, "video_unavailable"
        return None, "audio_download_failed"

    if not info or "formats" not in info:
        print("     - ⚠️ No format information found.")
        return None, "audio_download_failed"

    # Inspect the full list before the audio and file-size filters discard video streams.
    if video_fields is not None:
        resolution = max_resolution(info["formats"])
        if resolution and resolution > video_fields.get("youtube_max_resolution", 0):
            video_fields["youtube_max_resolution"] = resolution

    if use_cookies and is_hls_only_non_live_fallback(info):
        print("     - ⚠️ Authenticated extraction exposed only HLS fallback formats for a non-live video.")
        print("     - ⚠️ Skipping HLS-only authenticated download path because it often produces empty files when YouTube challenge solving fails.")
        return None, "auth_hls_only_formats"

    # --- Step 2: Build ordered format candidates ---
    format_candidates = select_download_format_candidates(
        info["formats"],
        max_size_mb=25,
        max_download_size_mb=DOWNLOAD_MAX_FILESIZE_MB,
    )
    large_progressive_last_resort = select_large_progressive_last_resort_candidates(
        info["formats"],
        min_size_mb=DOWNLOAD_MAX_FILESIZE_MB,
        max_size_mb=DOWNLOAD_LAST_RESORT_FILESIZE_MB,
    )
    oversized_progressive_exists = has_oversized_progressive_fallback(
        info["formats"],
        min_size_mb=DOWNLOAD_LAST_RESORT_FILESIZE_MB,
    )

    formats_by_id = {
        str(f.get("format_id")): f
        for f in info["formats"]
        if f.get("format_id")
    }
    attempt_plan: List[DownloadCandidate] = [
        DownloadCandidate(
            format_selector=format_selector,
            max_filesize_mb=DOWNLOAD_MAX_FILESIZE_MB,
            kind=download_candidate_kind(format_selector, formats_by_id),
        )
        for format_selector in format_candidates
    ]

    if large_progressive_last_resort:
        for format_selector in large_progressive_last_resort:
            if format_selector not in format_candidates:
                attempt_plan.append(
                    DownloadCandidate(
                        format_selector=format_selector,
                        max_filesize_mb=DOWNLOAD_LAST_RESORT_FILESIZE_MB,
                        kind="large_progressive",
                    )
                )

    if attempt_plan:
        print(
            "     - ℹ️ Trying "
            f"{len(attempt_plan)} format candidate(s): "
            f"{summarize_download_attempt_plan(attempt_plan)}"
        )
        if large_progressive_last_resort:
            print(
                "     - ℹ️ Large progressive last-resort candidates will only be tried "
                "after audio-only/standard candidates fail."
            )
    else:
        print("     - ⚠️ No preferred format candidates found. Falling back to broad selectors.")
        attempt_plan = [
            DownloadCandidate(
                f"bestaudio[filesize<{DOWNLOAD_MAX_FILESIZE_MB}M]/bestaudio",
                DOWNLOAD_MAX_FILESIZE_MB,
                "audio",
            ),
            DownloadCandidate(
                (
                    f"best[acodec!=none][vcodec!=none][height<=480][filesize<{DOWNLOAD_MAX_FILESIZE_MB}M]"
                    "/best[acodec!=none][vcodec!=none][height<=480]"
                ),
                DOWNLOAD_MAX_FILESIZE_MB,
                "progressive",
            ),
            DownloadCandidate(
                (
                    f"best[acodec!=none][vcodec!=none][height<=480][filesize<{DOWNLOAD_LAST_RESORT_FILESIZE_MB}M]"
                    "/best[acodec!=none][vcodec!=none][height<=480]"
                ),
                DOWNLOAD_LAST_RESORT_FILESIZE_MB,
                "large_progressive",
            ),
        ]

    # --- Step 3: Download the selected format and extract audio ---
    last_error_text = ""
    skip_remaining_audio_only = False
    skipped_audio_only_count = 0
    download_attempt_idx = 0
    for candidate in attempt_plan:
        format_selector = candidate.format_selector
        max_filesize_mb = candidate.max_filesize_mb

        if candidate.kind == "audio" and skip_remaining_audio_only:
            skipped_audio_only_count += 1
            continue

        if skipped_audio_only_count:
            print(
                "     - ℹ️ Skipped "
                f"{skipped_audio_only_count} remaining audio-only candidate(s); "
                "trying progressive fallback."
            )
            skipped_audio_only_count = 0

        download_attempt_idx += 1
        ydl_opts = {
            "format": format_selector,
            "outtmpl": str(directory / "media.%(ext)s"),
            "quiet": True,
            "no_warnings": True,
            "noplaylist": True,
            "noprogress": True,
            "logger": QuietYtdlpLogger(),
        }
        if max_filesize_mb > 0:
            ydl_opts["max_filesize"] = max_filesize_mb * 1024 * 1024
        ydl_opts.update(js_runtime_opts)

        if has_ffmpeg:
            ydl_opts["postprocessors"] = [
                {
                    "key": "FFmpegExtractAudio",
                    "preferredcodec": "m4a",
                    "preferredquality": "128",
                }
            ]
        else:
            print("     - ⚠️ FFmpeg not found. Skipping audio conversion. Downloading raw format.")

        if use_cookies and os.path.exists("cookies.txt"):
            ydl_opts["cookiefile"] = "cookies.txt"

        size_note = ""
        if max_filesize_mb != DOWNLOAD_MAX_FILESIZE_MB:
            size_note = f" (max {max_filesize_mb} MB, last resort)"

        print(
            f"     - ℹ️ Download attempt {download_attempt_idx} "
            f"with {candidate.kind} format '{format_selector}'{size_note}"
        )

        try:
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                ydl.extract_info(f"https://www.youtube.com/watch?v={video_id}", download=True)

                # Only accept a finished output matching our template in this attempt's directory.
                outputs = sorted(directory.glob("media.*"), key=lambda path: path.suffix != ".m4a")
                for path in outputs:
                    if (path.is_file() and not path.is_symlink() and len(path.suffixes) == 1
                            and path.suffix not in (".part", ".ytdl") and path.stat().st_size):
                        print(f"     - ✅ Successfully downloaded audio to {path}")
                        return str(path), None

                print("     - ⚠️ No usable audio file after download.")
                last_error_text = "file_not_found_after_download"

        except Exception as e:
            error_text = str(e)
            error_kind = classify_download_error(error_text)
            last_error_text = error_kind
            if error_kind == "video_unavailable":
                print(f"     - ⚠️ Video unavailable: {type(e).__name__}")
                return None, "video_unavailable"
            if candidate.kind == "audio" and error_kind == "stream_restricted":
                skip_remaining_audio_only = True
                print(
                    "     - ⚠️ Audio-only stream blocked "
                    f"for format '{format_selector}' ({type(e).__name__})."
                )
                print(
                    "     - ℹ️ Skipping remaining audio-only candidates and "
                    "falling back to progressive formats."
                )
            else:
                print(
                    f"     - ⚠️ Audio download failed for format '{format_selector}' "
                    f"({error_kind}): {type(e).__name__}"
                )

        # Cleanup partial files before trying the next format candidate.
        for path in directory.glob("media.*"):
            path.unlink(missing_ok=True)

    if last_error_text:
        print(f"     - ⚠️ Exhausted all format candidates. Last error: {last_error_text}")
    if oversized_progressive_exists:
        print(
            "     - ⚠️ Audio-only downloads failed, and the remaining progressive fallback formats "
            f"exceed the configured last-resort size limit of {DOWNLOAD_LAST_RESORT_FILESIZE_MB} MB."
        )
        return None, "progressive_fallback_too_large"
    return None, "audio_download_failed"


@contextmanager
def download_audio_for_analysis(video_id: str, video_fields: Optional[dict] = None):
    """Keep the download alive only while the caller uses it, including on errors."""
    errors = []
    for use_cookies in (False, True):
        if use_cookies and not os.path.exists("cookies.txt"):
            break
        with tempfile.TemporaryDirectory(prefix="prism-audio-") as directory:
            path, error = _attempt_download(video_id, Path(directory), use_cookies, video_fields)
            if path:
                yield path, None
                return
            errors.append(error)

    for code in ("video_unavailable", "auth_hls_only_formats", "progressive_fallback_too_large"):
        if code in errors:
            yield None, code
            return
    yield None, "audio_download_failed"
