import os
import threading
import math
from email.utils import parsedate_to_datetime
from functools import partial

import httplib2
from google_auth_httplib2 import AuthorizedHttp
from googleapiclient.errors import HttpError
import shutil
import time
import json
import random
import tempfile
from contextlib import contextmanager
from pathlib import Path
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Dict, Iterable, List, Optional

import google.auth
from google.api_core.exceptions import AlreadyExists
from google.oauth2.credentials import Credentials
from google.auth.transport.requests import Request
from google.cloud import firestore
from google.cloud import secretmanager
from googleapiclient.discovery import build
from google import genai
from google.genai import types
from pydantic import BaseModel, Field
from dotenv import load_dotenv
import yt_dlp
import requests

from video_resolution import fetch_resolution, max_resolution

load_dotenv()

COLLECTION_NAME = "musicvideos"
TOKEN_FILE = "token.json"
TOKEN_LOCK = threading.RLock()
_cloud_credentials = None
CLIENT_SECRETS_FILE = "client_secret.json"
YOUTUBE_SCOPES = ["https://www.googleapis.com/auth/youtube"]
APP_STATE_COLLECTION = "app_state"
APP_STATE_DOC = "db_version"
DEFAULT_GCP_SCOPES = ["https://www.googleapis.com/auth/cloud-platform"]
DOWNLOAD_MAX_FILESIZE_MB = int(os.environ.get("DOWNLOAD_MAX_FILESIZE_MB", 100))
DOWNLOAD_LAST_RESORT_FILESIZE_MB = int(os.environ.get("DOWNLOAD_LAST_RESORT_FILESIZE_MB", 400))

# Centralized AI Model Configuration
AI_MODEL_NAME = "gemini-3-flash-preview"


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

class MusicAnalysis(BaseModel):
    genre: str = Field(description="The music genre. Must be one of the allowed genres or 'Unknown'.")
    fidelity: int = Field(description="Confidence score between 0 and 100.")
    remarks: str = Field(description="Give reasoning (2 sentences) for the classification. More specific genres than the ones allowed for classification may be mentioned in the reasoning.")
    artist: str = Field(description="The name of the artist, or empty string if unknown.")
    track: str = Field(description="The name of the track, or empty string if unknown.")

def resolve_project_id(explicit_project_id: Optional[str] = None, adc_project_id: Optional[str] = None) -> Optional[str]:
    if explicit_project_id:
        return explicit_project_id
    env_project_id = (
        os.environ.get("GOOGLE_CLOUD_PROJECT")
        or os.environ.get("GCP_PROJECT")
        or os.environ.get("GCLOUD_PROJECT")
    )
    if env_project_id:
        return env_project_id
    if adc_project_id is not None:
        return adc_project_id
    try:
        _, detected_project_id = google.auth.default(scopes=DEFAULT_GCP_SCOPES)
    except Exception as e:
        print(f"Warning: Could not determine Google Cloud project ID: {type(e).__name__}")
        return None
    return detected_project_id

def get_gcp_secret(secret_id: str, project_id: str, version_id: str = "latest") -> Optional[str]:
    """
    Fetches a secret from Google Cloud Secret Manager.
    Requires 'Secret Manager Secret Accessor' role.
    """
    try:
        client = secretmanager.SecretManagerServiceClient()
        name = f"projects/{project_id}/secrets/{secret_id}/versions/{version_id}"
        response = client.access_secret_version(request={"name": name})
        return response.payload.data.decode("UTF-8")
    except Exception as e:
        print(f"⚠️  Could not fetch secret '{secret_id}': {type(e).__name__}")
        return None

def _retry_delay(headers, fallback):
    value = headers.get("Retry-After") or headers.get("retry-after")
    if not value:
        return fallback
    try:
        seconds = int(value) if value.isdigit() else math.ceil(parsedate_to_datetime(value).timestamp() - time.time())
        return max(fallback, seconds)
    except (TypeError, ValueError, OverflowError):
        return fallback


def retry_read(operation):
    """For idempotent reads only. Do not retry permanent errors or long cooldowns."""
    for attempt in range(3):
        try:
            return operation()
        except (HttpError, requests.HTTPError, requests.Timeout, requests.ConnectionError,
                TimeoutError, ConnectionError) as error:
            if isinstance(error, HttpError):
                status, headers = error.resp.status, error.resp
            elif isinstance(error, requests.HTTPError) and error.response is not None:
                status, headers = error.response.status_code, error.response.headers
            else:
                status, headers = None, {}
            delay = _retry_delay(headers, 2 ** attempt)
            if attempt == 2 or status not in (None, 429, 500, 502, 503, 504) or delay > 60:
                raise
            time.sleep(delay)


def gemini_client(api_key):
    # Application code retries only explicit rate rejections, never ambiguous failures.
    options = types.HttpOptions(timeout=120_000, retry_options=types.HttpRetryOptions(attempts=1))
    return genai.Client(api_key=api_key, http_options=options)


def generate_content(client, **kwargs):
    for attempt in range(4):
        try:
            return client.models.generate_content(**kwargs)
        except Exception as error:
            if getattr(error, "code", None) != 429 or attempt == 3:
                raise
            headers = getattr(getattr(error, "response", None), "headers", {})
            delay = _retry_delay(headers, 10 * 2 ** attempt)
            if delay > 60:
                raise
            print(f"Gemini rate limit. Retrying in {delay}s.")
            time.sleep(delay)


def init_ai_model(project_id: Optional[str] = None, location: str = "europe-west4", credentials=None):
    """Initializes and returns the GenAI client using API Key (Env or Secret Manager)."""
    api_key = os.environ.get("GEMINI_API_KEY")

    if not api_key:
        resolved_project_id = resolve_project_id(project_id)
        if not resolved_project_id:
            print("Warning: GEMINI_API_KEY not found and project ID could not be resolved for Secret Manager.")
            return None
        print(f"   🔑 Env var not found. Fetching secret 'GEMINI_API_KEY' from project '{resolved_project_id}'...")
        api_key = get_gcp_secret("GEMINI_API_KEY", resolved_project_id)

    if not api_key:
        print("⚠️  Error: Could not find API Key in environment or Secret Manager.")
        return None

    try:
        return gemini_client(api_key)
    except Exception as e:
        print(f"⚠️ GenAI Client Init Error: {type(e).__name__}")
        return None

def init_firestore_db(project_id: Optional[str] = None) -> Optional[firestore.Client]:
    """Initializes and returns the Firestore Client using ADC."""
    try:
        # Get default credentials
        creds, adc_project_id = google.auth.default(scopes=DEFAULT_GCP_SCOPES)
        
        # Determine final project ID: Argument > Env Var > ADC Default
        final_project_id = resolve_project_id(project_id, adc_project_id)
        
        if not final_project_id:
            print("⚠️  Error: Could not determine Google Cloud Project ID.")
            return None

        return firestore.Client(project=final_project_id, credentials=creds)
    except Exception as e:
        print(f"⚠️  Firestore Init Error: {type(e).__name__}")
        return None

def _get_app_state_ref(db: firestore.Client):
    return db.collection(APP_STATE_COLLECTION).document(APP_STATE_DOC)

def read_db_version(db: firestore.Client) -> int:
    """An empty database starts at zero until the first catalog write."""
    doc = _get_app_state_ref(db).get()
    return int((doc.to_dict() or {}).get("version") or 0) if doc.exists else 0


def commit_catalog_batch(db: firestore.Client, batch) -> Optional[int]:
    """Commit catalog changes and the version increment in one atomic write."""
    batch.set(_get_app_state_ref(db), {
        "version": firestore.Increment(1),
        "updated_at": firestore.SERVER_TIMESTAMP,
    }, merge=True)
    try:
        version_write = batch.commit()[-1]
    except AlreadyExists:
        raise
    except Exception:
        print("Failed to commit catalog changes and version.")
        raise
    # The timestamp and increment are returned in transform order. Only the
    # increment has an integer result. Never infer the version from a later read.
    for value in version_write.transform_results:
        if value.integer_value:
            return value.integer_value
    print("Catalog committed without a version result. Cache must be refreshed.")
    return None


def update_catalog_document(db, reference, updates):
    batch = db.batch()
    batch.update(reference, updates)
    return commit_catalog_batch(db, batch)


def parse_datetime(value: str | None) -> datetime | None:
    """Parse various ISO-ish date strings into timezone-aware datetimes."""
    if not value:
        return None
    try:
        clean = value.replace("Z", "+00:00")
        dt = datetime.fromisoformat(clean)
        if not dt.tzinfo:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None


class YouTubeCredentials(Credentials):
    """Serialize automatic refreshes during long imports as well as initial login."""

    def before_request(self, request, method, url, headers):
        with TOKEN_LOCK:
            super().before_request(request, method, url, headers)

    def refresh(self, request):
        with TOKEN_LOCK:
            super().refresh(request)


def parse_youtube_token(payload):
    data = json.loads(payload)
    required = ("refresh_token", "client_id", "client_secret")
    if not isinstance(data, dict) or not all(isinstance(data.get(k), str) and data[k] for k in required):
        raise ValueError("Incomplete YouTube credentials.")
    return YouTubeCredentials.from_authorized_user_info(data, scopes=YOUTUBE_SCOPES)


def save_youtube_token(creds, token_file=TOKEN_FILE):
    """Validate before replacing the previous file. mkstemp uses mode 0600."""
    payload = creds.to_json()
    parse_youtube_token(payload)
    target = Path(token_file)
    fd, temporary = tempfile.mkstemp(dir=target.parent, prefix=".youtube-token-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
    finally:
        Path(temporary).unlink(missing_ok=True)


def get_youtube_service(token_file=TOKEN_FILE):
    """Read JSON only. Interactive authorization is a separate local operation."""
    global _cloud_credentials
    cloud = "K_SERVICE" in os.environ
    try:
        with TOKEN_LOCK:
            if cloud:
                creds = _cloud_credentials
                if creds is None:
                    project = resolve_project_id()
                    payload = get_gcp_secret("YOUTUBE_TOKEN_JSON", project) if project else None
                    if not payload:
                        return None
                    creds = parse_youtube_token(payload)
            else:
                creds = parse_youtube_token(Path(token_file).read_text(encoding="utf-8"))
            if not creds.valid:
                creds.refresh(partial(Request(), timeout=20))
                if not creds.valid:
                    return None
                if not cloud:
                    save_youtube_token(creds, token_file)
            if cloud:
                _cloud_credentials = creds
        # The HTTP transport is per caller. Never share it across worker threads.
        transport = AuthorizedHttp(creds, http=httplib2.Http(timeout=30))
        return build("youtube", "v3", http=transport, static_discovery=True)
    except Exception as exc:
        print(f"YouTube credentials unavailable ({type(exc).__name__}).")
        return None


def fetch_playlist_video_ids(yt, playlist_id: str) -> List[str]:
    """Return all video IDs from a playlist, skipping private/unavailable items."""
    ids: List[str] = []
    seen = set()
    req = yt.playlistItems().list(playlistId=playlist_id, part="snippet,status", maxResults=50)
    while req:
        resp = retry_read(req.execute)
        for item in resp.get("items", []):
            status = item.get("status", {})
            snippet = item.get("snippet", {})
            if status.get("privacyStatus") == "private":
                continue
            resource = snippet.get("resourceId", {})
            vid = resource.get("videoId")
            if vid and vid not in seen:
                seen.add(vid)
                ids.append(vid)
        req = yt.playlistItems().list_next(req, resp)
    return ids


def get_video_metadata(youtube, video_id: str) -> tuple[str, str, datetime | None] | None:
    """Fetches video title, description and upload date from YouTube API to help Gemini."""
    if not youtube:
        return "", "", None
    try:
        response = retry_read(youtube.videos().list(part="snippet,status", id=video_id).execute)
        if "items" in response and len(response["items"]) > 0:
            item = response["items"][0]
            status = item.get("status", {})
            if status.get("privacyStatus") == "private":
                return None

            snippet = item.get("snippet", {})
            title = snippet.get("title", "")
            description = snippet.get("description", "")
            uploaded_at = parse_datetime(snippet.get("publishedAt"))
            return title, description, uploaded_at
        else:
            return None
    except Exception:
        return "", "", None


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


def predict_genre(
    model,
    video_id: str,
    video_title: str,
    video_description: str = "",
    video_fields: Optional[dict] = None,
) -> tuple[Optional[tuple[str, int, str, str, str]], Optional[str]]:
    """Uses Gemini to predict genre, confidence, reasoning, artist, and track."""
    if not model:
        return None, "model_unavailable"

    allowed_genres = [
        "Avant-garde & experimental",
        "Blues",
        "Classical",
        "Country",
        "Easy listening",
        "Electronic",
        "Folk",
        "Hip hop",
        "Jazz",
        "Pop",
        "R&B & soul",
        "Rock",
        "Metal",
        "Punk",
    ]

    with download_audio_for_analysis(video_id, video_fields) as (audio_path, audio_error):
        if not audio_path:
            return None, audio_error or "audio_download_failed"
        try:
            audio_bytes = Path(audio_path).read_bytes()
        except OSError:
            return None, "audio_download_failed"
        if not audio_bytes:
            return None, "audio_download_failed"

    mime_type = {
        ".webm": "audio/webm", ".mp3": "audio/mpeg", ".wav": "audio/wav",
    }.get(Path(audio_path).suffix.lower(), "audio/mp4")
    parts = [types.Part.from_bytes(data=audio_bytes, mime_type=mime_type)]

    prompt_parts = [f"Categorize the music genre of the song with YouTube Video ID '{video_id}'"]
    if video_title:
        prompt_parts.append(f" and Title '{video_title}'")
    if video_description:
        prompt_parts.append(f" and Description '{video_description}'")

    prompt_parts.append(
        ". I have provided the audio file. Please listen to the rhythm, instrumentation, and vocals to determine the genre."
    )

    instruction_text = (
        f'\n\nFor "genre", select ONE of {", ".join(allowed_genres)}. Use "Unknown" if unsure.\n'
        'The genre should be based PRIMARILY on the audio content. meta-data is just supplemental.\n'
        'For "fidelity", provide a confidence score between 0 (guessing) and 100 (absolutely certain).\n'
        'For "remarks", provide a brief reasoning (1-2 sentences) for your classification.\n'
        'For "artist" and "track", provide the most likely names, or leave empty if unknown.\n'
        'Do not hallucinate. If you don\'t know, return "Unknown".'
    )

    parts.append(types.Part.from_text(text="".join(prompt_parts) + instruction_text))

    # 2) Configure Thinking & Schema
    config = types.GenerateContentConfig(
        response_mime_type="application/json",
        response_schema=MusicAnalysis
    )

    if "gemini-3" in AI_MODEL_NAME:
        config.thinking_config = types.ThinkingConfig(
            include_thoughts=True,
            thinking_level="HIGH"
        )

    try:
        response = generate_content(model, model=AI_MODEL_NAME, contents=parts, config=config)
    except Exception as error:
        return None, f"api_error: {type(error).__name__}"

    try:
        text = response.text.strip()
        # Robust Markdown Cleaning
        if text.startswith("```json"):
            text = text.replace("```json", "").replace("```", "").strip()
        elif text.startswith("```"):
            text = text.replace("```", "").strip()
            
        parsed = json.loads(text)
        analysis = MusicAnalysis(**parsed)

        genre = analysis.genre
        genre = genre.strip()
        if genre not in allowed_genres and genre != "Unknown":
            genre = "Unknown"
        
        return (genre, analysis.fidelity, analysis.remarks, analysis.artist, analysis.track), None
    except Exception as e:
        return None, f"parse_error: {type(e).__name__}"


def ingest_single_video(
    db,
    youtube,
    video_id: str,
    source: str,
    model=None,
    model_name: str = "unknown",
    extra_fields: Optional[Dict] = None,
):
    """Adds a single video to Firestore if missing; returns a status dict."""
    doc_ref = db.collection(COLLECTION_NAME).document(video_id)
    try:
        doc = doc_ref.get()
    except Exception as e:
        return {"status": "error", "error_code": "firestore_read", "message": f"Firestore error: {type(e).__name__}"}

    if doc.exists:
        return {"status": "exists", "message": "Already in database."}

    metadata = get_video_metadata(youtube, video_id)
    if metadata is None:
        return {"status": "unavailable", "error_code": "video_unavailable", "message": "Video is private or unavailable."}

    title, description, date_youtube = metadata
    video_fields = {}
    prediction, error = predict_genre(model, video_id, title, description, video_fields=video_fields)

    if prediction is None:
        if error == "video_unavailable":
            return {
                "status": "unavailable",
                "error_code": error,
                "message": "Video is not available for audio download or streaming.",
            }
        if error == "audio_download_failed":
            return {
                "status": "error",
                "error_code": error,
                "message": (
                    "Audio download failed after trying multiple format fallbacks. "
                    "Likely causes: YouTube request restrictions (SABR/PO token), IP/network blocking, or stale cookies. "
                    "Try updating yt-dlp, refreshing cookies.txt, and running from a different network."
                ),
            }
        if error == "progressive_fallback_too_large":
            return {
                "status": "error",
                "error_code": error,
                "message": (
                    "Audio-only formats could not be downloaded, and the remaining progressive fallback "
                    f"formats exceed the configured size limit of {DOWNLOAD_LAST_RESORT_FILESIZE_MB} MB. "
                    "Increase the last-resort limit if you want to allow very large low-resolution video downloads "
                    "for audio extraction."
                ),
            }
        if error == "auth_hls_only_formats":
            return {
                "status": "error",
                "error_code": error,
                "message": (
                    "Authenticated extraction exposed only HLS fallback formats for this non-live video, "
                    "which currently leads to empty downloads in this environment. "
                    "Try refreshing cookies.txt and checking yt-dlp JS challenge solving/EJS support."
                ),
            }
        return {"status": "error", "error_code": (error or "analysis_failed").split(":")[0],
                "message": f"AI analysis failed: {error}"}

    genre, fidelity, remarks, artist, track = prediction

    # Some yt-dlp responses expose only audio. Keep the import usable if the
    # watch page also lacks quality information, so the backfill can retry it.
    resolution = video_fields.get("youtube_max_resolution")
    if resolution is None:
        try:
            with requests.Session() as session:
                resolution = fetch_resolution(video_id, session)
        except (requests.RequestException, ValueError):
            print(f"   - Could not determine YouTube quality for {video_id}.")

    data = {
        "youtube_max_resolution": resolution,
        "source": source,
        "genre": genre,
        "genre_ai_fidelity": fidelity,
        "genre_ai_remarks": remarks,
        "ai_model": model_name,
        "artist": artist,
        "track": track,
        "rand": random.random(),
        "title": title,
        "date_prism": firestore.SERVER_TIMESTAMP,
        "date_youtube": date_youtube,
    }

    if extra_fields:
        data.update(extra_fields)

    try:
        batch = db.batch()
        batch.create(doc_ref, data)
        new_version = commit_catalog_batch(db, batch)
        return {
            "status": "added",
            "message": "Inserted",
            "title": title,
            "data": data,
            "version": new_version,
        }
    except AlreadyExists:
        # A concurrent importer finished while we were downloading or analyzing.
        return {"status": "exists", "message": "Already in database."}
    except Exception as e:
        return {"status": "error", "error_code": "firestore_write", "message": f"Write failed: {type(e).__name__}"}


def new_import_summary() -> dict:
    return {"added": 0, "exists": 0, "unavailable": 0, "errors": 0, "aborted": False}


def iter_video_imports(
    db, youtube, video_ids, source, model, model_name, summary, *,
    extra_fields=None, max_new_entries=0, progress_logger=None,
):
    """Count completed imports. The caller controls pacing, cancellation and cache updates."""
    for index, video_id in enumerate(video_ids, start=1):
        if max_new_entries and summary["added"] >= max_new_entries:
            break
        if progress_logger:
            progress_logger(f"[{index}/{len(video_ids)}] Processing {video_id}")
        result = ingest_single_video(
            db, youtube, video_id, source=source, model=model,
            model_name=model_name, extra_fields=extra_fields,
        )
        status = result.get("status")
        summary[status if status in ("added", "exists", "unavailable") else "errors"] += 1
        yield index, video_id, result


def ingest_video_batch(
    db,
    youtube,
    video_ids: Iterable[str],
    source: str,
    model=None,
    model_name: str = "unknown",
    extra_fields: Optional[Dict] = None,
    max_new_entries: int = 0,
    sleep_between: float = 0.0,
    progress_logger: Optional[Callable[[str], None]] = None,
    audio_failure_continue_prompt: Optional[Callable[[str], bool]] = None,
):
    """Batch-ingest a list of video IDs; returns summary counts."""
    summary = new_import_summary()
    consecutive_audio_failures = 0

    def log(msg: str):
        if progress_logger:
            progress_logger(msg)

    for _, vid, result in iter_video_imports(
        db, youtube, list(video_ids), source, model, model_name, summary,
        extra_fields=extra_fields, max_new_entries=max_new_entries, progress_logger=progress_logger,
    ):
        status = result.get("status")
        if status == "added":
            log(f"   ✅ Added {vid} ({result.get('title', '')})")
            consecutive_audio_failures = 0
        elif status == "exists":
            log(f"   ↩️  Skipped existing {vid}")
        elif status == "unavailable":
            log(f"   ⚠️  Unavailable/private {vid}")
        else:
            msg = result.get("message", "")
            log(f"   ❌ Error {vid}: {msg}")

            if result.get("error_code") == "audio_download_failed":
                consecutive_audio_failures += 1
                if audio_failure_continue_prompt:
                    if audio_failure_continue_prompt(vid):
                        consecutive_audio_failures = 0
                        continue

                    log("   🛑 Aborting batch: user chose not to continue after audio download failure.")
                    summary["aborted"] = True
                    break

                if consecutive_audio_failures >= 3:
                    log("   🛑 Aborting batch: 3 consecutive audio download failures (likely network or YouTube format restrictions).")
                    summary["aborted"] = True
                    break

        if sleep_between:
            time.sleep(sleep_between)

    return summary
