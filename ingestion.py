"""Firestore, YouTube and Gemini clients and shared catalog import operations."""

import json
import math
import os
import random
import tempfile
import threading
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from functools import partial
from pathlib import Path
from typing import Callable, Dict, Iterable, Iterator, List, Optional, Sequence

import google.auth
import httplib2
import requests
from dotenv import load_dotenv
from google import genai
from google.api_core.exceptions import AlreadyExists
from google.auth.transport.requests import Request
from google.cloud import firestore, secretmanager
from google.genai import types
from google.oauth2.credentials import Credentials
from google_auth_httplib2 import AuthorizedHttp
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from pydantic import BaseModel, Field

from audio_download import DOWNLOAD_LAST_RESORT_FILESIZE_MB, download_audio_for_analysis
from video_resolution import fetch_resolution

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
AI_MODEL_NAME = "gemini-3-flash-preview"


ALLOWED_GENRES = (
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
)


class MusicAnalysis(BaseModel):
    genre: str = Field(description="The music genre. Must be one of the allowed genres or 'Unknown'.")
    fidelity: int = Field(description="Confidence score between 0 and 100.")
    remarks: str = Field(description="Give reasoning (2 sentences) for the classification. More specific genres than the ones allowed for classification may be mentioned in the reasoning.")
    artist: str = Field(description="The name of the artist, or empty string if unknown.")
    track: str = Field(description="The name of the track, or empty string if unknown.")


def analysis_config(model_name: str, schema=MusicAnalysis) -> types.GenerateContentConfig:
    config = types.GenerateContentConfig(
        response_mime_type="application/json",
        response_schema=schema
    )

    if "gemini-3" in model_name:
        config.thinking_config = types.ThinkingConfig(
            include_thoughts=True,
            thinking_level="HIGH"
        )
    return config


def parse_music_analysis(response) -> tuple[str, int, str, str, str]:
    """Accept the SDK schema, a mapping, or JSON outside any thought parts."""
    parsed = getattr(response, "parsed", None)
    if isinstance(parsed, MusicAnalysis):
        analysis = parsed
    elif isinstance(parsed, dict):
        analysis = MusicAnalysis(**parsed)
    else:
        text = (response.text or "").strip()
        if not text:
            candidates = getattr(response, "candidates", None)
            candidate = candidates[0] if candidates else None
            parts = getattr(getattr(candidate, "content", None), "parts", None) or []
            text = "".join(part.text or "" for part in parts if not getattr(part, "thought", False)).strip()
            if not text:
                reason = getattr(candidate, "finish_reason", None)
                raise ValueError(f"empty response text (finish_reason={reason})")
        if text.startswith("```"):
            text = text.replace("```json", "").replace("```", "").strip()
        analysis = MusicAnalysis(**json.loads(text))

    genre = analysis.genre.strip()
    if genre not in ALLOWED_GENRES:
        genre = "Unknown"
    return genre, analysis.fidelity, analysis.remarks, analysis.artist, analysis.track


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


def predict_genre(
    model,
    video_id: str,
    video_title: str,
    video_description: str = "",
    video_fields: Optional[dict] = None,
    *,
    model_name: str = AI_MODEL_NAME,
) -> tuple[Optional[tuple[str, int, str, str, str]], Optional[str]]:
    """Uses Gemini to predict genre, confidence, reasoning, artist, and track."""
    if not model:
        return None, "model_unavailable"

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
        f'\n\nFor "genre", select ONE of {", ".join(ALLOWED_GENRES)}. Use "Unknown" if unsure.\n'
        'The genre should be based PRIMARILY on the audio content. meta-data is just supplemental.\n'
        'For "fidelity", provide a confidence score between 0 (guessing) and 100 (absolutely certain).\n'
        'For "remarks", provide a brief reasoning (1-2 sentences) for your classification.\n'
        'For "artist" and "track", provide the most likely names, or leave empty if unknown.\n'
        'Do not hallucinate. If you don\'t know, return "Unknown".'
    )

    parts.append(types.Part.from_text(text="".join(prompt_parts) + instruction_text))

    try:
        response = generate_content(model, model=model_name, contents=parts, config=analysis_config(model_name))
    except Exception as error:
        return None, f"api_error: {type(error).__name__}"

    try:
        return parse_music_analysis(response), None
    except Exception as e:
        return None, f"parse_error: {type(e).__name__}"


def ingest_single_video(
    db,
    youtube,
    video_id: str,
    source: str,
    model=None,
    model_name: str = AI_MODEL_NAME,
    extra_fields: Optional[Dict] = None,
):
    """Create a missing video and return its status, including an error code on failure."""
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
    prediction, error = predict_genre(
        model, video_id, title, description, video_fields=video_fields, model_name=model_name,
    )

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
    db, youtube, video_ids: Sequence[str], source: str, model, model_name: str, summary: dict, *,
    extra_fields: Optional[dict] = None, max_new_entries: int = 0,
    progress_logger: Optional[Callable[[str], None]] = None,
) -> Iterator[tuple[int, str, dict]]:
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
    model_name: str = AI_MODEL_NAME,
    extra_fields: Optional[Dict] = None,
    max_new_entries: int = 0,
    sleep_between: float = 0.0,
    progress_logger: Optional[Callable[[str], None]] = None,
    audio_failure_continue_prompt: Optional[Callable[[str], bool]] = None,
):
    """Import video IDs and return summary counts."""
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
