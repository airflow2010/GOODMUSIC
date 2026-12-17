"""Process-local versioned catalog. Callers supply the Firestore client."""

import os
import threading
import time
from datetime import datetime, timezone
from typing import Optional

from google.cloud import firestore
from werkzeug.exceptions import ServiceUnavailable

from ingestion import COLLECTION_NAME, read_db_version

CACHE_TTL_SECONDS = int(os.environ.get("CACHE_TTL_SECONDS", "3600"))
CACHE_VERSION_CHECK_SECONDS = int(os.environ.get("CACHE_VERSION_CHECK_SECONDS", "5"))
MUSICVIDEOS_CACHE = {
    "videos": None,
    "by_id": {},
    "base_genres": set(),
    "loaded_at": 0.0,
    "version": None,
    "last_version_check": 0.0,
}
CACHE_LOCK = threading.Lock()


def _normalize_cache_timestamp(value):
    if value is firestore.SERVER_TIMESTAMP:
        return datetime.now(timezone.utc)
    return value


def ensure_musicvideos_cache(db, force_reload: bool = False):
    """Serialize checks and reloads, publishing only complete snapshots."""
    global MUSICVIDEOS_CACHE
    with CACHE_LOCK:
        cache = MUSICVIDEOS_CACHE
        now = time.monotonic()
        cold = cache["videos"] is None
        expired = now - cache["loaded_at"] >= CACHE_TTL_SECONDS
        due = now - cache["last_version_check"] >= CACHE_VERSION_CHECK_SECONDS
        if not force_reload and now < cache.get("retry_at", 0):
            if cold:
                raise ServiceUnavailable("Video catalog temporarily unavailable.")
            return cache
        if not (force_reload or cold or expired or due or cache["version"] is None):
            return cache
        try:
            # Read before streaming so a concurrent write can never make an
            # older snapshot look newer than its contents.
            version = read_db_version(db)
            if not (force_reload or cold or expired) and version == cache["version"]:
                cache["last_version_check"] = now
                return cache
            videos = []
            by_id = {}
            genres = set()
            for doc in db.collection(COLLECTION_NAME).stream():
                if not doc.exists:
                    continue
                video = doc.to_dict() or {}
                video["video_id"] = doc.id
                videos.append(video)
                by_id[doc.id] = video
                if video.get("genre"):
                    genres.add(video["genre"])
        except Exception as exc:
            print(f"Failed to refresh video catalog: {type(exc).__name__}")
            cache["retry_at"] = time.monotonic() + CACHE_VERSION_CHECK_SECONDS
            if cold:
                raise ServiceUnavailable("Video catalog temporarily unavailable.") from exc
            return cache

        MUSICVIDEOS_CACHE = {
            "videos": videos, "by_id": by_id, "base_genres": genres,
            "loaded_at": time.monotonic(), "last_version_check": now, "version": version,
        }
        return MUSICVIDEOS_CACHE


def invalidate_catalog_cache():
    with CACHE_LOCK:
        MUSICVIDEOS_CACHE["version"] = None
        MUSICVIDEOS_CACHE.pop("retry_at", None)


def apply_catalog_change(video_id, version, *, new_video=None, rating_key=None, rating=None):
    """Apply exactly the next committed change, or require a reload on the next read."""
    with CACHE_LOCK:
        cache = MUSICVIDEOS_CACHE
        current = cache["version"]
        if cache["videos"] is None or current is None:
            return
        if version is not None and version <= current:
            return  # A newer reload already includes this write.
        if version != current + 1:
            cache["version"] = None
            return
        video = cache["by_id"].get(video_id)
        if new_video is not None and video is None:
            video = dict(new_video, video_id=video_id)
            video["date_prism"] = _normalize_cache_timestamp(video.get("date_prism"))
            cache["by_id"][video_id] = video
            cache["videos"].append(video)
            if video.get("genre"):
                cache["base_genres"].add(video["genre"])
        elif rating_key and rating and video is not None:
            ratings = dict(video.get("ratings") or {})
            ratings[rating_key] = {k: _normalize_cache_timestamp(v) for k, v in rating.items()}
            video["ratings"] = ratings
        else:
            cache["version"] = None
            return
        cache["version"] = version


def get_cached_video(db, video_id: str) -> Optional[dict]:
    cache = ensure_musicvideos_cache(db)
    return cache.get("by_id", {}).get(video_id)
