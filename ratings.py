"""User-specific video ratings and playback filters."""

import base64
from typing import Optional

from google.cloud import firestore
from werkzeug.exceptions import BadRequest, NotFound

MUSIC_RATINGS = {
    5: "5️⃣ 🤩 Masterpiece",
    4: "4️⃣ 🙂 Strong",
    3: "3️⃣ 😐 Decent",
    2: "2️⃣ 🥱 Weak",
    1: "1️⃣ 😖 Awful",
}

VIDEO_RATINGS = {
    5: "5️⃣ 🤩 Visionary",
    4: "4️⃣ 🙂 Creative",
    3: "3️⃣ 😐 OK",
    2: "2️⃣ 🥱 Meh",
    1: "1️⃣ 😖 Unwatchable",
}


def rating_key_for_user_id(user_id: str) -> str:
    token = base64.urlsafe_b64encode(user_id.encode("utf-8")).decode("ascii").rstrip("=")
    return token or "user"


def collect_genres_for_user(videos: list, user: dict, base_genres: Optional[set] = None) -> list:
    unique_genres = set(base_genres or [])
    for video_data in videos:
        rating = extract_user_rating(video_data, user)
        if rating.get("genre_override"):
            unique_genres.add(rating.get("genre_override"))
    unique_genres.discard("Unknown")
    return sorted(unique_genres)


def coerce_int(value, default):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def legacy_rating_from_video(video_data: dict) -> dict:
    if not video_data or not video_data.get("date_rated"):
        return {}
    rating = {
        "rating_music": video_data.get("rating_music", 3),
        "rating_video": video_data.get("rating_video", 3),
        "favorite": bool(video_data.get("favorite", False)),
        "rejected": bool(video_data.get("rejected", False)),
        "rated_at": video_data.get("date_rated"),
    }
    if video_data.get("genre"):
        rating["genre_override"] = video_data.get("genre")
    return rating


def extract_user_rating(video_data: dict, user: dict) -> dict:
    ratings = (video_data or {}).get("ratings") or {}
    rating = ratings.get(user.get("rating_key")) or {}
    if not rating and user.get("role") == "admin":
        rating = legacy_rating_from_video(video_data)
    return rating


def merge_user_rating(video_data: dict, user: dict) -> dict:
    rating = extract_user_rating(video_data, user)
    merged = dict(video_data or {})
    merged["rating_music"] = coerce_int(rating.get("rating_music", 3), 3)
    merged["rating_video"] = coerce_int(rating.get("rating_video", 3), 3)
    merged["favorite"] = bool(rating.get("favorite", False))
    merged["rejected"] = bool(rating.get("rejected", False))
    merged["date_rated"] = rating.get("rated_at")
    merged["genre_ai"] = video_data.get("genre") if video_data else None
    merged["genre_override"] = rating.get("genre_override")
    merged["genre"] = rating.get("genre_override") or (video_data or {}).get("genre")
    return merged


def build_rating_update(video_data: dict, user: dict, form) -> dict:
    if not video_data:
        raise NotFound("Video not found.")
    existing_rating = extract_user_rating(video_data, user)

    submitted_genre = (form.get("genre") or "").strip()
    if len(submitted_genre) > 128:
        raise BadRequest("Genre too long.")
    if any(form.get(key) not in {"1", "2", "3", "4", "5"} for key in ("rating_music", "rating_video")):
        raise BadRequest("Ratings must be between 1 and 5.")
    if not submitted_genre:
        submitted_genre = (video_data.get("genre") or "Unknown").strip() or "Unknown"

    rated_at = existing_rating.get("rated_at") or firestore.SERVER_TIMESTAMP
    rating_data = {
        "rating_music": int(form["rating_music"]),
        "rating_video": int(form["rating_video"]),
        "favorite": "favorite" in form,
        "rejected": "rejected" in form,
        "rated_at": rated_at,
        "updated_at": firestore.SERVER_TIMESTAMP,
        "genre_override": submitted_genre,
    }
    return rating_data


def play_filters(source, is_form):
    """Read checkboxes from form submissions or the redirect query string."""
    def checked(name, default="false"):
        if is_form:
            return name in source
        return source.get(name, default).lower() == "true"

    return {
        "min_rating_music": source.get("min_rating_music", 3, type=int),
        "min_rating_video": source.get("min_rating_video", 3, type=int),
        "genre_filter": source.get("genre_filter", "All"),
        "favorite_only": checked("favorite_only"),
        "four_k_only": checked("four_k_only"),
        "include_unrated": checked("include_unrated"),
        "exclude_rejected": checked("exclude_rejected", "true"),
    }


def filter_videos(videos, filters, user):
    candidate_videos = []
    for video_data in videos:
        if not video_data:
            continue
        if filters.get("four_k_only") and coerce_int(video_data.get("youtube_max_resolution"), 0) < 2160:
            continue
        rating = extract_user_rating(video_data, user)
        rated_at = rating.get("rated_at")
        rating_music = coerce_int(rating.get("rating_music", 3), 3)
        rating_video = coerce_int(rating.get("rating_video", 3), 3)
        favorite = bool(rating.get("favorite", False))
        rejected = bool(rating.get("rejected", False))
        effective_genre = rating.get("genre_override") or video_data.get("genre")

        if filters["exclude_rejected"] and rejected:
            continue
        if filters["favorite_only"] and not favorite:
            continue
        if filters["genre_filter"] != "All" and effective_genre != filters["genre_filter"]:
            continue

        if rated_at:
            if rating_music < filters["min_rating_music"]:
                continue
            if rating_video < filters["min_rating_video"]:
                continue
            candidate_videos.append(merge_user_rating(video_data, user))
        elif filters["include_unrated"]:
            candidate_videos.append(merge_user_rating(video_data, user))

    candidate_videos.sort(key=lambda x: (str(x.get("artist") or "").lower(), str(x.get("track") or "").lower()))
    return candidate_videos
