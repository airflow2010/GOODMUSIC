"""User-specific video ratings and playback filters."""

import base64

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


def effective_genre(video: dict, rating: dict):
    return rating.get("genre_override") or video.get("genre")


def genre_differs(approved: str, predicted: str) -> bool:
    """Only the visual indicator ignores case and surrounding spaces."""
    return bool(approved.strip()) and approved.strip().casefold() != predicted.strip().casefold()


def iter_user_ratings(videos, user, genres=None):
    """Collect dropdown choices before applying filters, including excluded videos."""
    for video in videos:
        if not video:
            continue
        rating = extract_user_rating(video, user)
        if genres is not None and rating.get("genre_override"):
            genres.add(rating["genre_override"])
        yield video, rating


def sorted_genres(genres: set) -> list:
    return sorted(genres - {"Unknown"})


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


def merge_user_rating(video_data: dict, rating: dict) -> dict:
    merged = dict(video_data or {})
    merged["rating_music"] = coerce_int(rating.get("rating_music", 3), 3)
    merged["rating_video"] = coerce_int(rating.get("rating_video", 3), 3)
    merged["favorite"] = bool(rating.get("favorite", False))
    merged["rejected"] = bool(rating.get("rejected", False))
    merged["date_rated"] = rating.get("rated_at")
    merged["genre_ai"] = video_data.get("genre") if video_data else None
    merged["genre_override"] = rating.get("genre_override")
    merged["genre"] = effective_genre(video_data, rating)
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


def play_filter_redirect(form) -> dict:
    keys = ("min_rating_music", "min_rating_video", "genre_filter", "favorite_only",
            "four_k_only", "include_unrated", "exclude_rejected")
    return {key: form[f"{key}_hidden"] for key in keys if f"{key}_hidden" in form}


def filter_videos(videos, filters, user, genres=None) -> list:
    candidates = []
    for video, rating in iter_user_ratings(videos, user, genres):
        if filters.get("four_k_only") and coerce_int(video.get("youtube_max_resolution"), 0) < 2160:
            continue
        if filters["exclude_rejected"] and rating.get("rejected"):
            continue
        if filters["favorite_only"] and not rating.get("favorite"):
            continue
        if filters["genre_filter"] not in ("All", effective_genre(video, rating)):
            continue
        if rating.get("rated_at"):
            if coerce_int(rating.get("rating_music"), 3) < filters["min_rating_music"]:
                continue
            if coerce_int(rating.get("rating_video"), 3) < filters["min_rating_video"]:
                continue
        elif not filters["include_unrated"]:
            continue
        candidates.append(merge_user_rating(video, rating))

    candidates.sort(key=lambda v: (str(v.get("artist") or "").lower(), str(v.get("track") or "").lower()))
    return candidates
