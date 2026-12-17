"""Shared input rules for import requests, direct imports and the scraper."""

import os
import re
from urllib.parse import parse_qs, urlsplit

YOUTUBE_HOSTS = {
    "youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com",
    "youtu.be", "www.youtube-nocookie.com", "youtube-nocookie.com",
}


def youtube_id(raw, *, playlist=False):
    value = raw.strip()
    if "://" in value:
        url = urlsplit(value)
        if url.scheme not in ("http", "https") or url.netloc.lower() not in YOUTUBE_HOSTS:
            raise ValueError("Invalid YouTube URL.")
        query = parse_qs(url.query)
        if playlist:
            value = query.get("list", [""])[0]
        elif url.hostname == "youtu.be":
            value = url.path.strip("/")
        elif url.path == "/watch":
            value = query.get("v", [""])[0]
        elif url.path.startswith(("/embed/", "/shorts/", "/live/")):
            value = url.path.split("/", 2)[2].rstrip("/")
        else:
            raise ValueError("Unsupported YouTube URL.")
    pattern = r"[A-Za-z0-9_-]{2,120}" if playlist else r"[A-Za-z0-9_-]{11}"
    if not re.fullmatch(pattern, value):
        raise ValueError("Invalid YouTube ID.")
    return value


def parse_video_ids(raw):
    ids = list(dict.fromkeys(youtube_id(item) for item in re.split(r"[,\n]", raw) if item.strip()))
    if not ids:
        raise ValueError("Missing video IDs.")
    return ids


def publication_url(raw, *, archive=False):
    """Only trusted publishing domains can supply archive and article URLs."""
    url = urlsplit(raw)
    host = url.netloc.lower()
    custom = {name.strip().lower() for name in os.getenv("SUBSTACK_CUSTOM_HOSTS", "").split(",")}
    if (url.scheme != "https" or not re.fullmatch(r"[a-z0-9.-]+", host)
            or not (re.fullmatch(r"[a-z0-9-]+\.substack\.com", host) or host in custom)):
        raise ValueError("Untrusted publication URL.")
    if archive:
        if url.path.rstrip("/") not in ("", "/archive"):
            raise ValueError("Expected an archive URL.")
        return f"https://{host}/archive"
    return url.geturl()
