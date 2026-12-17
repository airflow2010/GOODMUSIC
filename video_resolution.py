"""Read the highest video quality offered by YouTube, in p (e.g. 2160)."""

import json
import re

import requests


def max_resolution(formats: list[dict]) -> int | None:
    """Prefer YouTube's quality label over frame dimensions (e.g. for portrait videos)."""
    highest = 0
    for fmt in formats or []:
        if not isinstance(fmt, dict):
            continue
        if fmt.get("vcodec") == "none" or fmt.get("protocol") == "mhtml":
            continue
        if str(fmt.get("mimeType")).startswith("audio/"):
            continue
        if str(fmt.get("format_id", "")).startswith("sb"):
            continue
        label = fmt.get("qualityLabel") or fmt.get("format_note") or ""
        match = re.search(r"\b(\d{3,4})p", str(label))
        if match:
            highest = max(highest, int(match[1]))
        else:
            height, width = fmt.get("height"), fmt.get("width")
            if isinstance(height, int) and height > 0:
                if isinstance(width, int) and width > 0:
                    height = min(width, height)
                highest = max(highest, height)
    return highest or None


def fetch_resolution(video_id: str, session: requests.Session) -> int | None:
    """Read the watch page's adaptive qualities without requesting any media."""
    response = session.get("https://www.youtube.com/watch", params={"v": video_id}, timeout=15)
    response.raise_for_status()
    html = response.text
    marker = re.search(r"var ytInitialPlayerResponse\s*=\s*", html)
    if not marker:
        return None
    player, _ = json.JSONDecoder().raw_decode(html, marker.end())
    if not isinstance(player, dict) or (player.get("videoDetails") or {}).get("videoId") != video_id:
        return None
    if (player.get("playabilityStatus") or {}).get("status") != "OK":
        return None
    # Progressive streams alone frequently top out at 360p even for 4K uploads.
    return max_resolution((player.get("streamingData") or {}).get("adaptiveFormats", []))
