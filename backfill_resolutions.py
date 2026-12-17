"""Backfill missing YouTube quality levels without reimporting or rerating videos."""

import argparse
import time
from http.cookiejar import MozillaCookieJar

import requests

from ingestion import COLLECTION_NAME, commit_catalog_batch, init_firestore_db
from video_resolution import fetch_resolution


def lookup(video_id, session):
    """Slow down on rate limits, including redirects to Google's 429 page."""
    for pause in (60, 300, 900, 1800, 3600, None):
        try:
            return fetch_resolution(video_id, session)
        except requests.HTTPError as error:
            response = error.response
            if response.status_code != 429:
                print(f"{video_id}: HTTP {response.status_code}")
                return None
            if pause is None:
                raise RuntimeError("YouTube rate limit persists. Resume later.") from None
            retry_after = response.headers.get("Retry-After", "")
            if retry_after.isdigit():
                pause = max(pause, int(retry_after))
            print(f"YouTube rate limit. Retrying {video_id} in {pause}s.", flush=True)
            time.sleep(pause)
        except (requests.RequestException, ValueError) as error:
            print(f"{video_id}: {type(error).__name__}")
            return None


def lookup_group(group, session, delay, control_id):
    """Retry a full batch with no usable player data, even on HTTP 200."""
    for pause in (0, 600, 1800, 3600):
        if pause:
            print(f"No usable YouTube formats. Pausing for {pause}s before retrying.", flush=True)
            time.sleep(pause)
            if control_id and not lookup(control_id, session):
                continue
        results = []
        for doc in group:
            if results or (pause and control_id):
                time.sleep(delay)
            results.append(lookup(doc.id, session))
        if any(results) or len(group) < 25:
            return results
        if pause and control_id:
            # A known video worked, so these IDs may be individually unavailable.
            return results
    raise RuntimeError("YouTube still provides no formats after retries. Resume later.")


def backfill(db, session, *, limit=0, dry_run=False, delay=2):
    # Finish the Firestore stream before starting potentially slow network lookups.
    docs = db.collection(COLLECTION_NAME).select(["youtube_max_resolution"]).stream()
    pending = []
    control_id = None
    for doc in docs:
        if (doc.to_dict() or {}).get("youtube_max_resolution"):
            control_id = control_id or doc.id
        else:
            pending.append(doc)
            if limit and len(pending) >= limit:
                break
    print(f"{db.project}: {len(pending)} videos to check" + (" (dry run)" if dry_run else ""))
    found = four_k = failures = 0
    for start in range(0, len(pending), 25):
        group = pending[start:start + 25]
        if start:
            time.sleep(delay)
        results = lookup_group(group, session, delay, control_id)
        updates = {}
        for doc, resolution in zip(group, results):
            if not resolution:
                print(f"{doc.id}: unknown")
                failures += 1
                continue
            found += 1
            control_id = doc.id
            four_k += resolution >= 2160
            updates[doc.reference] = resolution
            if dry_run:
                print(f"{doc.id}: {resolution}p")
        if updates and not dry_run:
            batch = db.batch()
            for reference, resolution in updates.items():
                batch.update(reference, {"youtube_max_resolution": resolution})
            commit_catalog_batch(db, batch)
        print(f"{found + failures}/{len(pending)} checked, {found} resolved, {four_k} 4K+, {failures} unknown", flush=True)
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", help="Google Cloud project ID (defaults to ADC)")
    parser.add_argument("--dry-run", action="store_true", help="Show results without writing to Firestore")
    parser.add_argument("--limit", type=int, default=0, help="Maximum missing videos to check (default all)")
    parser.add_argument("--delay", type=float, default=2, help="Seconds between lookups (default 2)")
    parser.add_argument("--cookies", help="Optional Netscape cookie file for sign-in restricted videos")
    args = parser.parse_args()
    if args.limit < 0 or args.delay < 0:
        parser.error("--limit and --delay cannot be negative")
    db = init_firestore_db(args.project)
    if not db:
        raise SystemExit("Failed to initialize Firestore")
    with requests.Session() as session:
        if args.cookies:
            cookies = MozillaCookieJar(args.cookies)
            cookies.load(ignore_discard=True)
            session.cookies.update(cookies)
        failures = backfill(db, session, limit=args.limit, dry_run=args.dry_run, delay=args.delay)
    if failures:
        raise SystemExit(f"{failures} videos still need resolution data. Re-run to retry.")


if __name__ == "__main__":
    main()
