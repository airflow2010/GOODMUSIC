"""Remove obsolete rating flags from all reviewers and legacy video fields."""

import argparse
from collections import Counter

from google.cloud import firestore

from ingestion import COLLECTION_NAME, commit_catalog_batch, init_firestore_db

FLAGS = ("favorite", "rejected")
BATCH_SIZE = 400


def flag_paths(video):
    for name in FLAGS:
        if name in video:
            yield name, video[name]
    for key, rating in (video.get("ratings") or {}).items():
        if isinstance(rating, dict):
            for name in FLAGS:
                if name in rating:
                    yield firestore.Client.field_path("ratings", key, name), rating[name]


def cleanup(db, *, apply=False):
    counts = Counter()
    pending = []
    docs = db.collection(COLLECTION_NAME).select(["ratings", *FLAGS]).stream()
    for doc in docs:
        counts["videos"] += 1
        flags = dict(flag_paths(doc.to_dict() or {}))
        if not flags:
            continue
        counts["affected"] += 1
        for path, value in flags.items():
            name = path.rsplit(".", 1)[-1]
            counts[name] += 1
            counts["legacy"] += path in FLAGS
            counts[name + "_true"] += value is True
        if apply:
            pending.append((doc.reference, doc.update_time, list(flags)))

    print(db.project, "apply" if apply else "preview", dict(counts), flush=True)
    # Complete the read before writing. A concurrent edit aborts its batch
    # instead of recreating an obsolete user map. A rerun skips cleaned videos.
    for start in range(0, len(pending), BATCH_SIZE):
        chunk = pending[start:start + BATCH_SIZE]
        batch = db.batch()
        for ref, updated, paths in chunk:
            batch.update(ref, dict.fromkeys(paths, firestore.DELETE_FIELD),
                         option=db.write_option(last_update_time=updated))
        commit_catalog_batch(db, batch)
        print(f"Cleaned {start + len(chunk)}/{len(pending)} videos.", flush=True)
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, help="Target Firestore project")
    parser.add_argument("--apply", action="store_true", help="Write changes (default is preview only)")
    args = parser.parse_args()
    db = init_firestore_db(args.project)
    if not db:
        raise SystemExit("Failed to initialize Firestore.")
    cleanup(db, apply=args.apply)
