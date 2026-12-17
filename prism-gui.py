import os
import math
import json
import base64
import secrets
import sys
import subprocess
import select
import signal
import random
import time
import threading
from functools import wraps
from datetime import datetime, timezone, timedelta
from urllib.parse import urlsplit
from typing import Optional

from flask import Flask, render_template, request, redirect, url_for, Response, stream_with_context, session, g
from werkzeug.exceptions import HTTPException, BadRequest, NotFound, ServiceUnavailable, TooManyRequests
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.security import check_password_hash
from authlib.integrations.flask_client import OAuth
from google.cloud import firestore
from google.cloud.firestore_v1.base_query import FieldFilter
from dotenv import load_dotenv
from googleapiclient.errors import HttpError
import re
from import_validation import parse_video_ids, publication_url, youtube_id
from ingestion import (
    fetch_playlist_video_ids, retry_read,
    get_youtube_service as ingestion_get_youtube_service,
    ingest_single_video,
    init_ai_model,
    init_firestore_db,
    AI_MODEL_NAME,
    get_gcp_secret,
    read_db_version,
    commit_catalog_batch,
    update_catalog_document,
)

load_dotenv()

COLLECTION_NAME = "musicvideos"
USERS_COLLECTION = "users"
IMPORT_REQUESTS_COLLECTION = "import_requests"

CSRF_TOKEN_KEY = "_csrf_token"
LOGIN_RATE_LIMIT = 10
LOGIN_RATE_WINDOW_SECONDS = 600
IMPORT_REQUEST_RATE_LIMIT = 10
IMPORT_REQUEST_WINDOW_SECONDS = 3600
MAX_IMPORT_PAYLOAD_LEN = 2000
MAX_IMPORT_NOTES_LEN = 500
MAX_IMPORT_VIDEO_IDS = 50

RATE_LIMIT_BUCKETS = {}
RATE_LIMIT_LOCK = threading.Lock()
MAX_RATE_KEYS = 4096
next_rate_cleanup = 0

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

# --- Google OAuth Configuration (will be set later by reading client_secret.json)---
GOOGLE_CLIENT_ID = None
GOOGLE_CLIENT_SECRET = None
GOOGLE_AUTH_ENABLED = False

# Determine absolute path to client_secret.json to ensure it's found regardless of CWD
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CLIENT_SECRET_FILE = os.path.join(BASE_DIR, "client_secret.json")

# --- Firestore Client Initialization ---
# Initialize DB early to get Project ID for Secret Manager access
db = init_firestore_db()

if db:
    print(f"✅ Configuration loaded for Project ID: {db.project}")
else:
    # We don't exit here yet; we'll catch critical DB failures at the end of startup
    pass

# --- Authentication Configuration ---
def get_conf(key, project_id=None):
    val = os.environ.get(key)
    if not val and project_id:
        print(f"   🔑 Env var '{key}' not found. Fetching from Secret Manager...")
        val = get_gcp_secret(key, project_id)
    return val

ADMIN_USER = get_conf("ADMIN_USER", db.project if db else None)
ADMIN_PASSWORD = get_conf("ADMIN_PASSWORD", db.project if db else None)
FLASK_SECRET_KEY = get_conf("FLASK_SECRET_KEY", db.project if db else None)

# Load Google Credentials from client_secret.json or Secret Manager
if os.path.exists(CLIENT_SECRET_FILE):
    try:
        with open(CLIENT_SECRET_FILE, "r") as f:
            client_data = json.load(f)
            # Look for 'web' (preferred) or 'installed'
            creds = client_data.get("web") or client_data.get("installed")
            if creds:
                GOOGLE_CLIENT_ID = creds.get("client_id")
                GOOGLE_CLIENT_SECRET = creds.get("client_secret")
    except Exception as e:
        print(f"⚠️  Warning: Could not parse client_secret.json: {type(e).__name__}")
elif db and db.project:
    # Try fetching from Secret Manager if file is missing
    print(f"ℹ️  client_secret.json not found. Attempting to fetch secret 'CLIENT_SECRET_JSON'...")
    secret_content = get_gcp_secret("CLIENT_SECRET_JSON", db.project)
    if secret_content:
        try:
            client_data = json.loads(secret_content)
            creds = client_data.get("web") or client_data.get("installed")
            if creds:
                GOOGLE_CLIENT_ID = creds.get("client_id")
                GOOGLE_CLIENT_SECRET = creds.get("client_secret")
        except Exception as e:
            print(f"⚠️  Warning: Could not parse secret 'CLIENT_SECRET_JSON': {type(e).__name__}")

def check_prerequisites():
    """Checks for prerequisites for successful deployment and refuses to start if not met."""
    missing_vars = []
    if not ADMIN_USER:
        missing_vars.append("ADMIN_USER")
    if not ADMIN_PASSWORD:
        missing_vars.append("ADMIN_PASSWORD")
    if not FLASK_SECRET_KEY:
        missing_vars.append("FLASK_SECRET_KEY")

    if missing_vars:
        print("\n" + "!" * 60)
        print("❌ STARTUP ERROR: Missing configuration variables.")
        print("!" * 60)
        print("The following environment variables are missing:")
        for var in missing_vars:
            print(f"   - {var}")
        print("\nINSTRUCTIONS:")
        if os.environ.get("K_SERVICE"):
            print("   You appear to be running on Google Cloud Run.")
            print("   Ensure you have mounted the Google Cloud Secrets as environment variables.")
            print("   Verify your 'gcloud run deploy' command includes:")
            print('   --update-secrets="ADMIN_USER=ADMIN_USER:latest,ADMIN_PASSWORD=ADMIN_PASSWORD:latest,FLASK_SECRET_KEY=FLASK_SECRET_KEY:latest"')
        else:
            print("   You appear to be running locally.")
            print("   Ensure you have a .env file or exported environment variables.")
        sys.exit(1)

    # Node.js is required for yt-dlp JS challenge solving (age-restricted videos).
    try:
        node_result = subprocess.run(
            ["node", "--version"],
            capture_output=True,
            text=True,
            check=False,
        )
        node_version_text = (node_result.stdout or node_result.stderr or "").strip()
    except FileNotFoundError:
        node_version_text = ""

    node_version_match = re.match(r"v?(\d+)\.(\d+)\.(\d+)", node_version_text)
    node_major = int(node_version_match.group(1)) if node_version_match else 0
    if node_major < 22:
        print("\n" + "!" * 60)
        print("❌ STARTUP ERROR: Node.js 22+ is required for yt-dlp JS challenge solving.")
        print("!" * 60)
        if node_version_text:
            print(f"Detected Node.js version: {node_version_text}")
        else:
            print("Node.js was not found on PATH.")
        if os.environ.get("K_SERVICE"):
            print("   You appear to be running on Google Cloud Run.")
            print("   Ensure the container image installs Node.js 22+.")
        else:
            print("   Install Node.js 22+ and ensure it is on PATH.")
        sys.exit(1)

    # If cookies.txt is provided, verify it can access an age-gated video.
    if os.path.exists("cookies.txt"):
        try:
            import yt_dlp
        except Exception as e:
            print(f"⚠️  Warning: Unable to import yt-dlp for cookie validation: {type(e).__name__}")
        else:
            test_video_id = os.environ.get("YOUTUBE_COOKIE_TEST_VIDEO_ID", "BgK_Er7WZVg")
            test_url = f"https://www.youtube.com/watch?v={test_video_id}"
            ydl_opts = {
                "quiet": True,
                "no_warnings": True,
                "noplaylist": True,
                "cookiefile": "cookies.txt",
                "socket_timeout": 10,
                "js_runtimes": {"node": {}},
                "remote_components": ["ejs:github"],
            }
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    ydl.extract_info(test_url, download=False)
                print(f"✅ cookies.txt validated for age-restricted access (video {test_video_id}).")
            except Exception as e:
                print("⚠️  Warning: cookies.txt present but could not validate age-restricted access.")
                print(f"   Details: {type(e).__name__}")
                print("   You may need to refresh cookies or verify the account.")

    if ADMIN_USER and (not GOOGLE_CLIENT_ID or not GOOGLE_CLIENT_SECRET):
        print("\n⚠️  WARNING: ADMIN_USER is set, but client_secret.json is missing or invalid.")
        print(f"   Expected file at: {CLIENT_SECRET_FILE}")
        print("   Google Authentication will be disabled, falling back to Basic Auth only.")
        print("   Ensure you have a valid client_secret.json file or 'CLIENT_SECRET_JSON' in Secret Manager.")
    elif ADMIN_USER:
        print("✅ Google Authentication enabled.")
    else:
        print("ℹ️  Google Authentication disabled (ADMIN_USER not set).")

    # Check for required templates
    required_templates = ['rate.html', 'play.html', 'admin.html']
    missing_templates = []
    for t in required_templates:
        if not os.path.exists(os.path.join('templates', t)):
            missing_templates.append(t)

    if missing_templates:
        print("\n" + "!" * 60)
        print("❌ STARTUP ERROR: Missing HTML templates.")
        print("!" * 60)
        print("The following templates are missing in the 'templates/' directory:")
        for t in missing_templates:
            print(f"   - {t}")
        sys.exit(1)


def check_firestore_access(db_client):
    """Verifies access to the specific collection and warns if empty."""
    print(f"🔍 Checking access to Firestore collection: {COLLECTION_NAME}...")
    try:
        # Attempt to fetch a single document to verify read permissions and data existence
        docs = list(db_client.collection(COLLECTION_NAME).limit(1).stream())
        if not docs:
            print(f"⚠️  WARNING: The Firestore collection '{COLLECTION_NAME}' appears to be empty.")
            print("   The application will start, but you may not see any videos.")
            print("   Run 'python scrape_to_firestore.py' to populate the database.")
        else:
            print(f"✅ Firestore collection '{COLLECTION_NAME}' is accessible and contains data.")
    except Exception as e:
        print("\n" + "!" * 60)
        print(f"❌ STARTUP ERROR: Could not read from collection '{COLLECTION_NAME}'.")
        print("!" * 60)
        print(f"Error details: {type(e).__name__}")
        print("\nINSTRUCTIONS:")
        print("   1. Ensure the Service Account has 'Cloud Datastore User' permissions.")
        print("   2. Verify the collection name is correct.")
        sys.exit(1)


def get_client_ip() -> str:
    return request.remote_addr or "unknown"


def get_csrf_token() -> str:
    token = session.get(CSRF_TOKEN_KEY)
    if not token:
        token = secrets.token_urlsafe(32)
        session[CSRF_TOKEN_KEY] = token
    return token


def validate_csrf() -> bool:
    token = session.get(CSRF_TOKEN_KEY)
    if not token:
        return False
    submitted = request.form.get("csrf_token") or request.headers.get("X-CSRF-Token")
    if not submitted:
        return False
    return secrets.compare_digest(token.encode(), submitted.encode())


def reserve_attempt(keys, limit, window):
    """Reserve all dimensions together. Only successful Basic logins release early."""
    global next_rate_cleanup
    with RATE_LIMIT_LOCK:
        now = time.monotonic()
        if now >= next_rate_cleanup:
            for key, bucket in list(RATE_LIMIT_BUCKETS.items()):
                if not bucket or bucket[-1] <= now:
                    del RATE_LIMIT_BUCKETS[key]
            next_rate_cleanup = now + 60
        missing = 0
        retry = 0
        for key in keys:
            bucket = RATE_LIMIT_BUCKETS.get(key)
            if bucket is None:
                missing += 1
                continue
            bucket[:] = [expiry for expiry in bucket if expiry > now]
            if len(bucket) >= limit:
                retry = max(retry, math.ceil(bucket[0] - now))
        if retry or len(RATE_LIMIT_BUCKETS) + missing > MAX_RATE_KEYS:
            raise TooManyRequests(retry_after=retry or 60)
        expiry = now + window
        for key in keys:
            RATE_LIMIT_BUCKETS.setdefault(key, []).append(expiry)
        return expiry


def authenticate_basic_request():
    auth = request.authorization
    if not auth or auth.type != "basic":
        return None
    username = auth.username or ""
    keys = (f"login:ip:{get_client_ip()}", f"login:user:{username[:320]}")
    expiry = reserve_attempt(keys, LOGIN_RATE_LIMIT, LOGIN_RATE_WINDOW_SECONDS)
    user = resolve_basic_user(username, auth.password)
    if user:
        with RATE_LIMIT_LOCK:
            for key in keys:
                bucket = RATE_LIMIT_BUCKETS.get(key, [])
                if expiry in bucket:
                    bucket.remove(expiry)
                    if not bucket:
                        del RATE_LIMIT_BUCKETS[key]
        if session.get("basic_user") != username:
            session.clear()
            session.update(basic_user=username, prefer_legacy=True)
    return user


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


def collect_genres_for_user(videos: list, user: dict, base_genres: Optional[set] = None) -> list:
    unique_genres = set(base_genres or [])
    for video_data in videos:
        rating = extract_user_rating(video_data, user)
        if rating.get("genre_override"):
            unique_genres.add(rating.get("genre_override"))
    unique_genres.discard("Unknown")
    return sorted(unique_genres)

def get_cached_video(db, video_id: str) -> Optional[dict]:
    cache = ensure_musicvideos_cache(db)
    return cache.get("by_id", {}).get(video_id)

def rating_key_for_user_id(user_id: str) -> str:
    token = base64.urlsafe_b64encode(user_id.encode("utf-8")).decode("ascii").rstrip("=")
    return token or "user"


def get_user_doc(user_id: str) -> Optional[dict]:
    if not db:
        return None
    doc = db.collection(USERS_COLLECTION).document(user_id).get()
    return doc.to_dict() if doc.exists else None


def ensure_user_record(
    user_id: str,
    role: str,
    auth_provider: str,
    email: Optional[str] = None,
) -> Optional[dict]:
    if not db:
        return None
    doc_ref = db.collection(USERS_COLLECTION).document(user_id)
    doc = doc_ref.get()
    data = doc.to_dict() if doc.exists else {}
    rating_key = data.get("rating_key") or rating_key_for_user_id(user_id)
    if data.get("status", "active") != "active":
        return data
    provider = data.get("auth_provider")
    if auth_provider == "google" and user_id != ADMIN_USER and provider not in (None, "google", "any"):
        # A matching email alone does not link a Basic-only account.
        return None
    update = {
        "rating_key": rating_key,
        "role": role,
        "status": "active",
        "auth_provider": provider or auth_provider,
    }
    if email:
        update["email"] = email
    if not doc.exists:
        update["created_at"] = firestore.SERVER_TIMESTAMP
    changes = {key: value for key, value in update.items() if data.get(key) != value}
    if changes:
        doc_ref.set(changes, merge=True)
        data.update(changes)
    return data


def build_user_context(user_id: str, auth_provider: str, user_doc: Optional[dict], default_role: str) -> Optional[dict]:
    if not user_doc or user_doc.get("status", "active") != "active":
        return None
    rating_key = user_doc.get("rating_key") or rating_key_for_user_id(user_id)
    role = (user_doc or {}).get("role") or default_role
    return {"id": user_id, "role": role, "auth_provider": auth_provider, "rating_key": rating_key}


def resolve_basic_user(username: str, password: str) -> Optional[dict]:
    if not username or not password or "/" in username or len(username) > 320:
        return None
    if username == ADMIN_USER:
        if not secrets.compare_digest(password.encode(), ADMIN_PASSWORD.encode()):
            return None
        user_doc = ensure_user_record(
            username,
            role="admin",
            auth_provider="basic",
        )
        return build_user_context(username, "basic", user_doc, default_role="admin")

    user_doc = get_user_doc(username)
    if not user_doc:
        return None
    if user_doc.get("auth_provider") not in ("basic", "any"):
        return None
    stored_hash = user_doc.get("password_hash")
    if not stored_hash or not check_password_hash(stored_hash, password):
        return None
    return build_user_context(username, "basic", dict(user_doc, role="user"), default_role="user")


def resolve_google_user(email: str) -> Optional[dict]:
    user_doc = ensure_user_record(
        email, role="admin" if email == ADMIN_USER else "user",
        auth_provider="google", email=email,
    )
    return build_user_context(email, "google", user_doc, default_role="user")


def resolve_request_user() -> Optional[dict]:
    email = session.get("google_user")
    if email:
        # Only the OAuth callback may register users. Recheck access on every request.
        doc = get_user_doc(email) if GOOGLE_AUTH_ENABLED else None
        if doc and (email == ADMIN_USER or doc.get("auth_provider") in ("google", "any")):
            user = build_user_context(email, "google", doc, default_role="user")
            if user:
                user["role"] = "admin" if email == ADMIN_USER else "user"
                return user
        session.clear()
        session["google_attempted"] = True
        return None
    return authenticate_basic_request()


def current_user() -> dict:
    user = getattr(g, "current_user", None)
    if not user:
        raise RuntimeError("User context missing for authenticated route.")
    return user


LAST_SEEN_INTERVAL = timedelta(minutes=15)


def touch_user_activity(user: dict) -> None:
    if not db or not user:
        return
    now = datetime.now(timezone.utc)
    session_key = f"last_seen_at:{user.get('id')}"
    last_seen_str = session.get(session_key)
    if last_seen_str:
        try:
            last_seen = datetime.fromisoformat(last_seen_str)
            if last_seen.tzinfo is None:
                last_seen = last_seen.replace(tzinfo=timezone.utc)
            if now - last_seen < LAST_SEEN_INTERVAL:
                return
        except ValueError:
            pass
    try:
        db.collection(USERS_COLLECTION).document(user["id"]).update(
            {"last_seen_at": firestore.SERVER_TIMESTAMP}
        )
        session[session_key] = now.isoformat()
    except Exception as e:
        print(f"⚠️  Failed to update user activity: {type(e).__name__}")


# Perform checks before initializing the app
check_prerequisites()

# --- Rating Descriptions ---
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

# --- Flask App Initialization ---
app = Flask(__name__)
app.secret_key = FLASK_SECRET_KEY
app.config["MAX_CONTENT_LENGTH"] = 128 * 1024
proxy_hops = int(os.environ.get("TRUSTED_PROXY_HOPS", "1" if os.environ.get("K_SERVICE") else "0"))
if proxy_hops > 0:
    app.wsgi_app = ProxyFix(app.wsgi_app, x_for=proxy_hops, x_proto=1, x_host=0)
if os.environ.get("TRUSTED_HOSTS"):
    app.config["TRUSTED_HOSTS"] = [host.strip() for host in os.environ["TRUSTED_HOSTS"].split(",")]
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
if os.environ.get("K_SERVICE") or os.environ.get("FORCE_HTTPS") == "1":
    app.config["SESSION_COOKIE_SECURE"] = True

@app.before_request
def start_request_timer():
    g.request_start = time.perf_counter()
    g.csp_nonce = secrets.token_urlsafe(24)

# --- OAuth Initialization ---
oauth = OAuth(app)
google = None
if ADMIN_USER and GOOGLE_CLIENT_ID and GOOGLE_CLIENT_SECRET:
    google = oauth.register(
        name='google',
        client_id=GOOGLE_CLIENT_ID,
        client_secret=GOOGLE_CLIENT_SECRET,
        server_metadata_url='https://accounts.google.com/.well-known/openid-configuration',
        client_kwargs={'scope': 'openid email', 'default_timeout': 20}
    )
GOOGLE_AUTH_ENABLED = bool(google)


@app.context_processor
def inject_csrf_token():
    return {"csrf_token": get_csrf_token()}

@app.context_processor
def inject_request_timing():
    start = getattr(g, "request_start", None)
    if start is None:
        return {}
    elapsed_ms = (time.perf_counter() - start) * 1000
    return {"request_duration_ms": elapsed_ms}

# Verify collection access
if db:
    check_firestore_access(db)
else:
    print("\n" + "!" * 60)
    print("❌ STARTUP ERROR: Could not connect to Firestore.")
    print("!" * 60)
    sys.exit(1)

@app.template_test("web_url")
def is_web_url(value):
    if not isinstance(value, str) or not value.isprintable() or any(char.isspace() for char in value):
        return False
    try:
        url = urlsplit(value)
        return bool(url.scheme in ("https", "http") and url.hostname and url.username is None)
    except ValueError:
        return False


@app.after_request
def add_security_headers(response):
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Content-Security-Policy"] = "frame-ancestors 'none'; base-uri 'none'; object-src 'none'"
    if request.endpoint != "static":
        response.headers["Cache-Control"] = "private, no-store"
    if response.mimetype == "text/html" and g.get("csp_nonce"):
        # Check third-party player and OAuth resources before enforcing these directives.
        response.headers["Content-Security-Policy-Report-Only"] = (
            f"default-src 'self'; script-src 'self' 'nonce-{g.csp_nonce}' https://www.youtube.com "
            "https://accounts.google.com https://s.ytimg.com; "
            "frame-src https://www.youtube.com https://accounts.google.com; "
            "connect-src 'self' https://www.googleapis.com https://accounts.google.com; "
            "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com https://accounts.google.com; "
            "font-src 'self' https://fonts.gstatic.com; img-src 'self' data:"
        )
    if request.is_secure:
        response.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
    return response

@app.errorhandler(Exception)
def request_error(error):
    # Preserve status codes, WWW-Authenticate, Retry-After and other protocol headers.
    if isinstance(error, HTTPException):
        return error
    app.logger.error("Request failed on %s (%s)", request.endpoint, type(error).__name__)
    if request.path.startswith("/api/") or request.accept_mimetypes.best == "application/json":
        return {"error": "Request failed."}, 500
    return "Request failed. Please try again later.", 500


def stream_import(generate):
    def safe_stream():
        try:
            yield from generate()
        except Exception as error:
            app.logger.error("Import failed (%s)", type(error).__name__)
            yield "\nImport interrupted. Check the results before retrying.\n"

    return Response(stream_with_context(safe_stream()), mimetype="text/plain")


# --- Auth Decorator ---
def authenticate():
    """Sends a 401 response that enables basic auth."""
    return Response(
    'Could not verify your access level for that URL.\n'
    'You have to login with proper credentials', 401,
    {'WWW-Authenticate': 'Basic realm="Login Required"'})

def requires_auth(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        user = resolve_request_user()
        if user:
            g.current_user = user
            touch_user_activity(user)
            return f(*args, **kwargs)

        if request.path.startswith("/api/") or request.accept_mimetypes.best == "application/json":
            return {"error": "Sign-in required."}, 401
        if GOOGLE_AUTH_ENABLED and not session.get('prefer_legacy'):
            if session.get('google_attempted'):
                return Response(f"Access denied. Please sign in again.<br><a href='{url_for('login_google')}'>Try again</a><br>or <a href='{url_for('login_legacy')}'>Legacy Login</a>", 403)

            return redirect(url_for('login_google'))

        return authenticate()
    return decorated

def requires_admin(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        user = current_user()
        if user.get("role") != "admin":
            return Response("Access Denied: Admin privileges required.", 403)
        return f(*args, **kwargs)
    return decorated


def requires_csrf(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if request.method in ("POST", "PUT", "PATCH", "DELETE"):
            if not validate_csrf():
                return Response("CSRF validation failed.", 403)
        return f(*args, **kwargs)
    return decorated

# --- Helper Functions ---
def extract_index_error_info(error: Exception):
    """Return dict with info when Firestore reports a missing composite index."""
    message = str(error)
    if "requires an index" not in message:
        raise error
    link_match = re.search(r"https://console\.firebase\.google\.com/\S+", message)
    link = link_match.group(0) if link_match else None
    if "currently building" in message:
        summary = "Firestore index is still building; try again in a few minutes."
    else:
        summary = "Firestore query requires a composite index."
    if current_user().get("role") != "admin":
        return {"summary": "Catalog temporarily unavailable."}
    return {"summary": summary, "link": link}


def get_last_activity_ts(user_data: dict) -> Optional[datetime]:
    value = user_data.get("last_seen_at") or user_data.get("created_at")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value
    return None


def format_ts(value: Optional[datetime]) -> str:
    if not value:
        return "never"
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def is_protected_user(user_id: str, user_data: dict, current_user_id: str) -> bool:
    if user_id == current_user_id:
        return True
    if ADMIN_USER and user_id == ADMIN_USER:
        return True
    if user_data.get("role") == "admin":
        return True
    return False


def delete_user_and_ratings(user_id: str, *, expected_update_time=None) -> dict:
    """Remove personal data in retryable batches before removing the account."""
    result = {"deleted": False, "ratings_removed": 0}
    try:
        user_ref = db.collection(USERS_COLLECTION).document(user_id)
        snapshot = user_ref.get()
        if not snapshot.exists:
            return result
        # A purge can take time. Skip accounts that changed since the inactivity check.
        if expected_update_time is not None and snapshot.update_time != expected_update_time:
            return result
        data = snapshot.to_dict() or {}
        if user_id == ADMIN_USER or data.get("role") == "admin":
            return result
        key = data.get("rating_key") or rating_key_for_user_id(user_id)
        field = f"ratings.{key}"

        # Read only this user's field. Finish the stream before issuing writes.
        # select() expects an escaped field path. update() escapes each component itself.
        projection = firestore.Client.field_path("ratings", key)
        videos = db.collection(COLLECTION_NAME).select([projection]).stream()
        refs = [doc.reference for doc in videos
                if key in ((doc.to_dict() or {}).get("ratings") or {})]
        for offset in range(0, len(refs), 400):
            group = refs[offset:offset + 400]
            batch = db.batch()
            for ref in group:
                batch.update(ref, {field: firestore.DELETE_FIELD})
            commit_catalog_batch(db, batch)
            invalidate_catalog_cache()
            result["ratings_removed"] += len(group)

        requests = db.collection(IMPORT_REQUESTS_COLLECTION)
        for name in ("requested_by", "processed_by"):
            query = requests.where(filter=FieldFilter(name, "==", user_id)).select([])
            refs = [doc.reference for doc in query.stream()]
            for offset in range(0, len(refs), 400):
                batch = db.batch()
                for ref in refs[offset:offset + 400]:
                    if name == "requested_by":
                        batch.delete(ref)
                    else:
                        batch.update(ref, {name: firestore.DELETE_FIELD})
                batch.commit()

        # Do not delete a user whose record changed during cleanup.
        user_ref.delete(option=db.write_option(last_update_time=snapshot.update_time))
        result["deleted"] = True
    except Exception:
        app.logger.error("Account cleanup failed")
        result["error"] = "Account cleanup incomplete. Please retry."
    return result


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


def get_filtered_videos_list(db, filters, user, videos: Optional[list] = None):
    """Reusable function to filter videos based on user-specific criteria."""
    try:
        candidate_videos = []
        if videos is None:
            cache = ensure_musicvideos_cache(db)
            videos = cache.get("videos") or []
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
        return candidate_videos, None
    except ServiceUnavailable:
        raise
    except Exception as e:
        print(f"An error occurred while fetching/filtering videos: {type(e).__name__}")
        return [], extract_index_error_info(e)


def imports_restricted():
    return "K_SERVICE" in os.environ and not os.path.isfile("cookies.txt")


def validate_import(kind, payload):
    if not payload or len(payload) > MAX_IMPORT_PAYLOAD_LEN:
        raise BadRequest("Missing or oversized import.")
    try:
        if kind == "substack":
            return publication_url(payload, archive=True)
        if kind == "playlist":
            return youtube_id(payload, playlist=True)
        if kind == "video_ids":
            ids = parse_video_ids(payload)
            if len(ids) <= MAX_IMPORT_VIDEO_IDS:
                return ids
    except ValueError:
        pass
    raise BadRequest("Invalid import. Check the URL, IDs and number of entries.")


def import_limit(name, default="0"):
    value = request.form.get(name, default).strip()
    if not re.fullmatch(r"[0-9]{1,9}", value):
        raise BadRequest("Limits must be nonnegative integers.")
    return int(value)


# --- Auth Routes ---
@app.route('/login/google')
def login_google():
    if not google:
        print("⚠️  Google Login requested but 'google' client is not initialized.")
        return redirect(url_for('index'))

    reserve_attempt((f"login_google:ip:{get_client_ip()}",), LOGIN_RATE_LIMIT, LOGIN_RATE_WINDOW_SECONDS)

    extra_params = {"prompt": "select_account"} if session.get("google_user") else {}
    session.clear()
    session["google_attempted"] = True
    redirect_uri = url_for("auth_google_callback", _external=True)
    try:
        return google.authorize_redirect(redirect_uri, **extra_params)
    except Exception:
        app.logger.warning("Google sign-in unavailable")
        return "Sign-in temporarily unavailable.", 503


@app.route("/google/callback")
def auth_google_callback():
    if not google or not session.get("google_attempted"):
        return redirect(url_for("index"))
    try:
        # Authlib validates the OAuth state and the OpenID Connect ID token.
        info = google.authorize_access_token().get("userinfo") or {}
        email = info.get("email")
        verified = info.get("email_verified")
        if (isinstance(email, str) and "@" in email and "/" not in email and len(email) <= 320
                and (verified is True or verified == "true") and resolve_google_user(email)):
            session.clear()
            session["google_user"] = email
            return redirect(url_for("index"))
    except Exception:
        app.logger.warning("Google sign-in failed")
    session.clear()
    session["google_attempted"] = True
    return render_template("login.html", google_enabled=True, login_failed=True), 403


@app.route('/login/legacy')
def login_legacy():
    session.clear()
    session['prefer_legacy'] = True
    if authenticate_basic_request():
        return redirect(url_for('rating_mode'))
    return authenticate()

@app.post('/logout')
@requires_csrf
def logout():
    session.clear()
    return redirect(url_for('index'))

@app.route('/privacy')
def privacy():
    return render_template('privacy.html', current_date=datetime.now().strftime("%Y-%m-%d"))

@app.route('/tos')
def tos():
    return render_template('tos.html', current_date=datetime.now().strftime("%Y-%m-%d"))

@app.route("/")
def index():
    """
    Landing page. Redirects to app if logged in, else shows login page.
    """
    if resolve_request_user():
        return redirect(url_for('rating_mode'))

    return render_template("login.html", google_enabled=GOOGLE_AUTH_ENABLED)


@app.route("/rate", methods=['GET'])
@requires_auth
def rating_mode():
    """
    Presents a random, unrated music video to the user.
    """
    if not db:
        raise ServiceUnavailable()

    user = current_user()
    index_error = None
    unrated_videos = []
    selected_video = None
    selected_video_id = (request.args.get("video_id") or "").strip() or None
    videos_left = 0

    # Fetch genres and unrated videos in one pass using the cache.
    try:
        cache = ensure_musicvideos_cache(db)
        videos = cache.get("videos") or []
        base_genres = cache.get("base_genres") or set()
        unique_genres = set(base_genres)
        for data in videos:
            if not data:
                continue
            rating = extract_user_rating(data, user)
            if rating.get("genre_override"):
                unique_genres.add(rating.get("genre_override"))
            if selected_video_id and data.get("video_id") == selected_video_id:
                selected_video = merge_user_rating(data, user)
            if not rating.get("rated_at"):
                unrated_videos.append(merge_user_rating(data, user))

        unique_genres.discard("Unknown")
        sorted_genres = sorted(list(unique_genres))
        videos_left = len(unrated_videos)
    except ServiceUnavailable:
        raise
    except Exception as e:
        print(f"An error occurred while fetching videos: {type(e).__name__}")
        index_error = extract_index_error_info(e)
        sorted_genres = []
        unrated_videos = []
        videos_left = 0

    if selected_video_id:
        if not selected_video:
            return "Video not found.", 404
        return render_template('rate.html', video=selected_video, genres=sorted_genres, music_ratings=MUSIC_RATINGS, video_ratings=VIDEO_RATINGS, videos_left=videos_left, index_error=index_error)

    if not unrated_videos:
        return render_template('rate.html', video=None, genres=sorted_genres, music_ratings=MUSIC_RATINGS, video_ratings=VIDEO_RATINGS, videos_left=0, index_error=index_error)

    # Select a random video from the fetched list
    video = random.choice(unrated_videos)

    return render_template('rate.html', video=video, genres=sorted_genres, music_ratings=MUSIC_RATINGS, video_ratings=VIDEO_RATINGS, videos_left=videos_left, index_error=index_error)


@app.route('/play', methods=['GET', 'POST'])
@requires_auth
@requires_csrf
def playing_mode():
    """
    Presents a random, filtered music video to the user, with editing capabilities.
    """
    if not db:
        raise ServiceUnavailable()

    user = current_user()

    # --- Get Filter Criteria ---
    # Filters can come from a POST (submitting the filter form) or GET (direct link, or redirect after save)
    source = request.form if request.method == 'POST' else request.args

    current_filters = play_filters(source, request.method == 'POST')

    cache = ensure_musicvideos_cache(db)
    cached_videos = cache.get("videos") or []
    filtered_videos, index_error = get_filtered_videos_list(db, current_filters, user, videos=cached_videos)

    videos_count = len(filtered_videos)

    # Select video
    video = None
    selected_video_id = source.get('selected_video_id')

    if filtered_videos:
        if selected_video_id:
            video = next((v for v in filtered_videos if v.get('video_id') == selected_video_id), None)
        
        if not video:
            video = random.choice(filtered_videos)

    # --- Fetch All Genres for Dropdowns ---
    try:
        base_genres = cache.get("base_genres") or set()
        sorted_genres = collect_genres_for_user(cached_videos, user, base_genres)
    except Exception as e:
        print(f"An error occurred while fetching genres: {type(e).__name__}")
        sorted_genres = []

    export_message = request.args.get('export_message')

    return render_template(
        'play.html',
        video=video,
        genres=sorted_genres,
        filters=current_filters,
        music_ratings=MUSIC_RATINGS,
        video_ratings=VIDEO_RATINGS,
        videos_count=videos_count,
        playlist=filtered_videos,
        export_message=export_message,
        index_error=index_error,
        google_client_id=GOOGLE_CLIENT_ID,
    )

@app.route("/admin")
@requires_auth
def admin_mode():
    """
    Secret admin page with database statistics.
    """
    if not db:
        raise ServiceUnavailable()

    user = current_user()
    is_admin = user.get("role") == "admin"

    try:
        # Fetch all documents from cache to calculate stats.
        cache = ensure_musicvideos_cache(db)
        videos = cache.get("videos") or []
        total_entries = len(videos)

        rated_count = 0
        favorite_count = 0
        rejected_count = 0
        genre_counts = {}

        for data in videos:
            if not data:
                continue

            rating = extract_user_rating(data, user)
            if rating.get("rated_at"):
                rated_count += 1
            if rating.get("favorite"):
                favorite_count += 1
            if rating.get("rejected"):
                rejected_count += 1

            genre = rating.get("genre_override") or data.get("genre") or "Unknown"
            genre_counts[genre] = genre_counts.get(genre, 0) + 1

        def calc_pct(count, total):
            return round((count / total) * 100, 1) if total > 0 else 0.0

        stats = {
            'total_entries': total_entries,
            'rated_count': rated_count,
            'rated_pct': calc_pct(rated_count, total_entries),
            'favorite_count': favorite_count,
            'favorite_pct': calc_pct(favorite_count, total_entries),
            'rejected_count': rejected_count,
            'rejected_pct': calc_pct(rejected_count, total_entries),
            'genre_stats': []
        }

        # Sort genres by count descending
        sorted_genres = sorted(genre_counts.items(), key=lambda x: x[1], reverse=True)
        for genre, count in sorted_genres:
            stats['genre_stats'].append({
                'name': genre,
                'count': count,
                'pct': calc_pct(count, total_entries)
            })

        # Safeguard: Detect if running in cloud without cookies
        import_restricted = imports_restricted()

        # Determine Authentication Status
        auth_status = f"{user.get('id')} ({user.get('role')})"

        import_requests = []
        if is_admin:
            try:
                req_docs = db.collection(IMPORT_REQUESTS_COLLECTION).where("status", "==", "pending").stream()
                for req in req_docs:
                    req_data = req.to_dict() or {}
                    req_data["id"] = req.id
                    import_requests.append(req_data)
                import_requests.sort(
                    key=lambda r: r.get("created_at") or datetime.min.replace(tzinfo=timezone.utc),
                    reverse=True,
                )
                import_requests = import_requests[:50]
            except Exception as e:
                print(f"An error occurred while fetching import requests: {type(e).__name__}")

        users = []
        inactive_days = request.args.get("inactive_days", type=int)
        if is_admin:
            try:
                now = datetime.now(timezone.utc)
                # Get all videos to count ratings per user
                video_docs = videos

                for doc in db.collection(USERS_COLLECTION).stream():
                    data = doc.to_dict() or {}
                    user_id = doc.id
                    last_seen = get_last_activity_ts(data)
                    inactive = False
                    if inactive_days and last_seen:
                        inactive = (now - last_seen).days >= inactive_days

                    # Count ratings for this user using the same logic as General Statistics
                    ratings_count = 0
                    # Create user object with rating_key for extract_user_rating
                    user_rating_key = data.get("rating_key") or rating_key_for_user_id(user_id)
                    user_obj = {"id": user_id, "rating_key": user_rating_key, "role": data.get("role") or "user"}
                    for video_data in video_docs:
                        if not video_data:
                            continue
                        rating = extract_user_rating(video_data, user_obj)
                        if rating.get("rated_at"):
                            ratings_count += 1

                    # Format date only (without time)
                    last_seen_date = last_seen.strftime("%Y-%m-%d") if last_seen else "Never"

                    users.append({
                        "id": user_id,
                        "role": data.get("role") or "user",
                        "ratings_count": ratings_count,
                        "last_seen": last_seen,
                        "last_seen_display": format_ts(last_seen),
                        "last_seen_date": last_seen_date,
                        "inactive": inactive,
                        "protected": is_protected_user(user_id, data, user.get("id")),
                    })
                users.sort(key=lambda u: (u["protected"], u["id"]))
            except Exception as e:
                print(f"An error occurred while fetching users: {type(e).__name__}")

        return render_template(
            'admin.html',
            stats=stats,
            import_restricted=import_restricted,
            auth_status=auth_status,
            user_id=user.get("id"),
            is_admin=is_admin,
            import_requests=import_requests,
            request_submitted=bool(request.args.get("request_submitted")),
            request_message=request.args.get("request_message"),
            users=users,
            user_message=request.args.get("user_message"),
            inactive_days=inactive_days or "",
        )

    except ServiceUnavailable:
        raise
    except Exception as e:
        return request_error(e)


@app.route("/admin/database")
@requires_auth
@requires_admin
def admin_database():
    """Admin database view with sortable, filterable table."""
    if not db:
        raise ServiceUnavailable()
    user = current_user()

    def serialize_value(value):
        if isinstance(value, datetime):
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            return value.astimezone(timezone.utc).strftime("%Y-%m-%d")
        if value is None:
            return ""
        return str(value)

    try:
        cache = ensure_musicvideos_cache(db)
        videos = cache.get("videos") or []
        rows = []
        for data in videos:
            rating = extract_user_rating(data, user)
            genre_override = rating.get("genre_override")
            genre_original = data.get("genre")
            genre_override_value = serialize_value(genre_override)
            genre_original_value = serialize_value(genre_original)
            normalized_override = genre_override_value.strip().casefold() if genre_override_value else ""
            normalized_original = genre_original_value.strip().casefold() if genre_original_value else ""
            genre_overridden = bool(genre_override_value) and normalized_override != normalized_original
            row = {
                "video_id": data.get("video_id"),
                "artist": serialize_value(data.get("artist")),
                "track": serialize_value(data.get("track")),
                "youtube_max_resolution": serialize_value(data.get("youtube_max_resolution")),
                "date_youtube": serialize_value(data.get("date_youtube")),
                "date_substack": serialize_value(data.get("date_substack")),
                "date_prism": serialize_value(data.get("date_prism")),
                "date_rated": serialize_value(rating.get("rated_at")),
                "source": serialize_value(data.get("source")),
                "genre": genre_override_value or genre_original_value,
                "genre_original": genre_original_value,
                "genre_overridden": genre_overridden,
                "genre_ai_fidelity": serialize_value(data.get("genre_ai_fidelity")),
                "genre_ai_remarks": serialize_value(data.get("genre_ai_remarks")),
                "ai_model": serialize_value(data.get("ai_model")),
            }
            filter_parts = [
                row["video_id"],
                row["artist"],
                row["track"],
                row["youtube_max_resolution"] + "p" if row["youtube_max_resolution"] else "",
                row["date_youtube"],
                row["date_substack"],
                row["date_prism"],
                row["date_rated"],
                row["source"],
                row["genre"],
                row["genre_original"],
                genre_override_value,
                row["genre_ai_fidelity"],
                row["genre_ai_remarks"],
                row["ai_model"],
            ]
            row["filter_text"] = " ".join(part for part in filter_parts if part).lower()
            rows.append(row)

        return render_template(
            'admin_database.html',
            rows=rows,
            total_entries=len(rows),
        )
    except ServiceUnavailable:
        raise
    except Exception as e:
        return request_error(e)


@app.route("/request-import", methods=["POST"])
@requires_auth
@requires_csrf
def request_import():
    """Allow non-admin users to suggest new imports for review."""
    if not db:
        raise ServiceUnavailable()

    user = current_user()
    request_type = (request.form.get("request_type") or "").strip()
    payload = (request.form.get("payload") or "").strip()
    notes = (request.form.get("notes") or "").strip()

    if len(notes) > MAX_IMPORT_NOTES_LEN:
        raise BadRequest("Notes too long.")
    normalized = validate_import(request_type, payload)
    payload = ", ".join(normalized) if request_type == "video_ids" else normalized
    user_key = f"import_request:user:{user.get('id')}"
    ip_key = f"import_request:ip:{get_client_ip()}"
    reserve_attempt((user_key, ip_key), IMPORT_REQUEST_RATE_LIMIT, IMPORT_REQUEST_WINDOW_SECONDS)

    data = {
        "requested_by": user.get("id"),
        "request_type": request_type,
        "payload": payload,
        "notes": notes,
        "status": "pending",
        "created_at": firestore.SERVER_TIMESTAMP,
    }
    try:
        db.collection(IMPORT_REQUESTS_COLLECTION).add(data)
    except Exception as e:
        return request_error(e)

    return redirect(url_for("admin_mode", request_submitted="1"))


@app.route("/admin/import-request/<string:request_id>", methods=["POST"])
@requires_auth
@requires_admin
@requires_csrf
def update_import_request(request_id):
    """Update status for an import request."""
    if not db:
        raise ServiceUnavailable()

    user = current_user()
    status = (request.form.get("status") or "").strip()
    if status not in {"approved", "rejected", "imported"}:
        return "Invalid status.", 400

    try:
        db.collection(IMPORT_REQUESTS_COLLECTION).document(request_id).update({
            "status": status,
            "processed_by": user.get("id"),
            "processed_at": firestore.SERVER_TIMESTAMP,
        })
    except Exception as e:
        return request_error(e)

    return redirect(url_for("admin_mode"))


@app.route("/admin/users/delete", methods=["POST"])
@requires_auth
@requires_admin
@requires_csrf
def delete_user():
    """Delete a user and remove their ratings."""
    if not db:
        raise ServiceUnavailable()
    user = current_user()
    user_id = (request.form.get("user_id") or "").strip()
    if not user_id:
        return redirect(url_for("admin_mode", user_message="Missing user id."))

    user_doc = get_user_doc(user_id)
    if not user_doc:
        return redirect(url_for("admin_mode", user_message="User not found."))

    if is_protected_user(user_id, user_doc, user.get("id")):
        return redirect(url_for("admin_mode", user_message="Cannot delete protected user."))

    result = delete_user_and_ratings(user_id)
    if result.get("deleted"):
        msg = f"Deleted {user_id} and removed {result.get('ratings_removed', 0)} rating entries."
    else:
        msg = result.get("error", f"Failed to delete user {user_id}.")
    return redirect(url_for("admin_mode", user_message=msg))


@app.route("/admin/users/self-delete", methods=["POST"])
@requires_auth
@requires_csrf
def delete_own_account():
    """Allow non-admin users to delete their own account and ratings."""
    if not db:
        raise ServiceUnavailable()
    user = current_user()
    if user.get("role") == "admin":
        return redirect(url_for("admin_mode", user_message="Admin account cannot be deleted."))

    user_id = user.get("id")
    if not user_id:
        return redirect(url_for("admin_mode", user_message="Missing user id."))

    result = delete_user_and_ratings(user_id)
    if result.get("deleted"):
        session.clear()
        return redirect(url_for("index"))

    return redirect(url_for("admin_mode", user_message=result.get("error", "Failed to delete your account.")))


@app.route("/admin/users/purge", methods=["POST"])
@requires_auth
@requires_admin
@requires_csrf
def purge_inactive_users():
    """Delete users inactive for N days and remove their ratings."""
    if not db:
        raise ServiceUnavailable()
    user = current_user()
    raw_days = (request.form.get("inactive_days") or "").strip()
    try:
        days = int(raw_days)
        cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    except (ValueError, OverflowError):
        raise BadRequest("Invalid inactivity period.") from None
    if days <= 0:
        raise BadRequest("Inactive days must be at least one.")

    deleted = 0
    removed = 0

    for doc in list(db.collection(USERS_COLLECTION).stream()):
        data = doc.to_dict() or {}
        if is_protected_user(doc.id, data, user.get("id")):
            continue
        last_seen = get_last_activity_ts(data)
        if not last_seen:
            continue
        if last_seen <= cutoff:
            result = delete_user_and_ratings(doc.id, expected_update_time=doc.update_time)
            if result.get("error"):
                return redirect(url_for("admin_mode", user_message=result["error"], inactive_days=days))
            if result.get("deleted"):
                deleted += 1
                removed += result.get("ratings_removed", 0)

    msg = f"Deleted {deleted} inactive users; removed {removed} rating entries."
    return redirect(url_for("admin_mode", user_message=msg, inactive_days=days))
@app.route("/skip_video", methods=['POST'])
@requires_auth
@requires_csrf
def skip_video():
    """
    Skips the current video but preserves the filter settings.
    """
    # Re-apply filters for the next video by redirecting with query parameters
    filters = {
        'min_rating_music': request.form.get('min_rating_music_hidden'),
        'min_rating_video': request.form.get('min_rating_video_hidden'),
        'genre_filter': request.form.get('genre_filter_hidden'),
        'favorite_only': request.form.get('favorite_only_hidden'),
        'four_k_only': request.form.get('four_k_only_hidden'),
        'include_unrated': request.form.get('include_unrated_hidden'),
        'exclude_rejected': request.form.get('exclude_rejected_hidden')
    }
    return redirect(url_for('playing_mode', **{k: v for k, v in filters.items() if v is not None}))

def save_video_rating(video_id, user, form):
    video = get_cached_video(db, video_id)
    rating = build_rating_update(video, user, form)
    key = user["rating_key"]
    ref = db.collection(COLLECTION_NAME).document(video_id)
    version = update_catalog_document(db, ref, {f"ratings.{key}": rating})
    apply_catalog_change(video_id, version, rating_key=key, rating=rating)


@app.route("/save_rating/<string:video_id>", methods=['POST'])
@requires_auth
@requires_csrf
def save_rating(video_id):
    """
    Saves the user's rating and other attributes to the database.
    """
    if not db:
        raise ServiceUnavailable()

    try:
        save_video_rating(video_id, current_user(), request.form)

    except (BadRequest, NotFound, ServiceUnavailable):
        raise
    except Exception as e:
        return request_error(e)

    # Redirect to the next video to rate
    return redirect(url_for('rating_mode'))

@app.route("/save_play_rating/<string:video_id>", methods=['POST'])
@requires_auth
@requires_csrf
def save_play_rating(video_id):
    """Keep the player running for AJAX saves. Plain forms return to the filtered playlist."""
    wants_json = request.accept_mimetypes.best == "application/json"
    if not db:
        return ({"saved": False}, 503) if wants_json else ("Firestore unavailable.", 503)

    try:
        save_video_rating(video_id, current_user(), request.form)
    except (BadRequest, NotFound) as exc:
        if wants_json:
            return {"saved": False}, exc.code
        raise
    except ServiceUnavailable:
        if wants_json:
            return {"saved": False}, 503
        raise
    except Exception:
        app.logger.error("Could not save play rating")
        return ({"saved": False}, 500) if wants_json else ("Could not save rating.", 500)

    if wants_json:
        return {"saved": True}

    # Re-apply filters for the next video by redirecting with query parameters
    filters = {
        'min_rating_music': request.form.get('min_rating_music_hidden'),
        'min_rating_video': request.form.get('min_rating_video_hidden'),
        'genre_filter': request.form.get('genre_filter_hidden'),
        'favorite_only': request.form.get('favorite_only_hidden'),
        'four_k_only': request.form.get('four_k_only_hidden'),
        'include_unrated': request.form.get('include_unrated_hidden'),
        'exclude_rejected': request.form.get('exclude_rejected_hidden')
    }
    return redirect(url_for('playing_mode', **{k: v for k, v in filters.items() if v is not None}))

@app.route("/api/youtube_info")
@requires_auth
@requires_admin
def api_youtube_info():
    """Returns the connected YouTube channel and list of playlists."""
    yt = ingestion_get_youtube_service()
    if not yt:
        return {"error": "YouTube is not connected."}, 503
    
    try:
        # Get Channel Info
        channels_response = retry_read(yt.channels().list(mine=True, part="snippet").execute)
        channel_title = channels_response["items"][0]["snippet"]["title"] if channels_response["items"] else "Unknown"

        # Get Playlists
        playlists = []
        request_pl = yt.playlists().list(mine=True, part="snippet,id", maxResults=50)
        while request_pl:
            response = retry_read(request_pl.execute)
            for item in response.get("items", []):
                playlists.append({"id": item["id"], "title": item["snippet"]["title"]})
            request_pl = yt.playlists().list_next(request_pl, response)
            
        return {"channel": channel_title, "playlists": playlists}
    except Exception as e:
        app.logger.warning("YouTube listing failed (%s)", type(e).__name__)
        return {"error": "YouTube unavailable."}, 503

@app.route("/export_playlist", methods=['POST'])
@requires_auth
@requires_admin
@requires_csrf
def export_playlist():
    """Exports filtered videos to a YouTube playlist."""
    user = current_user()
    filters = play_filters(request.form, True)
    target_playlist_id = request.form.get("playlist_id")
    new_playlist_name = request.form.get("new_playlist_name")
    if target_playlist_id and not new_playlist_name:
        target_playlist_id = validate_import("playlist", target_playlist_id)
    if new_playlist_name and len(new_playlist_name) > 150:
        raise BadRequest("Playlist name too long.")

    videos, index_error = get_filtered_videos_list(db, filters, user)
    if index_error:
        return redirect(url_for('playing_mode', export_message="Error: Firestore index missing or building. Please open the page to see details.", **filters))
    yt = ingestion_get_youtube_service()
    if not yt:
        return redirect(url_for('playing_mode', export_message="Error: YouTube API not connected.", **filters))
        
    added_count = 0
    skipped_count = 0
    error_msg = None

    try:
        if new_playlist_name:
            res = yt.playlists().insert(part="snippet,status", body={
                "snippet": {"title": new_playlist_name},
                "status": {"privacyStatus": "private"}
            }).execute()
            target_playlist_id = res["id"]
            
        if not target_playlist_id:
            return redirect(url_for('playing_mode', export_message="Error: No playlist selected.", **filters))

        # Fetch existing videos to avoid duplicates
        existing_ids = set()
        if not new_playlist_name:
            req = yt.playlistItems().list(playlistId=target_playlist_id, part="snippet", maxResults=50)
            while req:
                resp = retry_read(req.execute)
                for item in resp.get("items", []):
                    existing_ids.add(item["snippet"]["resourceId"]["videoId"])
                req = yt.playlistItems().list_next(req, resp)

        for v in videos:
            vid = v['video_id']
            if vid in existing_ids:
                skipped_count += 1
                continue
            yt.playlistItems().insert(part="snippet", body={
                "snippet": {"playlistId": target_playlist_id, "resourceId": {"kind": "youtube#video", "videoId": vid}}
            }).execute()
            added_count += 1
            existing_ids.add(vid)
    except HttpError as e:
        if "quotaExceeded" in str(e):
            error_msg = "YouTube API quota exceeded."
        elif e.resp.status == 403 and "insufficientPermissions" in str(e):
            error_msg = "Error: Insufficient permissions. Check your YouTube authorization."
        else:
            error_msg = "YouTube request failed."
    except Exception as e:
        error_msg = "Export failed."

    msg = f"Exported {added_count} videos. {skipped_count} skipped (duplicates)."
    if error_msg:
        msg += f" Stopped: {error_msg}"
        
    return redirect(url_for('playing_mode', export_message=msg, **filters))

@app.route("/admin/import-playlist", methods=["POST"])
@requires_auth
@requires_admin
@requires_csrf
def import_playlist():
    """Import videos from a YouTube playlist into Firestore."""
    if imports_restricted():
        return "Cloud imports require configured cookies.", 403
    playlist_id = validate_import("playlist", request.form.get("playlist_id"))
    limit = import_limit("limit")

    def generate():
        yt = ingestion_get_youtube_service()
        if not yt:
            yield "❌ YouTube API not connected.\n"
            return

        yield f"📥 Fetching playlist {playlist_id}...\n"
        try:
            ids = fetch_playlist_video_ids(yt, playlist_id)
        except Exception as e:
            yield "❌ Could not fetch playlist.\n"
            return

        if not ids:
            yield "⚠️ No videos found in playlist or playlist is private.\n"
            return

        # Initialize AI model for consistency
        model = init_ai_model(db.project)

        if limit and limit > 0:
            ids = ids[:limit]
            yield f"ℹ️ Limiting to first {limit} entries.\n"

        total = len(ids)
        yield f"✅ Found {total} unique videos. Starting import...\n"

        added = exists = unavailable = errors = 0
        source = f"https://www.youtube.com/playlist?list={playlist_id}"
        for idx, vid in enumerate(ids, start=1):
            result = ingest_single_video(
                db,
                yt,
                vid,
                source=source,
                model=model,
                model_name=AI_MODEL_NAME,
            )
            status = result.get("status")
            title = result.get("title") or ""
            if status == "added":
                added += 1
                apply_catalog_change(vid, result["version"], new_video=result["data"])
                yield f"[{idx}/{total}] ✅ Added {vid} {title}\n"
            elif status == "exists":
                exists += 1
                yield f"[{idx}/{total}] ↩️  Already in DB {vid}\n"
            elif status == "unavailable":
                unavailable += 1
                yield f"[{idx}/{total}] ⚠️  Unavailable/private {vid}\n"
            else:
                errors += 1
                yield f"[{idx}/{total}] ❌ Import failed for {vid}\n"

        yield f"\nSummary: {added} added, {exists} existing, {unavailable} unavailable, {errors} errors.\n"

    return stream_import(generate)

@app.route("/admin/import-video", methods=["POST"])
@requires_auth
@requires_admin
@requires_csrf
def import_video():
    """Import one or more comma-separated YouTube video IDs into Firestore."""
    if imports_restricted():
        return "Cloud imports require configured cookies.", 403
    ids = validate_import("video_ids", request.form.get("video_ids"))

    def generate():
        yt = ingestion_get_youtube_service()
        if not yt:
            yield "❌ YouTube API not connected.\n"
            return

        total = len(ids)
        yield f"✅ Received {total} video ID(s). Starting import...\n"
        source = "manual-import"
        added = exists = unavailable = errors = 0
        
        # Initialize AI model for consistency
        model = init_ai_model(db.project)

        for idx, vid in enumerate(ids, start=1):
            result = ingest_single_video(
                db,
                yt,
                vid,
                source=source,
                model=model,
                model_name=AI_MODEL_NAME,
            )
            status = result.get("status")
            title = result.get("title") or ""
            if status == "added":
                added += 1
                apply_catalog_change(vid, result["version"], new_video=result["data"])
                yield f"[{idx}/{total}] ✅ Added {vid} {title}\n"
            elif status == "exists":
                exists += 1
                yield f"[{idx}/{total}] ↩️  Already in DB {vid}\n"
            elif status == "unavailable":
                unavailable += 1
                yield f"[{idx}/{total}] ⚠️  Unavailable/private {vid}\n"
            else:
                errors += 1
                yield f"[{idx}/{total}] ❌ Import failed for {vid}\n"

        yield f"\nSummary: {added} added, {exists} existing, {unavailable} unavailable, {errors} errors.\n"

    return stream_import(generate)


def scraper_progress(cmd, *, idle_timeout=600):
    """Own only the process group started for this request, including its media tools."""
    process = subprocess.Popen(
        cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, start_new_session=True,
    )
    try:
        last_output = last_event = time.monotonic()
        pending = b""
        while True:
            # Heartbeats let the server notice a disconnected browser even during quiet phases.
            ready, _, _ = select.select([process.stdout], [], [], 10)
            now = time.monotonic()
            if now - last_output >= idle_timeout:
                raise TimeoutError("Scraper idle timeout")
            if now - last_event >= 10:
                yield "Import running...\n"
                last_event = now
            if ready:
                chunk = os.read(process.stdout.fileno(), 8192)
                if not chunk:
                    break
                last_output = now
                lines = (pending + chunk).split(b"\n")
                pending = lines.pop()[:256]
                for line in lines:
                    match = re.match(rb"^\[(\d+)/(\d+)\] Processing ", line)
                    if match:
                        yield f"Processing post {int(match[1])} of {int(match[2])}\n"
                        last_event = now
        code = process.wait(timeout=5)
        yield "Import failed.\n" if code else "Import completed.\n"
    finally:
        process.stdout.close()
        if process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()


@app.route("/admin/run-scraper", methods=["POST"])
@requires_auth
@requires_admin
@requires_csrf
def run_scraper():
    """
    Executes the scrape_to_firestore.py script as a subprocess and streams the output.
    """
    if imports_restricted():
        return "Cloud imports require configured cookies.", 403
    limit_posts = str(import_limit("limit_posts"))
    limit_entries = str(import_limit("limit_entries", "10"))
    substack_url = validate_import("substack", request.form.get("substack_url", "https://goodmusic.substack.com/archive"))

    def generate():
        cmd = [
            sys.executable, "-u", "scrape_to_firestore.py",
            "--project", db.project,
            "--limit-substack-posts", limit_posts,
            "--limit-new-db-entries", limit_entries,
            "--substack", substack_url,
        ]
        yield "Starting archive import.\n"
        yield from scraper_progress(cmd)

    return stream_import(generate)

if __name__ == "__main__":
    # Use PORT environment variable for Cloud Run
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port, debug=False)
