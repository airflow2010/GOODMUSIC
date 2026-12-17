"""Session authentication, account resolution and request guards."""

import math
import secrets
import threading
import time
from datetime import datetime, timedelta, timezone
from functools import wraps
from typing import Optional

from flask import Response, g, redirect, request, session, url_for
from google.cloud import firestore
from werkzeug.exceptions import TooManyRequests
from werkzeug.security import check_password_hash

from ratings import rating_key_for_user_id

USERS_COLLECTION = "users"
CSRF_TOKEN_KEY = "_csrf_token"
LOGIN_RATE_LIMIT = 10
LOGIN_RATE_WINDOW_SECONDS = 600
RATE_LIMIT_BUCKETS = {}
RATE_LIMIT_LOCK = threading.Lock()
MAX_RATE_KEYS = 4096
next_rate_cleanup = 0
LAST_SEEN_INTERVAL = timedelta(minutes=15)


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


def current_user() -> dict:
    user = getattr(g, "current_user", None)
    if not user:
        raise RuntimeError("User context missing for authenticated route.")
    return user


def authenticate():
    """Sends a 401 response that enables basic auth."""
    return Response(
        'Could not verify your access level for that URL.\n'
        'You have to login with proper credentials', 401,
        {'WWW-Authenticate': 'Basic realm="Login Required"'})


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


class Auth:
    """Bind authentication to one application's database and login settings."""

    def __init__(self, db, admin_user, admin_password, google_enabled):
        self.db = db
        self.admin_user = admin_user
        self.admin_password = admin_password
        self.google_enabled = google_enabled

    def authenticate_basic_request(self):
        auth = request.authorization
        if not auth or auth.type != "basic":
            return None
        username = auth.username or ""
        keys = (f"login:ip:{get_client_ip()}", f"login:user:{username[:320]}")
        expiry = reserve_attempt(keys, LOGIN_RATE_LIMIT, LOGIN_RATE_WINDOW_SECONDS)
        user = self.resolve_basic_user(username, auth.password)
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

    def get_user_doc(self, user_id: str) -> Optional[dict]:
        if not self.db:
            return None
        doc = self.db.collection(USERS_COLLECTION).document(user_id).get()
        return doc.to_dict() if doc.exists else None

    def ensure_user_record(
        self,
        user_id: str,
        role: str,
        auth_provider: str,
        email: Optional[str] = None,
    ) -> Optional[dict]:
        if not self.db:
            return None
        doc_ref = self.db.collection(USERS_COLLECTION).document(user_id)
        doc = doc_ref.get()
        data = doc.to_dict() if doc.exists else {}
        rating_key = data.get("rating_key") or rating_key_for_user_id(user_id)
        if data.get("status", "active") != "active":
            return data
        provider = data.get("auth_provider")
        if auth_provider == "google" and user_id != self.admin_user and provider not in (None, "google", "any"):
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

    def build_user_context(self, user_id: str, auth_provider: str, user_doc: Optional[dict], default_role: str) -> Optional[dict]:
        if not user_doc or user_doc.get("status", "active") != "active":
            return None
        rating_key = user_doc.get("rating_key") or rating_key_for_user_id(user_id)
        role = (user_doc or {}).get("role") or default_role
        return {"id": user_id, "role": role, "auth_provider": auth_provider, "rating_key": rating_key}

    def resolve_basic_user(self, username: str, password: str) -> Optional[dict]:
        if not username or not password or "/" in username or len(username) > 320:
            return None
        if username == self.admin_user:
            if not secrets.compare_digest(password.encode(), self.admin_password.encode()):
                return None
            user_doc = self.ensure_user_record(
                username,
                role="admin",
                auth_provider="basic",
            )
            return self.build_user_context(username, "basic", user_doc, default_role="admin")

        user_doc = self.get_user_doc(username)
        if not user_doc:
            return None
        if user_doc.get("auth_provider") not in ("basic", "any"):
            return None
        stored_hash = user_doc.get("password_hash")
        if not stored_hash or not check_password_hash(stored_hash, password):
            return None
        return self.build_user_context(username, "basic", dict(user_doc, role="user"), default_role="user")

    def resolve_google_user(self, email: str) -> Optional[dict]:
        user_doc = self.ensure_user_record(
            email, role="admin" if email == self.admin_user else "user",
            auth_provider="google", email=email,
        )
        return self.build_user_context(email, "google", user_doc, default_role="user")

    def resolve_request_user(self) -> Optional[dict]:
        email = session.get("google_user")
        if email:
            # Only the OAuth callback may register users. Recheck access on every request.
            doc = self.get_user_doc(email) if self.google_enabled else None
            if doc and (email == self.admin_user or doc.get("auth_provider") in ("google", "any")):
                user = self.build_user_context(email, "google", doc, default_role="user")
                if user:
                    user["role"] = "admin" if email == self.admin_user else "user"
                    return user
            session.clear()
            session["google_attempted"] = True
            return None
        return self.authenticate_basic_request()

    def touch_user_activity(self, user: dict) -> None:
        if not self.db or not user:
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
            self.db.collection(USERS_COLLECTION).document(user["id"]).update(
                {"last_seen_at": firestore.SERVER_TIMESTAMP}
            )
            session[session_key] = now.isoformat()
        except Exception as e:
            print(f"⚠️  Failed to update user activity: {type(e).__name__}")

    def requires_auth(self, f):
        @wraps(f)
        def decorated(*args, **kwargs):
            user = self.resolve_request_user()
            if user:
                g.current_user = user
                self.touch_user_activity(user)
                return f(*args, **kwargs)

            if request.path.startswith("/api/") or request.accept_mimetypes.best == "application/json":
                return {"error": "Sign-in required."}, 401
            if self.google_enabled and not session.get('prefer_legacy'):
                if session.get('google_attempted'):
                    return Response(f"Access denied. Please sign in again.<br><a href='{url_for('login_google')}'>Try again</a><br>or <a href='{url_for('login_legacy')}'>Legacy Login</a>", 403)

                return redirect(url_for('login_google'))

            return authenticate()
        return decorated
