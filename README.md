# GOODMUSIC prism

Build your own music video channel. Collect videos from Substack, YouTube playlists or individual links, review each track and export a filtered selection to YouTube.

## 1. Using prism

`/rate` picks an unrated video. Review the suggested genre and score music and video separately from 1 to 5. **Save & Next** records the decision. **Skip & Next** leaves it unrated.

`/play` filters the catalog by genre, minimum scores, unrated videos and YouTube quality. **4K+ only** includes known resolutions of at least 2160p, including 8K. YouTube chooses the actual playback quality. Saving a rating keeps the player running. Apply the filters again to refresh the selection.

**Export** uses the current filtered playlist. Connect the desired YouTube account, select an existing playlist or name a new one and keep the tab open. The browser handles this authorization and skips existing video IDs. Playlist creation and inserts consume API quota.

`/admin` shows personal statistics. Users can request imports and delete their accounts. Administrators can import videos, review requests, manage users and open the sortable catalog at `/admin/database`.

These screenshots use sample data. Select an image to view it at full size.

<table>
  <tr>
    <th>rate</th>
    <th>play</th>
    <th>admin</th>
  </tr>
  <tr>
    <td valign="top" width="33%"><a href="prism-ss-rate.png"><img src="prism-ss-rate.png" alt="Rate music and video separately and review the suggested genre"></a></td>
    <td valign="top" width="33%"><a href="prism-ss-play.png"><img src="prism-ss-play.png" alt="Play a playlist filtered by minimum scores and 4K+ availability"></a></td>
    <td valign="top" width="33%"><a href="prism-ss-admin.png"><img src="prism-ss-admin.png" alt="View rating and genre statistics, import videos and manage users"></a></td>
  </tr>
</table>

## 2. Architecture

| Files | Responsibility |
| --- | --- |
| `prism-gui.py` | Flask startup, OAuth registration, HTTP routes, security headers and streaming responses. Gunicorn loads `prism-gui:app`. |
| `auth.py` | Google and HTTP Basic identities, sessions, access checks, CSRF, rate limits and activity updates. |
| `catalog_cache.py` | Per-process catalog snapshots, version checks and local updates after committed writes. |
| `ratings.py` | Reviewer keys, legacy fallback, genre precedence, display labels, rating validation and playback filters. |
| `templates/` and `static/` | Jinja page layout, navigation, shared rating fields and video details, CSS, player, export and admin scripts. |
| `ingestion.py` | Firestore and API clients, catalog writes, Gemini classification and the common import loop. |
| `audio_download.py` and `video_resolution.py` | Temporary audio downloads, format selection, optional cookie fallback and YouTube quality detection. |
| `import_validation.py` and `scrape_to_firestore.py` | Input validation, source discovery and command-line imports. |
| `youtube_credentials.py` | Local authorization, trusted legacy conversion and channel verification. |

The browser normally exports directly to YouTube. The server-side `/api/youtube_info` and `/export_playlist` remain admin-only and use the server's YouTube account. The legacy `/skip_video` form endpoint retains the playback filters.

## 3. Local setup

Use Python 3.11 or newer, pip, Node.js 22+ on `PATH` and the Google Cloud CLI. The Docker image uses Python 3.12. Run commands from the repository root.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
node --version
```

For a live installation, choose a Google Cloud project, enable Firestore and create its default database. Grant the application access to read and write the catalog. Enable YouTube Data API v3 for imports and export. Use Secret Manager when storing configuration in Google Cloud.

```bash
gcloud config set project PROJECT_ID
gcloud auth application-default login
```

The local application uses Application Default Credentials (ADC). Firestore project selection prefers an explicit `--project` where supported, then `GOOGLE_CLOUD_PROJECT`, `GCP_PROJECT` or `GCLOUD_PROJECT`, then the ADC project. Cloud Run uses its runtime identity.

After configuring credentials, run `python prism-gui.py` and open [localhost:8080](http://localhost:8080). The development server binds to all interfaces on `PORT` (default 8080). Run it on a trusted network. Startup checks Node.js, templates and Firestore access, and probes an age-restricted video if `cookies.txt` exists.

## 4. Credentials and sign-in

Keep local credentials private and outside version control. The first three settings are required to start Flask. Use environment variables or a local `.env` file for the scalar settings.

| Local setting or file | Cloud Run secret | Purpose |
| --- | --- | --- |
| `ADMIN_USER` | `ADMIN_USER` | Admin email for Google login and username for legacy Basic login |
| `ADMIN_PASSWORD` | `ADMIN_PASSWORD` | Admin Basic password |
| `FLASK_SECRET_KEY` | `FLASK_SECRET_KEY` | Stable random session signing key shared by instances |
| `client_secret.json` | `CLIENT_SECRET_JSON` | OAuth web client for Google login and browser export |
| `GEMINI_API_KEY` | `GEMINI_API_KEY` | Gemini analysis during import and model-based maintenance |
| `token.json` | `YOUTUBE_TOKEN_JSON` | Server-side YouTube authorization |

### OAuth web client

Create a web application OAuth client in the project's credentials settings. Download its JSON as `client_secret.json`. Register the exact URLs you use, including any custom domain.

| Purpose | Local | Hosted |
| --- | --- | --- |
| Workstation authorization | `http://localhost:8080/` | Runs locally |
| Google login redirect | `http://localhost:8080/google/callback` | `https://HOST/google/callback` |
| JavaScript origin for export | `http://localhost:8080` | `https://HOST` |

Add test users while the consent screen is in testing mode. Google login requires a verified email. Eligible new users are registered at sign-in. Existing Basic-only accounts require an explicit provider change to allow Google login. Without a usable OAuth client the web app falls back to Basic login at `/login/legacy`.

### Server-side YouTube access

1. On the workstation, stop any local listener using port 8080 and run `python youtube_credentials.py --authorize`. The tool opens a local browser login. It refuses to overwrite an existing `token.json`. Store any backup securely outside the repository.
2. For a migration, `python youtube_credentials.py --trusted-pickle token.pickle` is an alternative to authorization **only for a trusted file you created yourself**. Loading a pickle can execute code. If its origin is uncertain, authorize afresh.
3. Run `python youtube_credentials.py --check` and verify the channel ID. This contacts YouTube. The application reads JSON only. A local token refresh can replace the JSON file atomically.
4. For Cloud Run, publish the JSON explicitly as described in section 9. Cloud Run reads the secret on first use and refreshes in memory. Start a new revision after rotation. Verify the channel and a read-only listing before retiring any old local file or `YOUTUBE_TOKEN_PICKLE` version needed for rollback.

## 5. Firestore data and rating rules

- `musicvideos/{video_id}` uses the YouTube ID as the document key. Global fields include `title`, `artist`, `track`, `source`, `genre`, `ai_model`, `genre_ai_fidelity`, `genre_ai_remarks`, `date_prism`, `date_youtube`, `date_substack` and `rand`. The integer `youtube_max_resolution` records the highest known resolution. Missing or null means unknown.
- `users/{user_id}` holds the role, status, authentication provider and stable `rating_key`, plus account and activity metadata. `import_requests` holds suggestions and processing details.
- `ratings.<rating_key>` on each video holds `rating_music`, `rating_video`, `rated_at`, `updated_at` and `genre_override`. The original rating date survives subsequent edits.
- **Every manual rating saves the approved genre**, including an unchanged AI suggestion. It takes precedence over the current AI classification for that reviewer. Reclassification and migration must preserve it. Only a new manual decision changes it. The database table highlights a difference only after trimming whitespace and ignoring case. See [AGENTS.md](AGENTS.md).
- Administrators can still read legacy top-level ratings when their personal rating is absent. Existing reviewer keys take precedence over generated keys.

Use `update_catalog_document` or `commit_catalog_batch` for catalog writes. The same Firestore batch increments `app_state/db_version`. Each worker checks that version periodically and applies local changes only when their order is known. Playback filters operate in memory.

## 6. Imports

The following commands write to the configured project. Start with small limits. Running the scraper without a mode displays help.

```bash
python scrape_to_firestore.py --substack --limit-substack-posts 2 --limit-new-db-entries 5
python scrape_to_firestore.py --playlist-id PLAYLIST_ID --playlist-limit 10
python scrape_to_firestore.py --video-ids "VIDEO_ID_1,VIDEO_ID_2"
```

- `--substack` defaults to `https://goodmusic.substack.com/archive`. Supply a final HTTPS archive URL on a Substack publication subdomain. Redirects are rejected. For custom publications, set `SUBSTACK_CUSTOM_HOSTS` to trusted, comma-separated exact hostnames for archive and post pages.
- `--playlist` is an alias for `--playlist-id`. The playlist limit counts input entries. `--limit-new-db-entries` counts newly added documents. Zero means unlimited. The web form accepts up to 50 distinct IDs and 2,000 characters.
- For a trusted site, install Chromium with `python -m playwright install chromium` and use `python scrape_to_firestore.py --url "https://example.com/thread" --url-dry-run`. This local browser scan can still use Gemini and YouTube for discovery. See `--help` for scroll, mention and matching limits.
- Imports skip known IDs before audio analysis. New videos use the full yt-dlp format list to detect resolution before selecting audio. A watch-page lookup can supply missing quality. The audio download tries without cookies first, then with `cookies.txt` if available. Temporary files are cleaned up after use.
- `DOWNLOAD_MAX_FILESIZE_MB` and `DOWNLOAD_LAST_RESORT_FILESIZE_MB` default to 100 and 400. `YOUTUBE_COOKIE_TEST_VIDEO_ID` selects the startup probe. Cloud Run disables direct imports without a runtime `cookies.txt`. Keep cookies out of source uploads and images.

Gemini uses `AI_MODEL_NAME` and `ALLOWED_GENRES` in `ingestion.py`. Unrecognized genres become `Unknown`. Rating and playback make no Gemini calls. Review usage and quota before a large import, model comparison or reclassification.

## 7. Maintenance and backfills

Verify the target project and back up the catalog before bulk writes. Dry runs can still perform network requests and Firestore reads.

### Resolution

```bash
python backfill_resolutions.py --project PROJECT_ID --dry-run --limit 10
python backfill_resolutions.py --project PROJECT_ID
```

The backfill reads watch pages without downloading media or using Gemini. It skips known values, writes only `youtube_max_resolution` on videos and increments the catalog version per saved batch. Rerun after interruption to pick up unresolved entries. For sign-in restrictions, retry with `--cookies cookies.txt` using a valid Netscape cookie file. This option attaches the cookie jar to the backfill session.

Requests are sequential with a two-second default `--delay`. HTTP 429 triggers backoff. If all 25 lookups in a full batch fail, the script waits 10 minutes and checks a known video when available. A successful control check allows one batch retry before moving on. Continued access failures trigger waits of 30 and 60 minutes. Unresolved results cause a nonzero exit.

### Ratings and metadata

When upgrading from a version with favorite and rejection flags, first deploy the updated app so new ratings omit both fields. Preview the cleanup with `python remove_rating_flags.py --project PROJECT_ID`. Add `--apply` to delete only `favorite` and `rejected` from the video and each reviewer’s rating. Rerun the preview to verify zero affected videos. If a concurrent edit interrupts a batch, rerun the cleanup.

| Command | Effect |
| --- | --- |
| `python migrate_ratings.py --admin-user EMAIL --add-rand --dry-run` | Preview moving legacy ratings to the admin and filling missing `rand` values. Omit `--dry-run` to write. Use `--remove-legacy` separately only after verifying the migration. |
| `python update-db-fields.py --project PROJECT_ID` | Fill absent artist, track and model fields. The configured model name is used for missing model metadata. |
| `python update-genre.py` | Re-evaluate videos whose stored model differs from the configured model. Review changes interactively or use `--auto-accept` for unattended updates. Uses the configured default project. |
| `python test-ai-model.py VIDEO_ID --project PROJECT_ID` | Compare live Gemini models with different combinations of audio and metadata. This consumes API calls. |

## 8. Offline tests

```bash
python -B -m unittest discover -b
python -m playwright install chromium
python -B browser_smoke.py
```

The browser installation is a one-time download. For installed Chrome, skip it and run `BROWSER_CHANNEL=chrome python -B browser_smoke.py`. Set `SCREENSHOT_DIR` to a temporary directory to capture desktop and mobile comparisons.

`test_support.py` supplies shared Flask fixtures. The browser test routes requests to Flask's test client or local stubs, including OAuth, YouTube, Firestore and imports. It exercises login, rating, failed and successful saves, playback, 4K export, admin tools, table filtering and sorting, and logout. It enforces the candidate content security policy locally. Check real OAuth and player integration before enforcing those additional directives in production.

## 9. Cloud Run deployment

Choose the target project and runtime service account explicitly. Enable Secret Manager and the services needed for source deployment. Create the secrets in section 4, using private input for scalar values. For first-time JSON provisioning use the local files directly.

```bash
gcloud secrets create CLIENT_SECRET_JSON --data-file=client_secret.json
gcloud secrets create YOUTUBE_TOKEN_JSON --data-file=token.json
```

For an existing secret, publish a version with `gcloud secrets versions add YOUTUBE_TOKEN_JSON --data-file=token.json`. Grant the runtime account `roles/secretmanager.secretAccessor` on each required secret. Keep permission to publish versions with the operator. Grant Firestore access separately.

Before deploying, run `gcloud meta list-files-for-upload`. Review `.gcloudignore`, `.dockerignore` and the Dockerfile together. The upload should contain only runtime Python files, templates, static assets and build inputs. Exclude credentials, cookies, logs, tests, local maintenance scripts and Git history.

`sh update-google-cloud-run.sh` deploys service `prism-gui` from source in `europe-west4`. The helper allows public HTTP access to the application, which performs its own authentication. It maps the admin username, password and Flask signing key from Secret Manager. The application retrieves the other configured secrets as needed. Check the redirect URI, JavaScript origin and trusted host settings for the final service URL.

## 10. Operations and troubleshooting

| Symptom or setting | What to check |
| --- | --- |
| Stale catalog or temporary 503 | `CACHE_VERSION_CHECK_SECONDS` defaults to 5 and `CACHE_TTL_SECONDS` to 3600. A refresh failure keeps an existing snapshot. A cold cache without a usable snapshot returns 503. Check the project and Firestore permissions. |
| Login or redirect problems | Match the OAuth origin and callback exactly. A session format upgrade may require a new Google sign-in. Logout clears the application session. Browsers can retain Basic credentials until closed. |
| Proxy configuration | Direct Flask defaults to zero trusted hops and Cloud Run to one. Set `TRUSTED_PROXY_HOPS` to the verified number of client-IP forwarding hops. The last forwarded scheme is used behind a proxy. Forwarded hosts are ignored. Set `TRUSTED_HOSTS` to the comma-separated public hostnames. `FORCE_HTTPS=1` enables secure session cookies locally. |
| HTTP 429 | Login and import-request limits apply per worker and reset on restart. Observe `Retry-After`. For YouTube quota errors, check the target playlist before retrying the export. |
| Player or import failures | Check availability, embedding permissions, Node.js, yt-dlp and cookie validity. Noninteractive CLI batches stop after three audio download failures without a successful addition. Check completed entries before resuming. |
| A Firestore index error | Administrators receive a console link when Firestore provides one. Inspect the reported query before creating an index. Ordinary playback filters use the cached catalog. |
