const currentVideoId = document.currentScript.dataset.videoId;
loadVideoPlayer(currentVideoId, {autoplay: true, onError: onPlayerError});

function onPlayerError(event) {
    const playerErrorEl = document.getElementById('player-error');
    const code = event?.data;
    const videoId = currentVideoId || 'N/A';
    let errorMessage = 'An unknown error occurred with the YouTube player.';

    switch (code) {
        case 2:
            errorMessage = 'The video request contains an invalid parameter value.';
            break;
        case 5:
            errorMessage = 'The requested content cannot be played in an HTML5 player or another HTML5 player error has occurred.';
            break;
        case 100:
            errorMessage = 'The video requested was not found. This occurs when a video has been removed (for any reason) or has been marked as private.';
            break;
        case 101:
        case 150:
            errorMessage = 'The owner of the requested video does not allow it to be played in embedded players.';
            break;
    }

    console.error('YouTube Player Error', { code: code, videoId: videoId, message: errorMessage, rawEvent: event });
    if (playerErrorEl) {
        playerErrorEl.classList.remove('is-hidden');
        const summaryEl = document.getElementById('player-error-summary');
        const rawEl = document.getElementById('player-error-raw');
        if (summaryEl) {
            summaryEl.textContent = 'YouTube player error';
        }
        if (rawEl) {
            rawEl.textContent = `Code: ${code} | ${errorMessage} | Video ID: ${videoId}`;
        }
    }
}

// Script for sliders
document.addEventListener('DOMContentLoaded', function() {
    // Filter sliders
    const minRatingMusicSlider = document.getElementById('min_rating_music');
    const minRatingMusicDisplay = document.getElementById('min_rating_music_display');
    if (minRatingMusicSlider) {
        minRatingMusicSlider.oninput = function() { minRatingMusicDisplay.textContent = this.value; }
    }

    const minRatingVideoSlider = document.getElementById('min_rating_video');
    const minRatingVideoDisplay = document.getElementById('min_rating_video_display');
    if (minRatingVideoSlider) {
        minRatingVideoSlider.oninput = function() { minRatingVideoDisplay.textContent = this.value; }
    }

    // AJAX for rating form
    const ratingForm = document.getElementById('rating-form');
    if (ratingForm) {
        const btn = ratingForm.querySelector('.save-button');
        const status = document.getElementById('rating-status');
        const originalText = btn.textContent;
        ratingForm.addEventListener('input', () => { status.textContent = ''; });
        ratingForm.addEventListener('submit', async (event) => {
            event.preventDefault();
            if (btn.disabled) return;

            btn.disabled = true;
            btn.textContent = 'Saving...';
            status.textContent = '';
            const data = new FormData(ratingForm);
            try {
                const response = await fetch(ratingForm.action, {
                    method: 'POST',
                    headers: {Accept: 'application/json'},
                    signal: AbortSignal.timeout(30000),
                    redirect: 'error',
                    body: data
                });
                if (!response.ok || !(await response.json()).saved) {
                    throw new Error('Save failed');
                }
                const changed = new URLSearchParams(data).toString() !==
                    new URLSearchParams(new FormData(ratingForm)).toString();
                status.textContent = changed ? 'You have unsaved changes.' : 'Saved';
            } catch {
                status.textContent = 'Could not save rating. Please try again.';
            } finally {
                btn.disabled = false;
                btn.textContent = originalText;
            }
        });
    }
});

function toggleExport() {
    const sec = document.getElementById('export-section');
    if (!sec) return;
    const isHidden = sec.classList.contains('is-hidden');
    if (isHidden) {
        sec.classList.remove('is-hidden');
        loadYouTubeInfo(false);
    } else {
        sec.classList.add('is-hidden');
    }
}

const YT_CLIENT_ID = document.currentScript.dataset.clientId;
const YT_SCOPES = 'https://www.googleapis.com/auth/youtube';
let ytTokenClient = null;
let ytAccessToken = null;
let ytTokenExpiry = 0;
let ytExportInProgress = false;

function setExportStatus(message, isError = false) {
    const el = document.getElementById('export-status');
    if (!el) return;
    el.textContent = message || '';
    el.style.color = isError ? '#ff6b6b' : '#cfd8dc';
}

function setExportAccount(message, isError = false) {
    const el = document.getElementById('export-account');
    if (!el) return;
    el.textContent = message;
    el.style.color = isError ? '#ff6b6b' : '#cfd8dc';
}

function formatYouTubeError(err) {
    const message = err && err.message ? err.message : String(err || 'Unknown error');
    const normalized = message.toLowerCase();
    if (normalized.includes('channel not found') || normalized.includes('channelnotfound')) {
        return 'This Google account does not have a YouTube channel yet. Visit youtube.com to create one, then reconnect.';
    }
    return message;
}

function waitForGoogleOAuth(timeoutMs = 5000) {
    return new Promise((resolve, reject) => {
        const start = Date.now();
        (function check() {
            if (window.google && google.accounts && google.accounts.oauth2) {
                resolve();
                return;
            }
            if (Date.now() - start > timeoutMs) {
                reject(new Error('Google OAuth client failed to load.'));
                return;
            }
            setTimeout(check, 100);
        })();
    });
}

function initYouTubeTokenClient() {
    if (ytTokenClient || !YT_CLIENT_ID) return;
    ytTokenClient = google.accounts.oauth2.initTokenClient({
        client_id: YT_CLIENT_ID,
        scope: YT_SCOPES,
        callback: () => {},
        include_granted_scopes: false
    });
}

function tokenIsValid() {
    return ytAccessToken && Date.now() < ytTokenExpiry - 60000;
}

async function ensureYouTubeToken(interactive) {
    if (!YT_CLIENT_ID) {
        throw new Error('Google OAuth client is not configured.');
    }
    await waitForGoogleOAuth();
    initYouTubeTokenClient();
    if (!ytTokenClient) {
        throw new Error('Google OAuth client could not be initialized.');
    }
    if (tokenIsValid()) {
        return ytAccessToken;
    }
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('YouTube authorization timed out.')), 120000);
        ytTokenClient.callback = (resp) => {
            clearTimeout(timer);
            if (resp && resp.access_token) {
                ytAccessToken = resp.access_token;
                ytTokenExpiry = Date.now() + (resp.expires_in || 3600) * 1000;
                resolve(ytAccessToken);
            } else {
                reject(new Error(resp && resp.error ? resp.error : 'Token request failed.'));
            }
        };
        ytTokenClient.requestAccessToken({ prompt: interactive ? 'consent' : '' });
    });
}

async function ytRequest(path, params = {}, method = 'GET', body = null) {
    const url = new URL(`https://www.googleapis.com/youtube/v3/${path}`);
    Object.entries(params).forEach(([key, value]) => {
        if (value !== undefined && value !== null && value !== '') {
            url.searchParams.set(key, value);
        }
    });
    const options = {
        method: method,
        signal: AbortSignal.timeout(30000),
        headers: {
            'Authorization': `Bearer ${ytAccessToken}`,
            'Accept': 'application/json'
        }
    };
    if (body) {
        options.headers['Content-Type'] = 'application/json';
        options.body = JSON.stringify(body);
    }
    const resp = await fetch(url.toString(), options);
    const text = await resp.text();
    let data = {};
    if (text) {
        try {
            data = JSON.parse(text);
        } catch {
            data = { error: { message: text } };
        }
    }
    if (!resp.ok) {
        const message = data && data.error && data.error.message ? data.error.message : text || `HTTP ${resp.status}`;
        const error = new Error(message);
        error.status = resp.status;
        throw error;
    }
    return data;
}

async function loadYouTubeInfo(interactive) {
    const controls = document.getElementById('export-controls');
    const exportBtn = document.getElementById('yt-export-btn');
    const select = document.getElementById('export_playlist_id');

    if (!YT_CLIENT_ID) {
        setExportAccount('YouTube export is not configured.');
        return;
    }

    setExportStatus('');
    if (controls) controls.classList.add('is-hidden');
    if (exportBtn) exportBtn.disabled = true;

    try {
        if (!interactive && !tokenIsValid()) {
            setExportAccount('Not connected.');
            setExportStatus('Click "Connect YouTube" to authorize.');
            return;
        }

        setExportAccount('Connecting to YouTube...');
        await ensureYouTubeToken(interactive);

        const channelData = await ytRequest('channels', { part: 'snippet', mine: 'true' });
        const channelTitle = channelData.items && channelData.items[0] && channelData.items[0].snippet
            ? channelData.items[0].snippet.title
            : 'Unknown';
        setExportAccount(`Connected account: ${channelTitle}`);

        const playlists = [];
        let pageToken = '';
        do {
            const data = await ytRequest('playlists', {
                part: 'snippet',
                mine: 'true',
                maxResults: '50',
                pageToken: pageToken
            });
            (data.items || []).forEach(item => playlists.push(item));
            pageToken = data.nextPageToken || '';
        } while (pageToken);

        if (select) {
            select.innerHTML = '';
            const defaultOpt = document.createElement('option');
            defaultOpt.value = '';
            defaultOpt.textContent = '-- Create New Playlist --';
            select.appendChild(defaultOpt);
            playlists.forEach(pl => {
                const opt = document.createElement('option');
                opt.value = pl.id;
                opt.textContent = (pl.snippet && pl.snippet.title) ? pl.snippet.title : pl.id;
                select.appendChild(opt);
            });
        }

        if (controls) controls.classList.remove('is-hidden');
        if (exportBtn) exportBtn.disabled = false;
    } catch (err) {
        const friendly = formatYouTubeError(err);
        if (friendly.startsWith('This Google account does not have a YouTube channel')) {
            setExportAccount('YouTube channel missing.', true);
            setExportStatus(friendly, true);
        } else {
            setExportAccount('Not connected.');
            setExportStatus(`YouTube connection required: ${friendly}`, true);
        }
    }
}

async function connectYouTube() {
    await loadYouTubeInfo(true);
}

function getFilteredVideoIds() {
    const select = document.getElementById('selected_video_id');
    if (!select) return [];
    const ids = [];
    for (const option of select.options) {
        if (option.value) {
            ids.push(option.value);
        }
    }
    return Array.from(new Set(ids));
}

async function exportToYouTube() {
    if (ytExportInProgress) return;
    const exportBtn = document.getElementById('yt-export-btn');
    const select = document.getElementById('export_playlist_id');
    const newNameInput = document.getElementById('new_playlist_name');
    const videoIds = getFilteredVideoIds();

    if (!videoIds.length) {
        setExportStatus('No videos to export for the current filter.', true);
        return;
    }

    ytExportInProgress = true;
    if (exportBtn) exportBtn.disabled = true;
    setExportStatus(`Preparing export of ${videoIds.length} videos...`);

    try {
        await ensureYouTubeToken(true);

        const newName = newNameInput ? newNameInput.value.trim() : '';
        let playlistId = select ? select.value : '';
        if (newName) {
            const created = await ytRequest(
                'playlists',
                { part: 'snippet,status' },
                'POST',
                { snippet: { title: newName }, status: { privacyStatus: 'private' } }
            );
            playlistId = created.id;
        } else if (!playlistId) {
            throw new Error('Select a playlist or enter a new playlist name.');
        }

        const existingIds = new Set();
        if (!newName) {
            let pageToken = '';
            do {
                const data = await ytRequest('playlistItems', {
                    part: 'snippet',
                    playlistId: playlistId,
                    maxResults: '50',
                    pageToken: pageToken
                });
                (data.items || []).forEach(item => {
                    const vid = item.snippet && item.snippet.resourceId ? item.snippet.resourceId.videoId : null;
                    if (vid) existingIds.add(vid);
                });
                pageToken = data.nextPageToken || '';
            } while (pageToken);
        }

        let added = 0;
        let skipped = 0;
        let failed = 0;

        for (let i = 0; i < videoIds.length; i += 1) {
            const vid = videoIds[i];
            if (existingIds.has(vid)) {
                skipped += 1;
            } else {
                try {
                    await ytRequest(
                        'playlistItems',
                        { part: 'snippet' },
                        'POST',
                        { snippet: { playlistId: playlistId, resourceId: { kind: 'youtube#video', videoId: vid } } }
                    );
                    added += 1;
                    existingIds.add(vid);
                } catch (err) {
                    if (!err.status || err.status === 401 || err.status === 403 || err.status === 429 || err.status >= 500) {
                        throw err;
                    }
                    failed += 1;
                }
            }

            if ((i + 1) % 5 === 0 || i + 1 === videoIds.length) {
                setExportStatus(`Exporting... ${i + 1}/${videoIds.length} | added: ${added}, skipped: ${skipped}, failed: ${failed}`);
            }
        }

        setExportStatus(`Done. Added: ${added}, skipped: ${skipped}, failed: ${failed}.`);
    } catch (err) {
        const friendly = formatYouTubeError(err);
        setExportStatus(`Export failed: ${friendly}`, true);
    } finally {
        ytExportInProgress = false;
        if (exportBtn) exportBtn.disabled = false;
    }
}

document.addEventListener('DOMContentLoaded', function() {
    const selection = document.getElementById('selected_video_id');
    selection.addEventListener('change', () => selection.form.requestSubmit());
    document.getElementById('play-next').addEventListener('click', () => { selection.value = ''; });
    document.getElementById('toggle-export').addEventListener('click', toggleExport);
    const connectBtn = document.getElementById('yt-connect-btn');
    if (connectBtn) {
        connectBtn.addEventListener('click', function() {
            connectYouTube().catch(err => {
                setExportStatus(`YouTube connection failed: ${err.message}`, true);
            });
        });
    }
    const exportBtn = document.getElementById('yt-export-btn');
    if (exportBtn) {
        exportBtn.addEventListener('click', function() {
            exportToYouTube();
        });
    }
});
