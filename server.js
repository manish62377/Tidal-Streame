const express = require('express');
const cors = require('cors');
const { Readable } = require('stream');
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const ytSearch = require('yt-search');

const app = express();
const PORT = process.env.PORT || 3000;
const FRONTEND_URL = 'https://tidal.odskyler.com';
const PROXY_HOST = 'https://hifi.odskyler.com';

let FFMPEG_PATH = 'ffmpeg';
try {
  FFMPEG_PATH = require('ffmpeg-static') || 'ffmpeg';
} catch (_) {
  FFMPEG_PATH = 'ffmpeg';
}

app.use(cors());
app.use(express.json());

// ---------------- BITCHORD MANIFEST ----------------

const BITCHORD_MANIFEST = {
  id: 'dev.akira.bitchord-hires',
  name: 'ArchiveTune & Tidal Hi-Res',
  version: '1.0.0',
  resources: ['search', 'stream'],
  checkValidLossless: 1,
  allowDownloads: 1,
  settings: [
    {
      key: 'quality',
      type: 'select',
      default: 'lossless',
      options: [
        { label: 'Lossless (FLAC, up to 24/192)', value: 'lossless' },
        { label: 'High (FLAC, up to 24/96)', value: 'high' },
        { label: 'Low (data saver)', value: 'low' }
      ]
    },
    {
      key: 'atmos',
      type: 'select',
      default: 'stereo',
      options: [
        { label: 'Stereo only', value: 'stereo' },
        { label: 'Dolby Atmos when available', value: 'auto' }
      ]
    }
  ]
};

// ---------------- SECURITY: RATE LIMITER & URL FILTER ----------------

const rateLimitMap = new Map();
const RATE_LIMIT_WINDOW_MS = 60 * 1000;
const RATE_LIMIT_MAX_REQ = 90;

function rateLimiter(req, res, next) {
  const ip = (req.headers['x-forwarded-for'] || req.socket?.remoteAddress || 'unknown')
    .split(',')[0]
    .trim();
  const now = Date.now();
  let entry = rateLimitMap.get(ip);

  if (!entry || now > entry.resetAt) {
    entry = { count: 1, resetAt: now + RATE_LIMIT_WINDOW_MS };
    rateLimitMap.set(ip, entry);
    return next();
  }

  entry.count += 1;
  if (entry.count > RATE_LIMIT_MAX_REQ) {
    return res.status(429).json({ error: 'Too many requests. Please slow down.' });
  }
  return next();
}

const ALLOWED_STREAM_HOSTS = /(^|\.)(tidal\.com|odskyler\.com|audio\.tidal\.com|sp-ad-cf\.audio\.tidal\.com|lgf\.audio\.tidal\.com)$/i;
function isAllowedStreamUrl(rawUrl) {
  try {
    const parsed = new URL(rawUrl);
    if (parsed.protocol !== 'https:') return false;
    return ALLOWED_STREAM_HOSTS.test(parsed.hostname);
  } catch (_) {
    return false;
  }
}

app.use(['/search', '/play', '/stream'], rateLimiter);

setInterval(() => {
  const now = Date.now();
  for (const [ip, entry] of rateLimitMap.entries()) {
    if (now > entry.resetAt) rateLimitMap.delete(ip);
  }
}, 60 * 1000).unref();

// ---------------- CACHES ----------------

// 1. Tidal ID Cache (20 MB LRU limit)
const tidalIdCache = new Map();
const MAX_TIDAL_ID_CACHE_BYTES = 20 * 1024 * 1024;
let currentTidalIdCacheBytes = 0;

function estimateEntryBytes(key, value) {
  return 96 + (String(key).length + String(value).length) * 2;
}

function getCachedTidalId(key) {
  if (!key || !tidalIdCache.has(key)) return null;
  const val = tidalIdCache.get(key);
  tidalIdCache.delete(key);
  tidalIdCache.set(key, val);
  return val;
}

function setCachedTidalId(key, value) {
  if (!key || !value) return;
  const k = String(key);
  const v = String(value);
  const bytes = estimateEntryBytes(k, v);

  if (tidalIdCache.has(k)) {
    currentTidalIdCacheBytes -= estimateEntryBytes(k, tidalIdCache.get(k));
    tidalIdCache.delete(k);
  }

  while (currentTidalIdCacheBytes + bytes > MAX_TIDAL_ID_CACHE_BYTES && tidalIdCache.size > 0) {
    const oldestKey = tidalIdCache.keys().next().value;
    currentTidalIdCacheBytes -= estimateEntryBytes(oldestKey, tidalIdCache.get(oldestKey));
    tidalIdCache.delete(oldestKey);
  }

  tidalIdCache.set(k, v);
  currentTidalIdCacheBytes += bytes;
}

// 2. Failed ID Cache (2 minutes so temporary timeouts don't block valid tracks)
const failedIdCache = new Map();
const FAILED_ID_TTL_MS = 2 * 60 * 1000;
const MAX_FAILED_IDS = 3000;

function isFailedIdCached(key) {
  if (!key) return false;
  const expiresAt = failedIdCache.get(key);
  if (!expiresAt) return false;
  if (Date.now() > expiresAt) {
    failedIdCache.delete(key);
    return false;
  }
  return true;
}

function markFailedId(key) {
  if (!key) return;
  if (failedIdCache.size >= MAX_FAILED_IDS) {
    failedIdCache.delete(failedIdCache.keys().next().value);
  }
  failedIdCache.set(key, Date.now() + FAILED_ID_TTL_MS);
}

// 3. Search Cache (30 min TTL)
const searchCache = new Map();
const SEARCH_CACHE_TTL_MS = 30 * 60 * 1000;
const MAX_SEARCH_CACHE_ENTRIES = 500;

function getCachedSearch(query) {
  const key = query.toLowerCase().trim();
  const entry = searchCache.get(key);
  if (!entry) return null;
  if (Date.now() > entry.expiresAt) {
    searchCache.delete(key);
    return null;
  }
  return entry.data;
}

function setCachedSearch(query, data) {
  const key = query.toLowerCase().trim();
  if (searchCache.size >= MAX_SEARCH_CACHE_ENTRIES) {
    searchCache.delete(searchCache.keys().next().value);
  }
  searchCache.set(key, { data, expiresAt: Date.now() + SEARCH_CACHE_TTL_MS });
}

// 4. Manifest Cache (tidalId -> parsed DASH info, 4 min TTL)
const manifestCache = new Map();
const MANIFEST_CACHE_TTL_MS = 4 * 60 * 1000;
const MAX_MANIFEST_CACHE_ENTRIES = 200;

function getCachedManifest(tidalId) {
  const entry = manifestCache.get(tidalId);
  if (!entry) return null;
  if (Date.now() > entry.expiresAt) {
    manifestCache.delete(tidalId);
    return null;
  }
  return entry;
}

function setCachedManifest(tidalId, streamInfo, meta) {
  if (manifestCache.size >= MAX_MANIFEST_CACHE_ENTRIES) {
    manifestCache.delete(manifestCache.keys().next().value);
  }
  manifestCache.set(tidalId, { streamInfo, meta, expiresAt: Date.now() + MANIFEST_CACHE_TTL_MS });
}

setInterval(() => {
  const now = Date.now();
  for (const [k, exp] of failedIdCache.entries()) {
    if (now > exp) failedIdCache.delete(k);
  }
  for (const [k, entry] of searchCache.entries()) {
    if (now > entry.expiresAt) searchCache.delete(k);
  }
  for (const [k, entry] of manifestCache.entries()) {
    if (now > entry.expiresAt) manifestCache.delete(k);
  }
}, 2 * 60 * 1000).unref();

// ---------------- STRICT COVER / TRIBUTE / NON-ORIGINAL FILTER ----------------

const STRICT_BLOCK_REGEX = /\b(cover|covers|tribute|karaoke|made famous by|in the style of|originally performed by|soundalike|lookalike|remix|rework|mashup|mash-up|slowed|reverb|lofi|lo-fi|8d|nightcore|sped up|chipmunk|instrumental|acoustic|unplugged|live at|live version|piano version|guitar version|flute version|ringtone|lullaby|8-bit|parody|reprise|dj mix|bootleg|flip)\b/i;

const LABEL_CHANNELS = /(t-series|sony music|zee music|yrf|yash raj|tips|saregama|speed records|universal music|warner music|vevo|topic|lyrics|music india|official|karaoke|tribute)/i;

const ytMetaCache = new Map();

function cleanTitle(rawTitle) {
  return String(rawTitle || '')
    .replace(/\s*[\(\[]\s*(official\s*(music\s*)?(video|audio)|lyric(s|al)?(\s*video)?|full\s*(song|audio|video)|4k|hd|hq|from\s*"[^"]*")\s*[\)\]]\s*/gi, ' ')
    .replace(/\s*\|.*$/, '')
    .replace(/\s+/g, ' ')
    .trim();
}

function splitArtists(rawArtistString) {
  if (!rawArtistString) return ['Unknown Artist'];
  const parts = String(rawArtistString)
    .replace(/\s*-\s*Topic$/i, '')
    .replace(/VEVO$/i, '')
    .split(/\s*(?:,|&|\band\b|\bfeat\.?\b|\bft\.?\b|\bx\b)\s*/i)
    .map((a) => a.trim())
    .filter((a) => a && !LABEL_CHANNELS.test(a));

  return parts.length > 0 ? [...new Set(parts)] : ['Unknown Artist'];
}

function extractArtistAndTitle(rawTitle, channelName) {
  const cleanedTitle = cleanTitle(rawTitle);
  if (cleanedTitle.includes(' - ')) {
    const parts = cleanedTitle.split(' - ').map((p) => p.trim()).filter(Boolean);
    if (parts.length >= 2) {
      return {
        title: parts[0],
        artists: splitArtists(parts.slice(1).join(', '))
      };
    }
  }
  return {
    title: cleanedTitle || rawTitle,
    artists: splitArtists(channelName)
  };
}

// Checks title, artist, AND album name to block covers & tribute releases
function isBlockedRelease(title, artist, album = '', userQuery = '') {
  const qLower = String(userQuery || '').toLowerCase();
  const combined = `${title || ''} ${artist || ''} ${album || ''}`;
  const match = combined.match(STRICT_BLOCK_REGEX);
  if (!match) return false;
  // Allow only if the user explicitly typed that word in their search query
  if (qLower.includes(match[0].toLowerCase())) return false;
  return true;
}

async function searchYouTubeMetadata(query, limit = 25) {
  const cached = getCachedSearch(query);
  if (cached) return cached;

  // 1. Primary: iTunes Search (strictly filtered for originals)
  try {
    const itunesUrl = `https://itunes.apple.com/search?term=${encodeURIComponent(query)}&entity=song&limit=35`;
    const iRes = await fetchWithTimeout(itunesUrl, { headers: { 'User-Agent': 'Mozilla/5.0' } }, 5000);
    if (iRes.ok) {
      const iData = await iRes.json();
      const tracks = iData?.results || [];
      const cleanTracks = tracks.filter((t) => {
        if (!t?.trackName || !t?.artistName) return false;
        const durSec = Number(t.trackTimeMillis || 0) / 1000;
        if (durSec < 45 || durSec > 720) return false;
        return !isBlockedRelease(t.trackName, t.artistName, t.collectionName || '', query);
      });

      if (cleanTracks.length > 0) {
        const list = cleanTracks.slice(0, limit).map((t) => {
          const cleanT = cleanTitle(t.trackName) || t.trackName;
          const artists = splitArtists(t.artistName);
          const meta = {
            id: `it_${t.trackId}`,
            itunesId: t.trackId,
            title: cleanT,
            artists,
            album: t.collectionName || undefined,
            durationMs: Number(t.trackTimeMillis || 0),
            durationSec: Math.round(Number(t.trackTimeMillis || 0) / 1000),
            artworkUrl: (t.artworkUrl100 || '').replace('100x100', '600x600') || undefined,
            audioQuality: 'LOSSLESS',
            format: 'FLAC',
            mimeType: 'audio/flac',
            bitrateKbps: 1411,
            source: 'itunes-metadata'
          };
          ytMetaCache.set(meta.id, meta);
          return meta;
        });
        setCachedSearch(query, list);
        return list;
      }
    }
  } catch (err) {
    console.warn('[ITUNES-SEARCH] Fallback to YouTube:', err?.message || err);
  }

  // 2. Fallback: YouTube metadata (strictly filtered)
  try {
    const result = await ytSearch(`${query} official audio`);
    const videos = result.videos || [];

    const filtered = videos.filter((v) => {
      const validDuration = v.seconds >= 60 && v.seconds <= 600;
      if (!validDuration) return false;
      return !isBlockedRelease(v.title, v.author?.name || '', '', query);
    });

    const list = filtered.slice(0, limit).map((v) => {
      const { title, artists } = extractArtistAndTitle(v.title, v.author?.name);
      const finalArtists = (artists.length === 1 && artists[0] === 'Unknown Artist')
        ? splitArtists(query)
        : artists;

      const meta = {
        id: `yt_${v.videoId}`,
        ytId: v.videoId,
        title,
        artists: finalArtists,
        album: undefined,
        durationMs: Math.round((v.seconds || 0) * 1000),
        durationSec: v.seconds || 0,
        artworkUrl: v.thumbnail || v.image || undefined,
        audioQuality: 'LOSSLESS',
        format: 'FLAC',
        mimeType: 'audio/flac',
        bitrateKbps: 1411,
        source: 'youtube-metadata'
      };

      ytMetaCache.set(meta.id, meta);
      ytMetaCache.set(v.videoId, meta);
      return meta;
    });
    if (list.length > 0) setCachedSearch(query, list);
    return list;
  } catch (err) {
    console.error('[YT-SEARCH] Error:', err?.message || err);
    return [];
  }
}

// ---------------- FAST PARALLEL TIDAL ID RESOLVER (TIGHT TIMEOUTS) ----------------

function extractTidalIdFromHtml(html) {
  if (!html) return null;
  const urlMatch = html.match(/tidal\.com\/(?:browse\/)?track\/(\d+)/i);
  if (urlMatch) return urlMatch[1];

  const entityMatch = html.match(/TIDAL_SONG::(\d+)/i);
  if (entityMatch) return entityMatch[1];

  return null;
}

async function resolveViaMusicBrainz(title, artist, targetDurationSec, debugLog = null, externalSignal = null) {
  if (!title) return null;
  const mbHeaders = {
    'User-Agent': 'TidalDashBridge/1.0 (https://tidal-streame.onrender.com)',
    'Accept': 'application/json'
  };

  try {
    const cleanT = cleanTitle(title);
    const queryParts = [`recording:"${cleanT}"`];
    if (artist && artist.toLowerCase() !== 'unknown artist') {
      queryParts.push(`artist:"${artist}"`);
    }
    const mbSearchUrl = `https://musicbrainz.org/ws/2/recording/?query=${encodeURIComponent(queryParts.join(' AND '))}&fmt=json&limit=5`;
    const res = await fetchWithTimeout(mbSearchUrl, { headers: mbHeaders }, 3500, externalSignal);
    if (!res.ok) return null;

    const data = await res.json();
    const recordings = data?.recordings || [];
    if (recordings.length === 0) return null;

    let best = recordings[0];
    if (targetDurationSec > 0) {
      best = recordings.find(r => r.length && Math.abs((r.length / 1000) - targetDurationSec) <= 6) || recordings[0];
    }
    if (!best?.id) return null;

    const mbDetailUrl = `https://musicbrainz.org/ws/2/recording/${encodeURIComponent(best.id)}?inc=url-rels&fmt=json`;
    const relRes = await fetchWithTimeout(mbDetailUrl, { headers: mbHeaders }, 3500, externalSignal);
    if (!relRes.ok) return null;

    const relData = await relRes.json();
    for (const rel of (relData?.relations || [])) {
      const tidalId = extractTidalIdFromHtml(rel?.url?.resource || '');
      if (tidalId) return tidalId;
    }
  } catch (err) {
    if (debugLog && err?.name !== 'AbortError') {
      debugLog.push({ step: 'musicbrainz', error: err?.message || String(err) });
    }
  }
  return null;
}

async function resolveTidalTrackId(title, artist, targetDurationSec, rawId = '', debugLog = null) {
  const cleanId = String(rawId || '').trim();
  const cleanT = cleanTitle(title);

  const cached = getCachedTidalId(cleanId);
  if (cached) return cached;

  if (isFailedIdCached(cleanId)) {
    if (debugLog) debugLog.push({ step: 'failed_id_cache', hit: true });
    return null;
  }

  const browserHeaders = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8'
  };

  const groupController = new AbortController();
  const signal = groupController.signal;
  const tasks = [];
  const isItunesId = cleanId.startsWith('it_');

  // Worker 0: Direct Song.link via iTunes ID (fastest)
  if (isItunesId) {
    const itunesTrackId = cleanId.replace(/^it_/, '').trim();
    tasks.push((async () => {
      const sRes = await fetchWithTimeout(`https://song.link/i/${encodeURIComponent(itunesTrackId)}`, { headers: browserHeaders }, 4500, signal);
      const html = await sRes.text();
      const tidalId = sRes.ok ? extractTidalIdFromHtml(html) : null;
      if (!tidalId) throw new Error('Direct Apple song.link missed');
      return tidalId;
    })());
  }

  // Worker 1: Direct Song.link via YouTube ID
  const cleanYtId = cleanId.replace(/^yt_/, '').trim();
  if (cleanYtId && !isItunesId && cleanYtId.length >= 6) {
    tasks.push((async () => {
      const res = await fetchWithTimeout(`https://song.link/y/${encodeURIComponent(cleanYtId)}`, { headers: browserHeaders }, 4500, signal);
      const html = await res.text();
      const tidalId = res.ok ? extractTidalIdFromHtml(html) : null;
      if (!tidalId) throw new Error('YT song.link missed');
      return tidalId;
    })());
  }

  // Worker 2: iTunes Search (filtered against covers) -> Song.link Apple ID
  // Skipped for it_ IDs: Worker 0 already asks Song.link for the exact same track.
  const cleanQ = `${artist || ''} ${cleanT || ''}`.trim();
  if (cleanQ && !isItunesId) {
    tasks.push((async () => {
      const iRes = await fetchWithTimeout(`https://itunes.apple.com/search?term=${encodeURIComponent(cleanQ)}&entity=song&limit=6`, { headers: { 'User-Agent': 'Mozilla/5.0' } }, 3500, signal);
      if (!iRes.ok) throw new Error('iTunes search failed');
      const iData = await iRes.json();
      const tracks = (iData?.results || []).filter(t => !isBlockedRelease(t.trackName, t.artistName, t.collectionName || '', cleanQ));
      if (tracks.length === 0) throw new Error('iTunes returned no original tracks');

      let best = tracks[0];
      if (targetDurationSec > 0) {
        best = tracks.find(t => Math.abs((t.trackTimeMillis || 0) / 1000 - targetDurationSec) <= 5) || tracks[0];
      }
      if (!best?.trackId) throw new Error('No Apple trackId');

      const sRes = await fetchWithTimeout(`https://song.link/i/${encodeURIComponent(best.trackId)}`, { headers: browserHeaders }, 4500, signal);
      const html = await sRes.text();
      const tidalId = sRes.ok ? extractTidalIdFromHtml(html) : null;
      if (!tidalId) throw new Error('iTunes->song.link missed');
      return tidalId;
    })());
  }

  // Worker 3: MusicBrainz API
  if (cleanT) {
    tasks.push((async () => {
      const mbTidalId = await resolveViaMusicBrainz(cleanT, artist, targetDurationSec, debugLog, signal);
      if (!mbTidalId) throw new Error('MusicBrainz missed');
      return mbTidalId;
    })());
  }

  if (tasks.length === 0) {
    markFailedId(cleanId);
    return null;
  }

  try {
    const winningTidalId = await Promise.any(tasks);
    groupController.abort();
    if (cleanId && winningTidalId) setCachedTidalId(cleanId, winningTidalId);
    return winningTidalId;
  } catch (_) {
    groupController.abort();
    markFailedId(cleanId);
    return null;
  }
}

// ---------------- PROXY TOKEN HELPER ----------------

let activeProxyToken = process.env.HIFI_BEARER_TOKEN || null;
let proxyTokenExpiresAt = activeProxyToken ? Date.now() + 9 * 60 * 1000 : 0;
let pendingProxyTokenPromise = null;

async function getProxyToken(forceRefresh = false) {
  const now = Date.now();
  if (!forceRefresh && activeProxyToken && now < proxyTokenExpiresAt - 30000) {
    return activeProxyToken;
  }

  if (pendingProxyTokenPromise) return pendingProxyTokenPromise;

  pendingProxyTokenPromise = (async () => {
    try {
      const tokenRes = await fetchWithTimeout(`${PROXY_HOST}/token`, {
        headers: {
          'User-Agent': 'Mozilla/5.0',
          'Accept': 'application/json',
          'Referer': `${FRONTEND_URL}/`
        }
      }, 6000);

      if (!tokenRes.ok) return activeProxyToken || null;

      const data = await tokenRes.json();
      const token = String(data?.access_token || '').trim();
      const expiresInSec = Number(data?.expires_in || 600);
      if (!token || token.length < 16) return activeProxyToken || null;

      activeProxyToken = token;
      proxyTokenExpiresAt = Date.now() + Math.max(expiresInSec - 60, 60) * 1000;
      return activeProxyToken;
    } catch (_) {
      return activeProxyToken || null;
    } finally {
      pendingProxyTokenPromise = null;
    }
  })();

  return pendingProxyTokenPromise;
}

// ---------------- AUDIO CACHE & UTILS ----------------

const dashCache = new Map();
const activeDownloads = new Map(); // key -> in-flight Promise (single-flight)
const MAX_CACHE_BYTES = 150 * 1024 * 1024;
const CACHE_TTL_MS = 10 * 60 * 1000;
let currentCacheBytes = 0;

function cleanupExpiredCache() {
  const now = Date.now();
  for (const [key, entry] of dashCache.entries()) {
    if (now > entry.expiresAt) {
      currentCacheBytes -= entry.contentLength;
      dashCache.delete(key);
    }
  }
}

function getCachedDash(id) {
  cleanupExpiredCache();
  const entry = dashCache.get(id);
  if (!entry) return null;
  if (Date.now() > entry.expiresAt) {
    currentCacheBytes -= entry.contentLength;
    dashCache.delete(id);
    return null;
  }
  // Sliding TTL + LRU touch: a track that is being played/seeked must never be evicted by warm-ups.
  entry.expiresAt = Date.now() + CACHE_TTL_MS;
  dashCache.delete(id);
  dashCache.set(id, entry);
  return entry;
}

function setCachedDash(id, entry) {
  cleanupExpiredCache();
  if (entry.contentLength > MAX_CACHE_BYTES) return;
  if (dashCache.has(id)) {
    currentCacheBytes -= dashCache.get(id).contentLength;
    dashCache.delete(id);
  }
  while (currentCacheBytes + entry.contentLength > MAX_CACHE_BYTES && dashCache.size > 0) {
    const oldestKey = dashCache.keys().next().value;
    currentCacheBytes -= dashCache.get(oldestKey).contentLength;
    dashCache.delete(oldestKey);
  }
  dashCache.set(id, { ...entry, expiresAt: Date.now() + CACHE_TTL_MS });
  currentCacheBytes += entry.contentLength;
}

setInterval(cleanupExpiredCache, 60 * 1000).unref();

async function fetchWithTimeout(url, options = {}, timeoutMs = 10000, externalSignal = null) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);

  let onExternalAbort = null;
  if (externalSignal) {
    if (externalSignal.aborted) {
      clearTimeout(timer);
      controller.abort();
    } else {
      onExternalAbort = () => controller.abort();
      externalSignal.addEventListener('abort', onExternalAbort, { once: true });
    }
  }

  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timer);
    if (externalSignal && onExternalAbort) {
      externalSignal.removeEventListener('abort', onExternalAbort);
    }
  }
}

getProxyToken(true);
// Force-refresh every 7 min. The token is treated as valid for ~8.5 min, so the old 8-min
// non-forced tick left it stale for minutes at a time and a user request had to refresh it.
setInterval(() => getProxyToken(true), 7 * 60 * 1000).unref();

function isFlacCodec(codec) {
  return String(codec || '').toLowerCase().includes('flac');
}

function calculateRealBitrateKbps(itemOrMeta, contentLengthBytes, durationSec) {
  const apiBitrate = Number(
    itemOrMeta?.bitrate ||
      itemOrMeta?.bitrateKbps ||
      itemOrMeta?.audioBitrate ||
      (itemOrMeta?.bps ? itemOrMeta.bps / 1000 : 0)
  );
  if (apiBitrate > 0) return Math.round(apiBitrate > 10000 ? apiBitrate / 1000 : apiBitrate);
  if (contentLengthBytes > 0 && durationSec > 0) {
    return Math.round((contentLengthBytes * 8) / (durationSec * 1000));
  }
  return 0;
}

function parseMpdDurationSec(xml) {
  const match = xml.match(/mediaPresentationDuration="PT(?:(\d+)H)?(?:(\d+)M)?(?:([\d.]+)S)?"/i);
  if (!match) return 0;
  return Number(match[1] || 0) * 3600 + Number(match[2] || 0) * 60 + Number(match[3] || 0);
}

function parseDashMpd(xml) {
  const cleanXml = xml.replace(/&amp;/g, '&');
  const mpdDurationSec = parseMpdDurationSec(cleanXml);
  const repRegex = /<Representation\b([^>]*)>([\s\S]*?)<\/Representation>/gi;
  const candidates = [];
  let match;

  while ((match = repRegex.exec(cleanXml)) !== null) {
    const attrs = match[1];
    const body = match[2];
    const idMatch = attrs.match(/id="([^"]+)"/i);
    const codecMatch = attrs.match(/codecs="([^"]+)"/i) || body.match(/codecs="([^"]+)"/i);
    const bwMatch = attrs.match(/bandwidth="(\d+)"/i);
    const templateMatch = body.match(/<SegmentTemplate[^>]*>/i);
    if (!templateMatch) continue;

    const tag = templateMatch[0];
    const initMatch = tag.match(/initialization="([^"]+)"/i);
    const mediaMatch = tag.match(/media="([^"]+)"/i);
    const startNumMatch = tag.match(/startNumber="(\d+)"/i);
    if (!initMatch || !mediaMatch) continue;

    const startNumber = startNumMatch ? parseInt(startNumMatch[1], 10) : 1;
    let totalSegments = 0;
    const timelineMatch = body.match(/<SegmentTimeline[^>]*>([\s\S]*?)<\/SegmentTimeline>/i);
    if (timelineMatch) {
      const sTags = timelineMatch[1].match(/<S\b[^>]*\/?>/gi) || [];
      for (const sTag of sTags) {
        const rMatch = sTag.match(/r="(-?\d+)"/i);
        const repeat = rMatch ? parseInt(rMatch[1], 10) : 0;
        totalSegments += repeat >= 0 ? repeat + 1 : 1;
      }
    }
    if (totalSegments <= 0) continue;

    const repId = idMatch ? idMatch[1] : '';
    const replaceVars = (url) => url.replace(/\$RepresentationID\$/g, repId);
    const segmentUrls = [replaceVars(initMatch[1])];
    for (let i = 0; i < totalSegments; i++) {
      segmentUrls.push(replaceVars(mediaMatch[1]).replace(/\$Number\$/g, String(startNumber + i)));
    }

    const codec = codecMatch ? codecMatch[1] : '';
    candidates.push({
      type: 'dash',
      segmentUrls,
      codec,
      bandwidth: bwMatch ? parseInt(bwMatch[1], 10) : 0,
      isFlac: isFlacCodec(codec),
      mpdDurationSec
    });
  }

  if (candidates.length === 0) return null;
  candidates.sort((a, b) => {
    if (a.isFlac !== b.isFlac) return a.isFlac ? -1 : 1;
    return b.bandwidth - a.bandwidth;
  });
  return candidates[0];
}

function runFfmpeg(args) {
  return new Promise((resolve, reject) => {
    const proc = spawn(FFMPEG_PATH, args, { stdio: ['ignore', 'ignore', 'pipe'] });
    let stderr = '';
    proc.stderr.on('data', (chunk) => { stderr += chunk.toString(); });
    proc.on('error', (err) => reject(err));
    proc.on('close', (code) => {
      if (code === 0) resolve();
      else reject(new Error(`ffmpeg exited ${code}: ${stderr.slice(-250)}`));
    });
  });
}

async function remuxFileToSeekableAudio(inPath, codec, stamp) {
  const flac = isFlacCodec(codec);
  const outExt = flac ? 'flac' : 'm4a';
  const outPath = path.join(os.tmpdir(), `tidal_out_${stamp}.${outExt}`);
  const base = ['-nostdin', '-loglevel', 'error', '-y', '-i', inPath, '-vn', '-c:a', 'copy'];

  try {
    if (flac) {
      await runFfmpeg([...base, outPath]);
      const outBuffer = await fs.promises.readFile(outPath);
      if (outBuffer.length > 0) {
        return { buffer: outBuffer, format: 'FLAC', mimeType: 'audio/flac', ext: 'flac' };
      }
    }
    await runFfmpeg([...base, '-movflags', '+faststart', outPath]);
    const outBuffer = await fs.promises.readFile(outPath);
    if (outBuffer.length > 0) {
      return { buffer: outBuffer, format: 'M4A', mimeType: 'audio/mp4', ext: 'm4a' };
    }
    throw new Error('empty ffmpeg output');
  } catch (_) {
    const raw = await fs.promises.readFile(inPath);
    return {
      buffer: raw,
      format: flac ? 'FLAC' : 'M4A',
      mimeType: flac ? 'audio/flac' : 'audio/mp4',
      ext: flac ? 'flac' : 'm4a'
    };
  } finally {
    fs.promises.unlink(outPath).catch(() => {});
  }
}

// Downloads segments in parallel and writes them to disk IN ORDER as they arrive.
// RAM stays small (no giant array + Buffer.concat copy) and disk writing overlaps with downloading.
async function downloadSegmentsToFile(urls, headers, concurrency, filePath) {
  const fh = await fs.promises.open(filePath, 'w');
  const ready = new Map();
  let next = 0;
  let nextWrite = 0;
  let totalBytes = 0;
  let failed = false;
  let writeChain = Promise.resolve();

  const flush = () => {
    writeChain = writeChain.then(async () => {
      while (ready.has(nextWrite)) {
        const buf = ready.get(nextWrite);
        ready.delete(nextWrite);
        await fh.write(buf);
        totalBytes += buf.length;
        nextWrite++;
      }
    });
    writeChain.catch(() => {});
  };

  const worker = async () => {
    while (!failed) {
      const i = next++;
      if (i >= urls.length) return;
      try {
        const r = await fetchWithTimeout(urls[i], { headers }, 15000);
        if (!r.ok) throw new Error(`Segment ${i} failed (${r.status})`);
        ready.set(i, Buffer.from(await r.arrayBuffer()));
        flush();
      } catch (e) {
        failed = true;
        throw e;
      }
    }
  };

  try {
    const results = await Promise.allSettled(
      Array.from({ length: Math.min(concurrency, urls.length) }, worker)
    );
    await writeChain;
    const bad = results.find((r) => r.status === 'rejected');
    if (bad) throw bad.reason;
    if (nextWrite !== urls.length) throw new Error(`Incomplete download (${nextWrite}/${urls.length})`);
    return totalBytes;
  } finally {
    await fh.close().catch(() => {});
  }
}

function serveBufferWithRange(req, res, entry, trackId = 'track') {
  const { buffer, contentLength, audioQuality, bitrateKbps, format, mimeType, ext } = entry;
  const safeId = String(trackId || 'track').replace(/[^a-zA-Z0-9_-]/g, '');

  res.set('Content-Type', mimeType || 'audio/mp4');
  res.set('Content-Disposition', `inline; filename="${safeId}.${ext || 'm4a'}"`);
  res.set('Accept-Ranges', 'bytes');
  res.set('Connection', 'keep-alive');
  res.set('Cache-Control', 'public, max-age=300');
  res.set('X-Audio-Format', format || 'M4A');
  if (audioQuality) res.set('X-Audio-Quality', String(audioQuality));
  if (bitrateKbps > 0) res.set('X-Audio-Bitrate-Kbps', String(bitrateKbps));
  res.set('X-Stream-Mode', `DASH-Remuxed-${format || 'M4A'}-Fast`);

  const rangeHeader = req.headers.range;
  if (rangeHeader) {
    const match = rangeHeader.match(/bytes=(\d*)-(\d*)/);
    if (match) {
      let start = match[1] ? parseInt(match[1], 10) : 0;
      let end = match[2] ? parseInt(match[2], 10) : contentLength - 1;
      if (isNaN(start)) start = 0;
      if (isNaN(end) || end >= contentLength) end = contentLength - 1;
      if (start >= contentLength || start > end) {
        res.status(416);
        res.set('Content-Range', `bytes */${contentLength}`);
        return res.end();
      }
      const chunk = buffer.subarray(start, end + 1);
      res.status(206);
      res.set('Content-Range', `bytes ${start}-${end}/${contentLength}`);
      res.set('Content-Length', String(chunk.length));
      return res.end(chunk);
    }
  }

  res.status(200);
  res.set('Content-Length', String(contentLength));
  return res.end(buffer);
}

// ---------------- SINGLE-FLIGHT TRACK BUILDER ----------------

function httpError(status, publicMessage, extra = {}) {
  const err = new Error(publicMessage);
  err.status = status;
  err.publicMessage = publicMessage;
  err.extra = extra;
  return err;
}

const MANIFEST_HEDGE_MS = 3000;

// Hedged request: if the first attempt has not answered after delayMs, launch a second identical one in parallel.
// First non-null result wins. If the first attempt finishes (even with null) before delayMs, no hedge is sent.
function hedged(fn, delayMs) {
  return new Promise((resolve) => {
    let settled = false;
    let active = 0;
    let timer = null;
    const done = (v) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(v);
    };
    const launch = () => {
      active++;
      Promise.resolve().then(fn).then(
        (v) => { active--; if (v) done(v); else if (active === 0) done(null); },
        () => { active--; if (active === 0) done(null); }
      );
    };
    launch();
    timer = setTimeout(() => { if (!settled) launch(); }, delayMs);
  });
}

// Fetches + parses the DASH manifest for ONE quality tier. Returns { streamInfo, meta } or null.
async function fetchManifestForQuality(q, tidalId, rawId, debugLog) {
  let proxyToken = await getProxyToken(false);
  if (!proxyToken) return null;
  const url = `${PROXY_HOST}/manifests?id=${encodeURIComponent(tidalId)}&quality=${q}`;
  const authHeaders = () => ({
    'User-Agent': 'Mozilla/5.0',
    'Authorization': `Bearer ${proxyToken}`,
    'Referer': `${FRONTEND_URL}/`
  });
  try {
    const tM = performance.now();
    let mRes = await fetchWithTimeout(url, { headers: authHeaders() }, 6000);
    console.log(`[${rawId}]   manifests ${q}: HTTP ${mRes.status} in ${Math.round(performance.now() - tM)}ms`);

    if (mRes.status === 401) {
      proxyToken = await getProxyToken(true);
      if (proxyToken) mRes = await fetchWithTimeout(url, { headers: authHeaders() }, 6000);
    }
    if (!mRes.ok) return null;

    const manifestJson = await mRes.json();
    const mpdUri = manifestJson?.data?.attributes?.uri;
    const formats = manifestJson?.data?.attributes?.formats;
    if (!(mpdUri && /^https?:\/\//i.test(mpdUri))) return null;

    const tMpd = performance.now();
    const mpdRes = await fetchWithTimeout(mpdUri, { headers: { 'User-Agent': 'Mozilla/5.0' } }, 6000);
    console.log(`[${rawId}]   mpd ${q}: HTTP ${mpdRes.status} in ${Math.round(performance.now() - tMpd)}ms`);
    if (!mpdRes.ok) return null;

    const dashInfo = parseDashMpd(await mpdRes.text());
    if (dashInfo && dashInfo.segmentUrls.length > 0) {
      return {
        streamInfo: dashInfo,
        meta: {
          audioQuality: q,
          codec: dashInfo.codec || (Array.isArray(formats) ? formats[0] : '')
        }
      };
    }
  } catch (e) {
    console.log(`[${rawId}]   manifest ${q} ERROR: ${String(e?.message || e)}`);
    debugLog.push({ url, error: String(e?.message || e) });
  }
  return null;
}

// Does the whole pipeline: resolve ID -> manifest -> segments -> remux.
async function buildTrack(rawId, durationSecQuery, titleQuery, artistQuery, debugLog) {
  const t0 = performance.now();
  const mark = (step) => console.log(`[${rawId}] ${step}: ${Math.round(performance.now() - t0)}ms`);

  let durationSec = Number(durationSecQuery || 0);
  let tidalId = /^\d+$/.test(rawId) ? rawId : null;
  let searchTitle = titleQuery;
  let searchArtist = artistQuery;

  // 1. ID resolution
  if (!tidalId) {
    const cachedMeta = ytMetaCache.get(rawId);
    searchTitle = titleQuery || cachedMeta?.title || '';
    searchArtist = artistQuery || cachedMeta?.artists?.[0] || '';
    if (!durationSec && cachedMeta?.durationSec) durationSec = cachedMeta.durationSec;

    if (searchTitle || searchArtist || rawId) {
      tidalId = await resolveTidalTrackId(searchTitle, searchArtist, durationSec, rawId, debugLog);
    }
    if (!tidalId) {
      throw httpError(404, 'Track not found on Tidal', {
        rawId, title: searchTitle, artist: searchArtist
      });
    }
  }
  mark('id resolved');

  // 2. Manifest + MPD (cached for a few minutes)
  let streamInfo = null;
  let meta = {};

  const cachedManifest = getCachedManifest(tidalId);
  if (cachedManifest) {
    streamInfo = cachedManifest.streamInfo;
    meta = cachedManifest.meta;
  } else {
    for (const q of ['LOSSLESS', 'HI_RES_LOSSLESS', 'HI_RES']) {
      const r = await hedged(() => fetchManifestForQuality(q, tidalId, rawId, debugLog), MANIFEST_HEDGE_MS);
      if (r) {
        streamInfo = r.streamInfo;
        meta = r.meta;
        break;
      }
    }
    if (streamInfo) setCachedManifest(tidalId, streamInfo, meta);
  }
  mark('manifest ready');

  if (!streamInfo || !Array.isArray(streamInfo.segmentUrls) || streamInfo.segmentUrls.length === 0) {
    throw httpError(404, 'Stream unavailable', {
      error: 'High quality stream URL not available from upstream',
      id: tidalId || rawId
    });
  }

  // 3. Download segments
  const commonHeaders = {
    'User-Agent': 'Mozilla/5.0',
    'Referer': `${FRONTEND_URL}/`,
    'Connection': 'keep-alive'
  };
  const stamp = `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
  const inPath = path.join(os.tmpdir(), `tidal_in_${stamp}.mp4`);
  let remuxed;
  try {
    const bytes = await downloadSegmentsToFile(streamInfo.segmentUrls, commonHeaders, 16, inPath);
    mark(`segments downloaded (${(bytes / 1048576).toFixed(1)} MB)`);

    // 4. Remux
    remuxed = await remuxFileToSeekableAudio(inPath, streamInfo.codec || meta.codec, stamp);
    mark('remux done');
  } finally {
    fs.promises.unlink(inPath).catch(() => {});
  }

  const contentLength = remuxed.buffer.length;
  const effectiveDuration = durationSec > 0 ? durationSec : (streamInfo.mpdDurationSec || 0);
  const cacheEntry = {
    buffer: remuxed.buffer,
    contentLength,
    mimeType: remuxed.mimeType,
    format: remuxed.format,
    ext: remuxed.ext,
    audioQuality: meta?.audioQuality || '',
    bitrateKbps: calculateRealBitrateKbps(meta, contentLength, effectiveDuration)
  };
  if (rawId) setCachedDash(rawId, cacheEntry);
  if (tidalId && tidalId !== rawId) setCachedDash(tidalId, cacheEntry);
  return cacheEntry;
}

// Single-flight: cache hit -> instant; already running -> share it; else start it.
// The promise is registered synchronously (before any await), so probe + play never duplicate work.
function getTrack(key, build) {
  const hit = getCachedDash(key);
  if (hit) return Promise.resolve(hit);
  if (activeDownloads.has(key)) return activeDownloads.get(key);
  const p = build().finally(() => activeDownloads.delete(key));
  activeDownloads.set(key, p);
  return p;
}

// ---------------- ROUTES ----------------

// BitChord reads either / or /manifest.json
app.get('/manifest.json', (req, res) => {
  res.json(BITCHORD_MANIFEST);
});

function statusPayload() {
  cleanupExpiredCache();
  return {
    status: 'ok',
    service: 'itunes-youtube-tidal-dash-bridge',
    coverFilter: 'strict (title + artist + album)',
    failedIdTtlMinutes: 2,
    proxyManifestTokenReady: Boolean(activeProxyToken),
    audioCachedTracks: dashCache.size,
    audioCacheUsedMB: Number((currentCacheBytes / (1024 * 1024)).toFixed(2)),
    activeBuilds: activeDownloads.size,
    warmQueued: warmQueue.length,
    warmRunning,
    manifestCachedCount: manifestCache.size,
    tidalIdCachedCount: tidalIdCache.size,
    tidalIdCacheUsedMB: Number((currentTidalIdCacheBytes / (1024 * 1024)).toFixed(4)),
    failedIdCachedCount: failedIdCache.size,
    searchCachedQueries: searchCache.size
  };
}

app.get('/', (req, res) => {
  if (req.query.status === '1') return res.json(statusPayload());
  return res.json(BITCHORD_MANIFEST);
});

app.get('/status', (req, res) => res.json(statusPayload()));

app.get('/search', async (req, res) => {
  const q = String(req.query.q || '').trim();
  const debug = req.query.debug === '1';
  const isBitChordFormat = req.query.format === 'bitchord';

  if (!q) {
    if (debug) return res.json({ error: 'Query missing' });
    return res.json(isBitChordFormat ? { tracks: [] } : []);
  }

  try {
    const list = await searchYouTubeMetadata(q, 25);
    if (debug) {
      return res.json({ source: list[0]?.source || 'none', count: list.length, sample: list[0] });
    }
    if (isBitChordFormat) {
      return res.json({ tracks: list });
    }
    return res.json(list);
  } catch (err) {
    console.error('[SEARCH] Exception:', err?.message || err);
    if (debug) return res.json({ query: q, error: 'Search failed' });
    return res.json(isBitChordFormat ? { tracks: [] } : []);
  }
});

// BitChord stream endpoint wrapper -> points straight to /play/:id
// Also WARMS UP the track in the background so /play finds it ready (or in progress).
// Warm-up queue: prepares the top search results in the background, max 2 at a time (protects Render RAM).
const WARM_CONCURRENCY = 2;
const WARM_QUEUE_MAX = 5;
let warmRunning = 0;
const warmQueue = [];

function pumpWarmQueue() {
  while (warmRunning < WARM_CONCURRENCY && warmQueue.length > 0) {
    const id = warmQueue.shift();
    if (getCachedDash(id) || activeDownloads.has(id)) continue;
    warmRunning++;
    getTrack(id, () => buildTrack(id, 0, '', '', []))
      .catch(() => {})
      .finally(() => {
        warmRunning--;
        pumpWarmQueue();
      });
  }
}

function enqueueWarm(id) {
  if (!id || getCachedDash(id) || activeDownloads.has(id) || warmQueue.includes(id)) return;
  if (warmQueue.length >= WARM_QUEUE_MAX) return;
  warmQueue.push(id);
  pumpWarmQueue();
}

app.get(['/stream/:id', '/stream'], (req, res) => {
  const rawId = String(req.params.id || req.query.id || '').trim();
  const quality = String(req.query.quality || 'lossless').trim();
  if (!rawId) {
    return res.status(400).json({ error: 'Missing track id' });
  }

  // fresh=1 marks the first result of a NEW search: drop still-queued warm-ups of the old search.
  if (req.query.fresh === '1') warmQueue.length = 0;
  enqueueWarm(rawId);

  const protocol = req.headers['x-forwarded-proto'] || req.protocol || 'https';
  const host = req.headers['x-forwarded-host'] || req.get('host');
  const streamUrl = `${protocol}://${host}/play/${encodeURIComponent(rawId)}`;
  return res.json({
    url: streamUrl,
    streamUrl,
    quality,
    id: rawId
  });
});

app.get('/play/:id', async (req, res) => {
  const rawId = String(req.params.id || '').trim();
  const targetUrl = String(req.query.url || '').trim();
  const durationSecQuery = Number(req.query.durationSec || 0);
  const titleQuery = String(req.query.title || '').trim();
  const artistQuery = String(req.query.artist || '').trim();
  const showDebug = req.query.debug === '1';
  const debugLog = [];

  console.log(`[${rawId}] /play range=${req.headers.range || 'none'}`);

  if (targetUrl && !isAllowedStreamUrl(targetUrl)) {
    return res.status(400).json({ error: 'Invalid or disallowed stream URL' });
  }

  try {
    // ---- Direct URL passthrough (only when ?url= is given) ----
    if (targetUrl) {
      const headers = {
        'User-Agent': 'Mozilla/5.0',
        'Referer': `${FRONTEND_URL}/`,
        'Connection': 'keep-alive'
      };
      if (req.headers.range) headers.Range = req.headers.range;

      const upstreamRes = await fetchWithTimeout(targetUrl, { headers }, 20000);
      if (!upstreamRes.ok && upstreamRes.status !== 206) {
        return res.status(upstreamRes.status).send('Upstream stream error');
      }

      const contentLength = Number(upstreamRes.headers.get('content-length') || 0);
      const safeId = String(rawId || 'track').replace(/[^a-zA-Z0-9_-]/g, '');

      res.status(upstreamRes.status);
      res.set('Content-Type', upstreamRes.headers.get('content-type') || 'audio/mp4');
      res.set('Content-Disposition', `inline; filename="${safeId}.m4a"`);
      res.set('Connection', 'keep-alive');
      res.set('Accept-Ranges', 'bytes');
      if (contentLength > 0) res.set('Content-Length', String(contentLength));
      if (upstreamRes.headers.get('content-range')) {
        res.set('Content-Range', upstreamRes.headers.get('content-range'));
      }
      return Readable.fromWeb(upstreamRes.body).pipe(res);
    }

    // ---- Normal path: single-flight pipeline ----
    if (!rawId) return res.status(400).json({ error: 'Missing track id' });

    // A real play request has priority: drop warm-ups that have not started yet.
    if (!getCachedDash(rawId) && !activeDownloads.has(rawId)) warmQueue.length = 0;

    const entry = await getTrack(rawId, () =>
      buildTrack(rawId, durationSecQuery, titleQuery, artistQuery, debugLog)
    );
    return serveBufferWithRange(req, res, entry, rawId);
  } catch (err) {
    if (err?.status) {
      return res.status(err.status).json(
        showDebug
          ? { error: err.publicMessage, ...(err.extra || {}), debug: debugLog }
          : { error: err.publicMessage }
      );
    }
    console.error('[PLAY] Error:', err?.message || err);
    return res.status(500).send('Proxy stream error');
  }
});

app.listen(PORT, () => console.log(`Server running on port ${PORT}`));
