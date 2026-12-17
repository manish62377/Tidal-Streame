const express = require('express');
const cors = require('cors');
const { Readable } = require('stream');

const app = express();
const PORT = process.env.PORT || 3000;
const FRONTEND_URL = 'https://tidal.odskyler.com';
const TIDAL_API = 'https://api.tidal.com/v1';
const PROXY_HOST = 'https://hifi.odskyler.com';

app.use(cors());
app.use(express.json());

// Fallback Tidal Search Auth (env या आखिरी वर्किंग टोकन)
let runtimeTidalAuth =
  process.env.TIDAL_BEARER_TOKEN ||
  'Bearer eyJraWQiOiJ2OU1GbFhqWSIsImFsZyI6IkVTMjU2In0.eyJ0eXBlIjoibzJfYWNjZXNzIiwic2NvcGUiOiIiLCJnVmVyIjowLCJzVmVyIjowLCJjaWQiOjEzNTU3LCJhdCI6IklOVEVSTkFMIiwiZXhwIjoxNzk3NTI2MDg4LCJpc3MiOiJodHRwczovL2F1dGgudGlkYWwuY29tL3YxIn0.B_W35i9LIKkv_r2htOHkTUc51bB5Stm09ySkidrpY7WnLELcSHLd0TVfO6vXqeu_rnH1BBm-o-E9lu0g6Nw8EQ';

// सुरक्षित Fallback टोकन अलग से स्टोर करें ताकि खराब auto-token इसे खराब न करे
const INITIAL_FALLBACK_AUTH = runtimeTidalAuth;

// इन-मेमोरी ऑटो-टोकन स्टोर (hifi.odskyler.com/token के लिए)
let activeProxyToken = process.env.HIFI_BEARER_TOKEN || null;
let proxyTokenExpiresAt = activeProxyToken ? Date.now() + 55 * 60 * 1000 : 0;
let pendingTokenPromise = null; // In-flight lock ताकि एक साथ कई रिक्वेस्ट /token को हिट न करें

// In-Memory DASH Combined Cache (Render 512MB RAM के लिए 100MB की सुरक्षित लिमिट + 5 Minute TTL)
const dashCache = new Map(); // key: trackId -> { buffer, contentLength, mimeType, format, audioQuality, bitrateKbps, expiresAt }
const activeDownloads = new Map(); // Duplicate download रोकने के लिए (Probe + Play एक ही promise use करेंगे)
const MAX_CACHE_BYTES = 100 * 1024 * 1024; // 100 MB अधिकतम
const CACHE_TTL_MS = 5 * 60 * 1000;        // 5 मिनट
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
  return entry;
}

function setCachedDash(id, entry) {
  cleanupExpiredCache();
  // अगर कोई एक ही गाना 100MB से बड़ा हो, तो उसे कैश न करें
  if (entry.contentLength > MAX_CACHE_BYTES) return;

  // अगर यही गाना पहले से कैश में है तो पुराना साइज घटा दें
  if (dashCache.has(id)) {
    currentCacheBytes -= dashCache.get(id).contentLength;
    dashCache.delete(id);
  }

  // जब तक जगह न बन जाए, सबसे पुराने गाने हटाते जाएं (FIFO)
  while (currentCacheBytes + entry.contentLength > MAX_CACHE_BYTES && dashCache.size > 0) {
    const oldestKey = dashCache.keys().next().value;
    const oldestEntry = dashCache.get(oldestKey);
    currentCacheBytes -= oldestEntry.contentLength;
    dashCache.delete(oldestKey);
  }

  dashCache.set(id, { ...entry, expiresAt: Date.now() + CACHE_TTL_MS });
  currentCacheBytes += entry.contentLength;
}

// Har 60 second mein expire gaane RAM se hatao
setInterval(cleanupExpiredCache, 60 * 1000).unref();

// Safe fetch wrapper with timeout ताकि कोई भी बाहरी रिक्वेस्ट हैंग न हो
async function fetchWithTimeout(url, options = {}, timeoutMs = 8000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timer);
  }
}

// JWT से payload सुरक्षित रूप से निकालने का हेल्पर
function decodeJwtPayload(authHeaderOrToken) {
  try {
    const raw = String(authHeaderOrToken || '').replace(/^Bearer\s+/i, '').trim();
    const parts = raw.split('.');
    if (parts.length !== 3) return null;
    const jsonStr = Buffer.from(parts[1], 'base64url').toString('utf8');
    const payload = JSON.parse(jsonStr);
    return payload && typeof payload === 'object' ? payload : null;
  } catch {
    return null;
  }
}

// JWT से exp निकालने का हेल्पर (पुराने फ़ंक्शन्स के साथ कम्पैटिबल)
function parseJwtExpiryMs(authHeaderOrToken) {
  const payload = decodeJwtPayload(authHeaderOrToken);
  return payload?.exp ? Number(payload.exp) * 1000 : 0;
}

// चेक करें कि टोकन वास्तव में वैध और अन-एक्सपायर्ड Tidal JWT है या नहीं
function isValidTidalJwt(token) {
  const raw = String(token || '').replace(/^Bearer\s+/i, '').trim();
  const payload = decodeJwtPayload(raw);
  if (!payload) return { valid: false, reason: 'Invalid JWT structure/payload' };

  const now = Date.now();
  const expMs = payload.exp ? Number(payload.exp) * 1000 : 0;
  if (expMs > 0 && expMs <= now + 60 * 1000) {
    return { valid: false, reason: 'Token expired or expiring within 1m' };
  }

  // Tidal के टोकन में आमतौर पर iss में tidal.com होता है (जैसे https://auth.tidal.com/v1)
  if (payload.iss && !String(payload.iss).toLowerCase().includes('tidal.com')) {
    return { valid: false, reason: `Unexpected issuer: ${payload.iss}` };
  }

  return { valid: true, expMs, payload };
}

// किसी भी JSON स्ट्रक्चर या टेक्स्ट से सबसे पहले मिलने वाला साफ़ JWT निकालें
function extractTokenCandidate(rawText) {
  const cleanText = String(rawText || '').trim();
  if (!cleanText) return null;

  // 1) JSON के रूप में पार्स करने की कोशिश करें
  try {
    const data = JSON.parse(cleanText);
    const directCandidates = [
      data?.access_token,
      data?.token,
      data?.jwt,
      data?.data?.access_token,
      data?.data?.token,
      data?.data?.jwt,
      data?.result?.token,
      data?.result?.access_token
    ].filter(Boolean);

    for (const c of directCandidates) {
      const cleaned = String(c).replace(/^Bearer\s+/i, '').trim();
      if (cleaned.split('.').length === 3) return cleaned;
    }

    // अगर सीधा फ़ील्ड नहीं मिला, तो JSON में किसी भी JWT पैटर्न को ढूँढें
    const nestedMatch = JSON.stringify(data).match(/eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/);
    if (nestedMatch) return nestedMatch[0];
  } catch {
    // 2) अगर JSON नहीं है (plain text या अलग फॉर्मैट), तो सीधे JWT Regex लगाएं
    const textMatch = cleanText.match(/eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/);
    if (textMatch) return textMatch[0];
  }

  return null;
}

// Upgraded Auto-Token: Single-Flight Lock + Smart Extraction + JWT Validation + Safe Fallback
async function getAutoToken(forceRefresh = false) {
  const now = Date.now();
  if (!forceRefresh && activeProxyToken && now < proxyTokenExpiresAt - 120000) {
    const check = isValidTidalJwt(activeProxyToken);
    if (check.valid) return activeProxyToken;
  }

  if (pendingTokenPromise) {
    return pendingTokenPromise;
  }

  pendingTokenPromise = (async () => {
    try {
      const tokenRes = await fetchWithTimeout(`${PROXY_HOST}/token`, {
        headers: {
          'User-Agent': 'Mozilla/5.0',
          'Accept': 'application/json, text/plain, */*',
          'Referer': `${FRONTEND_URL}/`
        }
      }, 8000);

      if (!tokenRes.ok) {
        console.warn(`[TOKEN] Upstream returned HTTP ${tokenRes.status}`);
        return activeProxyToken || null;
      }

      const rawText = await tokenRes.text();
      const candidate = extractTokenCandidate(rawText);

      if (!candidate) {
        console.warn(`[TOKEN] No JWT found in /token response. Preview: ${rawText.slice(0, 120)}`);
        return activeProxyToken || null;
      }

      const validation = isValidTidalJwt(candidate);
      if (!validation.valid) {
        console.warn(`[TOKEN] Rejected upstream token: ${validation.reason}`);
        return activeProxyToken || null;
      }

      activeProxyToken = candidate;
      proxyTokenExpiresAt = validation.expMs > now ? validation.expMs : now + 50 * 60 * 1000;

      // सिर्फ़ वैलिडेशन पास होने के बाद ही fallback टोकन अपडेट करें
      runtimeTidalAuth = `Bearer ${activeProxyToken}`;
      console.log(`[TOKEN] Auto-refreshed (validated). Valid until: ${new Date(proxyTokenExpiresAt).toISOString()}`);
      return activeProxyToken;
    } catch (err) {
      console.error('[TOKEN] Auto-fetch error:', err?.message || err);
    } finally {
      pendingTokenPromise = null;
    }
    return activeProxyToken || null;
  })();

  return pendingTokenPromise;
}

// सर्वर स्टार्ट होते ही एक बार टोकन वार्म-अप करें और हर 20 मिनट में चुपचाप रिफ़्रेश करें
getAutoToken(true);
setInterval(() => getAutoToken(false), 20 * 60 * 1000).unref();

function detectRealAudioFormat(rawContentType, url = '', fallbackCodec = '', audioQuality = '') {
  const ct = String(rawContentType || '').toLowerCase();
  const u = String(url || '').toLowerCase();
  const codec = String(fallbackCodec || '').toLowerCase();
  const qual = String(audioQuality || '').toLowerCase();

  if (ct && !ct.includes('octet-stream')) {
    if (ct.includes('flac')) return { format: 'FLAC', mimeType: 'audio/flac' };
    if (ct.includes('mp4') || ct.includes('m4a') || ct.includes('aac')) {
      return { format: ct.includes('aac') ? 'AAC' : 'M4A', mimeType: 'audio/mp4' };
    }
    if (ct.includes('mpeg') || ct.includes('mp3')) return { format: 'MP3', mimeType: 'audio/mpeg' };
    if (ct.includes('opus')) return { format: 'OPUS', mimeType: 'audio/ogg' };
    if (ct.includes('ogg')) return { format: 'OGG', mimeType: 'audio/ogg' };
    if (ct.includes('wav')) return { format: 'WAV', mimeType: 'audio/wav' };
  }

  if (u.includes('.flac') || codec.includes('flac')) return { format: 'FLAC', mimeType: 'audio/flac' };
  if (u.includes('.m4s') || u.includes('.mp4') || u.includes('.m4a') || codec.includes('mp4a')) {
    return { format: 'M4A', mimeType: 'audio/mp4' };
  }
  if (u.includes('.mp3') || codec.includes('mp3')) return { format: 'MP3', mimeType: 'audio/mpeg' };
  if (u.includes('.opus') || codec.includes('opus')) return { format: 'OPUS', mimeType: 'audio/ogg' };
  if (u.includes('.aac') || codec.includes('aac')) return { format: 'AAC', mimeType: 'audio/aac' };
  if (qual.includes('lossless') || qual.includes('hires') || qual.includes('hi_res')) {
    return { format: 'FLAC', mimeType: 'audio/flac' };
  }

  return { format: 'M4A', mimeType: 'audio/mp4' };
}

function calculateRealBitrateKbps(itemOrMeta, contentLengthBytes, durationSec) {
  const apiBitrate = Number(
    itemOrMeta?.bitrate ||
      itemOrMeta?.bitrateKbps ||
      itemOrMeta?.audioBitrate ||
      (itemOrMeta?.bps ? itemOrMeta.bps / 1000 : 0)
  );
  if (apiBitrate > 0) {
    return Math.round(apiBitrate > 10000 ? apiBitrate / 1000 : apiBitrate);
  }
  if (contentLengthBytes > 0 && durationSec > 0) {
    return Math.round((contentLengthBytes * 8) / (durationSec * 1000));
  }
  return 0;
}

function buildCoverUrl(coverId) {
  if (!coverId || typeof coverId !== 'string') return undefined;
  const slug = coverId.replace(/-/g, '/');
  return `https://resources.tidal.com/images/${slug}/640x640.jpg`;
}

// MPD से duration (seconds) निकालने का हेल्पर
function parseMpdDurationSec(xml) {
  const match = xml.match(/mediaPresentationDuration="PT(?:(\d+)H)?(?:(\d+)M)?(?:([\d.]+)S)?"/i);
  if (!match) return 0;
  const hours = Number(match[1] || 0);
  const mins = Number(match[2] || 0);
  const secs = Number(match[3] || 0);
  return hours * 3600 + mins * 60 + secs;
}

function parseDashMpd(xml) {
  const cleanXml = xml.replace(/&amp;/g, '&');
  const templateMatch = cleanXml.match(/<SegmentTemplate[^>]*>/i);
  if (!templateMatch) return null;

  const tag = templateMatch[0];
  const initMatch = tag.match(/initialization="([^"]+)"/i);
  const mediaMatch = tag.match(/media="([^"]+)"/i);
  const startNumMatch = tag.match(/startNumber="(\d+)"/i);
  const codecMatch = cleanXml.match(/codecs="([^"]+)"/i);

  if (!initMatch || !mediaMatch) return null;

  const initUrl = initMatch[1];
  const mediaTemplate = mediaMatch[1];
  const startNumber = startNumMatch ? parseInt(startNumMatch[1], 10) : 1;

  let totalSegments = 0;
  const timelineMatch = cleanXml.match(/<SegmentTimeline[^>]*>([\s\S]*?)<\/SegmentTimeline>/i);
  if (timelineMatch) {
    const sTags = timelineMatch[1].match(/<S\b[^>]*\/?>/gi) || [];
    for (const sTag of sTags) {
      const rMatch = sTag.match(/r="(-?\d+)"/i);
      const repeat = rMatch ? parseInt(rMatch[1], 10) : 0;
      totalSegments += repeat >= 0 ? repeat + 1 : 1;
    }
  }

  if (totalSegments <= 0) return null;

  const segmentUrls = [initUrl];
  for (let i = 0; i < totalSegments; i++) {
    const num = startNumber + i;
    segmentUrls.push(mediaTemplate.replace(/\$Number\$/g, String(num)));
  }

  return {
    type: 'dash',
    segmentUrls,
    codec: codecMatch ? codecMatch[1] : '',
    mpdDurationSec: parseMpdDurationSec(cleanXml)
  };
}

// सारे DASH सेगमेंट्स को एक साथ बैच में तेज़ी से डाउनलोड कर एक Buffer में कंबाइन करें (concurrency = 12)
async function downloadAndCombineDashSegments(segmentUrls, headers, concurrency = 12) {
  const results = new Array(segmentUrls.length);
  for (let i = 0; i < segmentUrls.length; i += concurrency) {
    const batch = segmentUrls.slice(i, i + concurrency);
    const batchPromises = batch.map(async (segUrl, idx) => {
      const segRes = await fetchWithTimeout(segUrl, { headers }, 10000);
      if (!segRes.ok) {
        throw new Error(`Segment ${i + idx} failed with status ${segRes.status}`);
      }
      const arrayBuf = await segRes.arrayBuffer();
      results[i + idx] = Buffer.from(arrayBuf);
    });
    await Promise.all(batchPromises);
  }
  return Buffer.concat(results);
}

// HTTP Range header पार्स करके Buffer से 206 Partial Content या 200 भेजने वाला हेल्पर
function serveBufferWithRange(req, res, entry) {
  const { buffer, contentLength, mimeType, format, audioQuality, bitrateKbps } = entry;

  res.set('Content-Type', mimeType);
  res.set('Accept-Ranges', 'bytes');
  res.set('Cache-Control', 'public, max-age=300');
  res.set('X-Audio-Format', format);
  if (audioQuality) res.set('X-Audio-Quality', String(audioQuality));
  if (bitrateKbps > 0) res.set('X-Audio-Bitrate-Kbps', String(bitrateKbps));
  res.set('X-Stream-Mode', 'DASH-Combined-5m-Cache');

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

function extractStreamInfo(parsed) {
  const direct = parsed?.OriginalTrackUrl || parsed?.url || parsed?.streamUrl || '';
  if (direct && /^https?:\/\//i.test(direct)) {
    return { type: 'direct', url: direct, codec: parsed?.codec || '' };
  }

  if (parsed?.manifest && typeof parsed.manifest === 'string') {
    const rawManifest = parsed.manifest.trim();
    if (/^https?:\/\//i.test(rawManifest)) {
      return { type: 'direct', url: rawManifest, codec: parsed?.codec || '' };
    }
    try {
      const decoded = Buffer.from(rawManifest, 'base64').toString('utf8').trim();
      if (decoded.startsWith('{')) {
        const json = JSON.parse(decoded);
        const manifestUrl = Array.isArray(json?.urls) ? json.urls[0] : '';
        if (manifestUrl && /^https?:\/\//i.test(manifestUrl)) {
          return { type: 'direct', url: manifestUrl, codec: json?.codecs || parsed?.codec || '' };
        }
      }
      if (decoded.includes('<MPD') || decoded.includes('<SegmentTemplate')) {
        const dashInfo = parseDashMpd(decoded);
        if (dashInfo) {
          return {
            type: 'dash',
            segmentUrls: dashInfo.segmentUrls,
            codec: dashInfo.codec || parsed?.codec || '',
            mpdDurationSec: dashInfo.mpdDurationSec || 0
          };
        }
      }
    } catch (_) {}
  }

  return null;
}

function extractTrackList(data) {
  if (Array.isArray(data)) return data;
  if (Array.isArray(data?.items)) return data.items;
  if (Array.isArray(data?.data?.items)) return data.data.items;
  if (Array.isArray(data?.data)) return data.data;
  if (Array.isArray(data?.tracks?.items)) return data.tracks.items;
  if (Array.isArray(data?.data?.tracks?.items)) return data.data.tracks.items;
  return [];
}

function formatTrackItem(item) {
  const durationSec = Number(item.duration || (item.durationMs ? item.durationMs / 1000 : 0));
  const detected = detectRealAudioFormat(
    item.mimeType || item.contentType,
    item.url || item.streamUrl,
    item.codec || item.format,
    item.audioQuality
  );
  const bitrateKbps = calculateRealBitrateKbps(item, Number(item.fileSize || 0), durationSec);
  const artistsList =
    Array.isArray(item.artists) && item.artists.length > 0
      ? item.artists.map((a) => (typeof a === 'string' ? a : a?.name)).filter(Boolean)
      : item.artist?.name
        ? [item.artist.name]
        : ['Unknown Artist'];

  return {
    id: String(item.id),
    title: String(item.title || 'Unknown Title'),
    artists: artistsList,
    album: item.album?.title || undefined,
    durationMs: Math.round(durationSec * 1000),
    artworkUrl: buildCoverUrl(item.album?.cover),
    audioQuality: item.audioQuality || undefined,
    format: detected.format,
    mimeType: detected.mimeType,
    bitrateKbps
  };
}

app.get('/', (req, res) => {
  cleanupExpiredCache();
  const fallbackExp = parseJwtExpiryMs(runtimeTidalAuth);
  res.json({
    status: 'ok',
    service: 'tidal-dash-bridge',
    frontend: FRONTEND_URL,
    api: TIDAL_API,
    proxy: PROXY_HOST,
    autoTokenReady: Boolean(activeProxyToken),
    autoTokenValidUntil: proxyTokenExpiresAt ? new Date(proxyTokenExpiresAt).toISOString() : null,
    cachedTracks: dashCache.size,
    cacheUsedMB: Number((currentCacheBytes / (1024 * 1024)).toFixed(2)),
    cacheLimitMB: 100,
    cacheTTLMin: 5,
    fallbackTokenValidUntil: fallbackExp ? new Date(fallbackExp).toISOString() : null
  });
});

// Zero-restart hot update endpoint
app.post('/admin/set-token', (req, res) => {
  const secret = process.env.ADMIN_SECRET;
  if (secret && req.headers['x-admin-secret'] !== secret) {
    return res.status(403).json({ error: 'Invalid admin secret' });
  }
  const incoming = String(req.body?.token || req.body?.authorization || '').trim();
  if (!incoming) {
    return res.status(400).json({ error: 'Missing token in JSON body' });
  }
  runtimeTidalAuth = /^Bearer\s+/i.test(incoming) ? incoming : `Bearer ${incoming}`;
  const expMs = parseJwtExpiryMs(runtimeTidalAuth);
  return res.json({
    ok: true,
    validUntil: expMs ? new Date(expMs).toISOString() : 'unknown'
  });
});

// 1. Search Endpoint
app.get('/search', async (req, res) => {
  const q = String(req.query.q || '').trim();
  const countryCode = String(req.query.countryCode || 'US').trim() || 'US';
  const debug = req.query.debug === '1';

  if (!q) return res.json(debug ? { error: 'Query missing' } : []);

  const debugLog = [];
  const tidalUrl = `${TIDAL_API}/search/tracks?query=${encodeURIComponent(q)}&limit=25&offset=0&countryCode=${encodeURIComponent(countryCode)}`;

  const trySearchWithAuth = async (authHeader, label) => {
    try {
      const response = await fetchWithTimeout(tidalUrl, {
        headers: {
          'User-Agent': 'Mozilla/5.0',
          'Authorization': authHeader,
          'Referer': `${FRONTEND_URL}/`
        }
      }, 8000);

      if (!response.ok) {
        const errText = await response.text();
        debugLog.push({ label, url: tidalUrl, status: response.status, error: errText.slice(0, 200) });
        return { ok: false, status: response.status };
      }

      const data = await response.json();
      const list = extractTrackList(data);
      if (list.length > 0) {
        return { ok: true, results: list.slice(0, 25).map(formatTrackItem) };
      }
      debugLog.push({ label, url: tidalUrl, status: response.status, error: 'Empty list returned' });
      return { ok: false, status: response.status };
    } catch (e) {
      debugLog.push({ label, url: tidalUrl, error: String(e?.message || e) });
      return { ok: false, status: 0 };
    }
  };

  try {
    let autoToken = await getAutoToken(false);
    if (autoToken) {
      const attempt1 = await trySearchWithAuth(`Bearer ${autoToken}`, 'auto-token');
      if (attempt1.ok) {
        return res.json(debug ? { source: 'auto-token', count: attempt1.results.length, sample: attempt1.results[0] } : attempt1.results);
      }
      if (attempt1.status === 401) {
        autoToken = await getAutoToken(true);
        if (autoToken) {
          const attempt2 = await trySearchWithAuth(`Bearer ${autoToken}`, 'auto-token-refreshed');
          if (attempt2.ok) {
            return res.json(debug ? { source: 'auto-token-refreshed', count: attempt2.results.length, sample: attempt2.results[0] } : attempt2.results);
          }
        }
      }
    }

    if (runtimeTidalAuth) {
      const attempt3 = await trySearchWithAuth(runtimeTidalAuth, 'runtime-fallback');
      if (attempt3.ok) {
        return res.json(debug ? { source: 'runtime-fallback', count: attempt3.results.length, sample: attempt3.results[0] } : attempt3.results);
      }
    }

    console.error('[SEARCH] All candidates failed:', JSON.stringify(debugLog));
    return res.json(debug ? { query: q, failed: true, attempts: debugLog } : []);
  } catch (err) {
    console.error('[SEARCH] Exception:', err?.message || err);
    return res.json(debug ? { query: q, error: String(err?.message || err), attempts: debugLog } : []);
  }
});

// 2. Stream Endpoint (Unified DASH Buffer + Range Seeking + Deduplication + Real Content-Length & Bitrate)
app.get('/play/:id', async (req, res) => {
  const id = String(req.params.id || '').trim();
  const targetUrl = String(req.query.url || '').trim();
  const durationSecQuery = Number(req.query.durationSec || 0);
  const debugLog = [];

  try {
    // 0. अगर पहले से कैश में कंबाइंड फाइल मौजूद है तो तुरंत सर्व करें (Zero-latency Seek!)
    if (id && !targetUrl) {
      const cached = getCachedDash(id);
      if (cached) {
        return serveBufferWithRange(req, res, cached);
      }
    }

    // 1. अगर यही गाना अभी डाउनलोड/कंबाइन हो रहा है -> दोबारा डाउनलोड न करें, उसी का wait करें
    if (id && !targetUrl && activeDownloads.has(id)) {
      const entry = await activeDownloads.get(id);
      return serveBufferWithRange(req, res, entry);
    }

    let streamInfo = targetUrl ? { type: 'direct', url: targetUrl, codec: '' } : null;
    let meta = {};

    if (!streamInfo && id) {
      const qualities = ['LOSSLESS', 'HI_RES_LOSSLESS'];

      // Step 1: hifi.odskyler.com/manifests
      let proxyToken = await getAutoToken(false);
      for (const q of qualities) {
        if (!proxyToken) {
          debugLog.push({ url: `${PROXY_HOST}/token`, error: 'Auto token unavailable' });
          break;
        }

        const proxyManifestUrl = `${PROXY_HOST}/manifests?id=${encodeURIComponent(id)}&quality=${q}`;
        try {
          let mRes = await fetchWithTimeout(proxyManifestUrl, {
            headers: {
              'User-Agent': 'Mozilla/5.0',
              'Authorization': `Bearer ${proxyToken}`,
              'Referer': `${FRONTEND_URL}/`
            }
          }, 8000);

          if (mRes.status === 401) {
            proxyToken = await getAutoToken(true);
            if (proxyToken) {
              mRes = await fetchWithTimeout(proxyManifestUrl, {
                headers: {
                  'User-Agent': 'Mozilla/5.0',
                  'Authorization': `Bearer ${proxyToken}`,
                  'Referer': `${FRONTEND_URL}/`
                }
              }, 8000);
            }
          }

          if (!mRes.ok) {
            debugLog.push({ url: proxyManifestUrl, status: mRes.status });
            continue;
          }

          const manifestJson = await mRes.json();
          const mpdUri = manifestJson?.data?.attributes?.uri;
          const formats = manifestJson?.data?.attributes?.formats;

          if (mpdUri && /^https?:\/\//i.test(mpdUri)) {
            const mpdRes = await fetchWithTimeout(mpdUri, {
              headers: { 'User-Agent': 'Mozilla/5.0' }
            }, 8000);

            if (!mpdRes.ok) {
              debugLog.push({ url: mpdUri, status: mpdRes.status, error: 'MPD download failed' });
              continue;
            }

            const mpdText = await mpdRes.text();
            const dashInfo = parseDashMpd(mpdText);
            if (dashInfo && dashInfo.segmentUrls.length > 0) {
              meta = {
                audioQuality: q,
                codec: dashInfo.codec || (Array.isArray(formats) ? formats[0] : '')
              };
              streamInfo = dashInfo;
              break;
            } else {
              debugLog.push({ url: mpdUri, error: 'Failed to parse MPD XML' });
            }
          } else {
            debugLog.push({ url: proxyManifestUrl, error: 'No data.attributes.uri in response' });
          }
        } catch (e) {
          debugLog.push({ url: proxyManifestUrl, error: String(e?.message || e) });
        }
      }

      // Step 2: Fallback -> api.tidal.com
      if (!streamInfo) {
        const candidates = [];
        for (const q of qualities) {
          candidates.push(`${TIDAL_API}/tracks/${encodeURIComponent(id)}/playbackinfopostpaywall?audioquality=${q}&playbackmode=STREAM&assetpresentation=FULL`);
          candidates.push(`${FRONTEND_URL}/track/?id=${encodeURIComponent(id)}&quality=${q}`);
        }

        for (const candidateUrl of candidates) {
          try {
            const infoRes = await fetchWithTimeout(candidateUrl, {
              headers: {
                'User-Agent': 'Mozilla/5.0',
                'Authorization': runtimeTidalAuth,
                'Referer': `${FRONTEND_URL}/`
              }
            }, 8000);

            if (!infoRes.ok) {
              debugLog.push({ url: candidateUrl, status: infoRes.status });
              continue;
            }

            const parsed = await infoRes.json();
            const extracted = extractStreamInfo(parsed);
            if (extracted) {
              meta = { ...parsed, codec: extracted.codec || parsed?.codec };
              streamInfo = extracted;
              break;
            } else {
              debugLog.push({ url: candidateUrl, status: infoRes.status, error: 'No direct URL or supported manifest' });
            }
          } catch (e) {
            debugLog.push({ url: candidateUrl, error: String(e?.message || e) });
          }
        }
      }
    }

    if (!streamInfo) {
      return res.status(404).json({
        error: 'High quality stream URL not available from upstream',
        id,
        debug: debugLog
      });
    }

    const commonHeaders = {
      'User-Agent': 'Mozilla/5.0',
      'Referer': `${FRONTEND_URL}/`
    };

    // DASH -> सारे सेगमेंट्स एक साथ कंबाइन करें (12x parallel), फिर Range + Content-Length + Bitrate के साथ सर्व करें
    if (streamInfo.type === 'dash' && Array.isArray(streamInfo.segmentUrls) && streamInfo.segmentUrls.length > 0) {
      const downloadPromise = (async () => {
        const combinedBuffer = await downloadAndCombineDashSegments(streamInfo.segmentUrls, commonHeaders, 12);
        const contentLength = combinedBuffer.length;
        const detected = detectRealAudioFormat(
          '',
          streamInfo.segmentUrls[0],
          meta?.codec || meta?.audioQuality,
          meta?.audioQuality
        );
        const effectiveDuration = durationSecQuery > 0 ? durationSecQuery : (streamInfo.mpdDurationSec || 0);
        const realBitrateKbps = calculateRealBitrateKbps(meta, contentLength, effectiveDuration);

        const cacheEntry = {
          buffer: combinedBuffer,
          contentLength,
          mimeType: detected.mimeType,
          format: detected.format,
          audioQuality: meta?.audioQuality || '',
          bitrateKbps: realBitrateKbps
        };

        if (id) setCachedDash(id, cacheEntry);
        return cacheEntry;
      })();

      activeDownloads.set(id, downloadPromise);
      try {
        const entry = await downloadPromise;
        return serveBufferWithRange(req, res, entry);
      } finally {
        activeDownloads.delete(id);
      }
    }

    // Direct Stream (Range passthrough के साथ)
    if (req.headers.range) commonHeaders.Range = req.headers.range;

    const upstreamRes = await fetchWithTimeout(streamInfo.url, { headers: commonHeaders }, 15000);
    if (!upstreamRes.ok && upstreamRes.status !== 206) {
      return res.status(upstreamRes.status).send('Upstream stream error');
    }

    const rawType = upstreamRes.headers.get('content-type');
    const contentLength = Number(upstreamRes.headers.get('content-length') || 0);
    const detected = detectRealAudioFormat(
      rawType,
      streamInfo.url,
      meta?.codec || meta?.audioQuality,
      meta?.audioQuality
    );
    const realBitrateKbps = calculateRealBitrateKbps(meta, contentLength, durationSecQuery);

    res.status(upstreamRes.status);
    res.set('Content-Type', detected.mimeType);
    res.set('X-Audio-Format', detected.format);
    if (meta?.audioQuality) res.set('X-Audio-Quality', String(meta.audioQuality));
    if (realBitrateKbps > 0) res.set('X-Audio-Bitrate-Kbps', String(realBitrateKbps));
    res.set('Accept-Ranges', 'bytes');
    if (contentLength > 0) res.set('Content-Length', String(contentLength));
    if (upstreamRes.headers.get('content-range')) {
      res.set('Content-Range', upstreamRes.headers.get('content-range'));
    }

    Readable.fromWeb(upstreamRes.body).pipe(res);
  } catch (err) {
    console.error('[PLAY] Error:', err?.message || err);
    res.status(500).send('Proxy stream error');
  }
});

app.listen(PORT, () => console.log(`Server running on port ${PORT}`));
