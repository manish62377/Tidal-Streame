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

// Fallback Tidal Search Auth
let runtimeTidalAuth =
  process.env.TIDAL_BEARER_TOKEN ||
  'Bearer eyJraWQiOiJ2OU1GbFhqWSIsImFsZyI6IkVTMjU2In0.eyJ0eXBlIjoibzJfYWNjZXNzIiwic2NvcGUiOiIiLCJnVmVyIjowLCJzVmVyIjowLCJjaWQiOjEzNTU3LCJhdCI6IklOVEVSTkFMIiwiZXhwIjoxNzk3NTI2MDg4LCJpc3MiOiJodHRwczovL2F1dGgudGlkYWwuY29tL3YxIn0.B_W35i9LIKkv_r2htOHkTUc51bB5Stm09ySkidrpY7WnLELcSHLd0TVfO6vXqeu_rnH1BBm-o-E9lu0g6Nw8EQ';

let activeProxyToken = process.env.HIFI_BEARER_TOKEN || null;
let proxyTokenExpiresAt = activeProxyToken ? Date.now() + 55 * 60 * 1000 : 0;

// In-Memory Cache: 100 MB limit (Render 512MB RAM ke liye safe) + 5 Minute TTL
const dashCache = new Map();
const activeDownloads = new Map(); // Duplicate download rokne ke liye (Probe + Play ek hi baar download hoga)
const MAX_CACHE_BYTES = 100 * 1024 * 1024; // 100 MB
const CACHE_TTL_MS = 5 * 60 * 1000;        // 5 Minute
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
    const oldestEntry = dashCache.get(oldestKey);
    currentCacheBytes -= oldestEntry.contentLength;
    dashCache.delete(oldestKey);
  }

  dashCache.set(id, { ...entry, expiresAt: Date.now() + CACHE_TTL_MS });
  currentCacheBytes += entry.contentLength;
}

// Regular background cleanup har 60 second mein taaki RAM hamesha free rahe
setInterval(cleanupExpiredCache, 60 * 1000).unref();

function parseJwtExpiryMs(authHeaderOrToken) {
  try {
    const raw = String(authHeaderOrToken || '').replace(/^Bearer\s+/i, '').trim();
    const parts = raw.split('.');
    if (parts.length !== 3) return 0;
    const payload = JSON.parse(Buffer.from(parts[1], 'base64url').toString('utf8'));
    return payload?.exp ? Number(payload.exp) * 1000 : 0;
  } catch {
    return 0;
  }
}

async function getAutoToken(forceRefresh = false) {
  const now = Date.now();
  if (!forceRefresh && activeProxyToken && now < proxyTokenExpiresAt - 60000) {
    return activeProxyToken;
  }
  try {
    const tokenRes = await fetch(`${PROXY_HOST}/token`, {
      headers: { 'User-Agent': 'Mozilla/5.0', 'Referer': `${FRONTEND_URL}/` }
    });
    if (!tokenRes.ok) return null;
    const tokenData = await tokenRes.json();
    const fetchedToken =
      tokenData?.access_token || tokenData?.token || tokenData?.data?.token || tokenData?.data?.access_token || null;
    if (fetchedToken) {
      activeProxyToken = String(fetchedToken).replace(/^Bearer\s+/i, '').trim();
      const jwtExp = parseJwtExpiryMs(activeProxyToken);
      proxyTokenExpiresAt = jwtExp > now ? jwtExp : now + 55 * 60 * 1000;
      return activeProxyToken;
    }
  } catch (err) {
    console.error('[TOKEN] Fetch error:', err?.message || err);
  }
  return null;
}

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
  if (apiBitrate > 0) return Math.round(apiBitrate > 10000 ? apiBitrate / 1000 : apiBitrate);
  if (contentLengthBytes > 0 && durationSec > 0) {
    return Math.round((contentLengthBytes * 8) / (durationSec * 1000));
  }
  return 0;
}

function buildCoverUrl(coverId) {
  if (!coverId || typeof coverId !== 'string') return undefined;
  return `https://resources.tidal.com/images/${coverId.replace(/-/g, '/')}/640x640.jpg`;
}

function parseMpdDurationSec(xml) {
  const match = xml.match(/mediaPresentationDuration="PT(?:(\d+)H)?(?:(\d+)M)?(?:([\d.]+)S)?"/i);
  if (!match) return 0;
  return Number(match[1] || 0) * 3600 + Number(match[2] || 0) * 60 + Number(match[3] || 0);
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

  const segmentUrls = [initMatch[1]];
  for (let i = 0; i < totalSegments; i++) {
    segmentUrls.push(mediaMatch[1].replace(/\$Number\$/g, String(startNumber + i)));
  }

  return {
    type: 'dash',
    segmentUrls,
    codec: codecMatch ? codecMatch[1] : '',
    mpdDurationSec: parseMpdDurationSec(cleanXml)
  };
}

// High-speed Parallel Downloader (12 segments ek sath, non-blocking async I/O)
async function downloadAndCombineDashSegments(segmentUrls, headers, concurrency = 12) {
  const results = new Array(segmentUrls.length);
  for (let i = 0; i < segmentUrls.length; i += concurrency) {
    const batch = segmentUrls.slice(i, i + concurrency);
    await Promise.all(
      batch.map(async (segUrl, idx) => {
        const segRes = await fetch(segUrl, { headers });
        if (!segRes.ok) throw new Error(`Segment ${i + idx} failed: ${segRes.status}`);
        results[i + idx] = Buffer.from(await segRes.arrayBuffer());
      })
    );
  }
  return Buffer.concat(results);
}

// Instant One-Click Range Seeking Helper (206 Partial Content)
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
  if (direct && /^https?:\/\//i.test(direct)) return { type: 'direct', url: direct, codec: parsed?.codec || '' };

  if (parsed?.manifest && typeof parsed.manifest === 'string') {
    const rawManifest = parsed.manifest.trim();
    if (/^https?:\/\//i.test(rawManifest)) return { type: 'direct', url: rawManifest, codec: parsed?.codec || '' };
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
        if (dashInfo) return { ...dashInfo, codec: dashInfo.codec || parsed?.codec || '' };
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
    autoTokenReady: Boolean(activeProxyToken),
    cachedTracks: dashCache.size,
    cacheUsedMB: Number((currentCacheBytes / (1024 * 1024)).toFixed(2)),
    cacheLimitMB: 100,
    cacheTTLMin: 5,
    fallbackTokenValidUntil: fallbackExp ? new Date(fallbackExp).toISOString() : null
  });
});

app.get('/search', async (req, res) => {
  const q = String(req.query.q || '').trim();
  const countryCode = String(req.query.countryCode || 'US').trim() || 'US';
  if (!q) return res.json([]);

  const tidalUrl = `${TIDAL_API}/search/tracks?query=${encodeURIComponent(q)}&limit=25&offset=0&countryCode=${encodeURIComponent(countryCode)}`;
  const trySearch = async (authHeader) => {
    const r = await fetch(tidalUrl, {
      headers: { 'User-Agent': 'Mozilla/5.0', 'Authorization': authHeader, 'Referer': `${FRONTEND_URL}/` }
    });
    if (!r.ok) return { ok: false, status: r.status };
    const list = extractTrackList(await r.json());
    return list.length > 0 ? { ok: true, results: list.slice(0, 25).map(formatTrackItem) } : { ok: false, status: r.status };
  };

  try {
    let token = await getAutoToken(false);
    if (token) {
      let a = await trySearch(`Bearer ${token}`);
      if (a.ok) return res.json(a.results);
      if (a.status === 401) {
        token = await getAutoToken(true);
        if (token) {
          a = await trySearch(`Bearer ${token}`);
          if (a.ok) return res.json(a.results);
        }
      }
    }
    if (runtimeTidalAuth) {
      const a = await trySearch(runtimeTidalAuth);
      if (a.ok) return res.json(a.results);
    }
    return res.json([]);
  } catch (err) {
    return res.json([]);
  }
});

// Stream Endpoint with In-Flight Deduplication + High-Speed 12x Parallel Combining
app.get('/play/:id', async (req, res) => {
  const id = String(req.params.id || '').trim();
  const targetUrl = String(req.query.url || '').trim();
  const durationSecQuery = Number(req.query.durationSec || 0);

  try {
    // 1. Agar pehle se cache mein hai -> instant seek
    if (id && !targetUrl) {
      const cached = getCachedDash(id);
      if (cached) return serveBufferWithRange(req, res, cached);
    }

    // 2. Agar yehi gaana abhi download/combine ho raha hai -> usi promise ka wait karo
    if (id && !targetUrl && activeDownloads.has(id)) {
      const entry = await activeDownloads.get(id);
      return serveBufferWithRange(req, res, entry);
    }

    let streamInfo = targetUrl ? { type: 'direct', url: targetUrl, codec: '' } : null;
    let meta = {};

    if (!streamInfo && id) {
      const qualities = ['LOSSLESS', 'HI_RES_LOSSLESS'];
      let proxyToken = await getAutoToken(false);

      for (const q of qualities) {
        if (!proxyToken) break;
        const mUrl = `${PROXY_HOST}/manifests?id=${encodeURIComponent(id)}&quality=${q}`;
        try {
          let mRes = await fetch(mUrl, {
            headers: { 'User-Agent': 'Mozilla/5.0', 'Authorization': `Bearer ${proxyToken}`, 'Referer': `${FRONTEND_URL}/` }
          });
          if (mRes.status === 401) {
            proxyToken = await getAutoToken(true);
            if (proxyToken) {
              mRes = await fetch(mUrl, {
                headers: { 'User-Agent': 'Mozilla/5.0', 'Authorization': `Bearer ${proxyToken}`, 'Referer': `${FRONTEND_URL}/` }
              });
            }
          }
          if (!mRes.ok) continue;

          const mJson = await mRes.json();
          const mpdUri = mJson?.data?.attributes?.uri;
          if (mpdUri && /^https?:\/\//i.test(mpdUri)) {
            const mpdRes = await fetch(mpdUri, { headers: { 'User-Agent': 'Mozilla/5.0' } });
            if (!mpdRes.ok) continue;
            const dashInfo = parseDashMpd(await mpdRes.text());
            if (dashInfo && dashInfo.segmentUrls.length > 0) {
              meta = { audioQuality: q, codec: dashInfo.codec };
              streamInfo = dashInfo;
              break;
            }
          }
        } catch (_) {}
      }

      if (!streamInfo) {
        for (const q of qualities) {
          for (const u of [
            `${TIDAL_API}/tracks/${encodeURIComponent(id)}/playbackinfopostpaywall?audioquality=${q}&playbackmode=STREAM&assetpresentation=FULL`,
            `${FRONTEND_URL}/track/?id=${encodeURIComponent(id)}&quality=${q}`
          ]) {
            try {
              const infoRes = await fetch(u, {
                headers: { 'User-Agent': 'Mozilla/5.0', 'Authorization': runtimeTidalAuth, 'Referer': `${FRONTEND_URL}/` }
              });
              if (!infoRes.ok) continue;
              const parsed = await infoRes.json();
              const extracted = extractStreamInfo(parsed);
              if (extracted) {
                meta = { ...parsed, codec: extracted.codec || parsed?.codec };
                streamInfo = extracted;
                break;
              }
            } catch (_) {}
          }
          if (streamInfo) break;
        }
      }
    }

    if (!streamInfo) return res.status(404).json({ error: 'Stream not available', id });

    const commonHeaders = { 'User-Agent': 'Mozilla/5.0', 'Referer': `${FRONTEND_URL}/` };

    if (streamInfo.type === 'dash' && streamInfo.segmentUrls.length > 0) {
      const downloadPromise = (async () => {
        const combinedBuffer = await downloadAndCombineDashSegments(streamInfo.segmentUrls, commonHeaders, 12);
        const contentLength = combinedBuffer.length;
        const detected = detectRealAudioFormat('', streamInfo.segmentUrls[0], meta?.codec || meta?.audioQuality, meta?.audioQuality);
        const effectiveDuration = durationSecQuery > 0 ? durationSecQuery : (streamInfo.mpdDurationSec || 0);
        const realBitrateKbps = calculateRealBitrateKbps(meta, contentLength, effectiveDuration);

        const entry = {
          buffer: combinedBuffer,
          contentLength,
          mimeType: detected.mimeType,
          format: detected.format,
          audioQuality: meta?.audioQuality || '',
          bitrateKbps: realBitrateKbps
        };
        if (id) setCachedDash(id, entry);
        return entry;
      })();

      activeDownloads.set(id, downloadPromise);
      try {
        const entry = await downloadPromise;
        return serveBufferWithRange(req, res, entry);
      } finally {
        activeDownloads.delete(id);
      }
    }

    if (req.headers.range) commonHeaders.Range = req.headers.range;
    const upstreamRes = await fetch(streamInfo.url, { headers: commonHeaders });
    if (!upstreamRes.ok && upstreamRes.status !== 206) return res.status(upstreamRes.status).send('Upstream error');

    const contentLength = Number(upstreamRes.headers.get('content-length') || 0);
    const detected = detectRealAudioFormat(upstreamRes.headers.get('content-type'), streamInfo.url, meta?.codec, meta?.audioQuality);
    const realBitrateKbps = calculateRealBitrateKbps(meta, contentLength, durationSecQuery);

    res.status(upstreamRes.status);
    res.set('Content-Type', detected.mimeType);
    res.set('X-Audio-Format', detected.format);
    if (meta?.audioQuality) res.set('X-Audio-Quality', String(meta.audioQuality));
    if (realBitrateKbps > 0) res.set('X-Audio-Bitrate-Kbps', String(realBitrateKbps));
    res.set('Accept-Ranges', 'bytes');
    if (contentLength > 0) res.set('Content-Length', String(contentLength));
    if (upstreamRes.headers.get('content-range')) res.set('Content-Range', upstreamRes.headers.get('content-range'));

    Readable.fromWeb(upstreamRes.body).pipe(res);
  } catch (err) {
    console.error('[PLAY] Error:', err?.message || err);
    res.status(500).send('Proxy stream error');
  }
});

app.listen(PORT, () => console.log(`Server running on port ${PORT}`));
