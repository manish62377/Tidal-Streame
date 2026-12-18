const express = require('express');
const cors = require('cors');
const { Readable } = require('stream');
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');

const app = express();
const PORT = process.env.PORT || 3000;
const FRONTEND_URL = 'https://tidal.odskyler.com';
const TIDAL_API = 'https://api.tidal.com/v1';
const PROXY_HOST = 'https://hifi.odskyler.com';

const TIDAL_JWT_SOURCE_URL = process.env.TIDAL_JWT_SOURCE_URL || '';

const AUTO_SEARCH_INTERVAL_MS = 2 * 60 * 60 * 1000; // 2 hours
const AUTO_SEARCH_QUERY = 'Barsaat Banjaare Roni';

let FFMPEG_PATH = 'ffmpeg';
try {
  FFMPEG_PATH = require('ffmpeg-static') || 'ffmpeg';
} catch (_) {
  FFMPEG_PATH = 'ffmpeg';
}

const HARDCODED_TIDAL_JWT =
  'Bearer eyJraWQiOiJ2OU1GbFhqWSIsImFsZyI6IkVTMjU2In0.eyJ0eXBlIjoibzJfYWNjZXNzIiwic2NvcGUiOiIiLCJnVmVyIjowLCJzVmVyIjowLCJjaWQiOjEzNTU3LCJhdCI6IklOVEVSTkFMIiwiZXhwIjoxNzk3NTQxNzAxLCJpc3MiOiJodHRwczovL2F1dGgudGlkYWwuY29tL3YxIn0.iICubnNJAqQ3b1RUoQcq21mIeGpIE13dBW1A4JnSxnbx07KXh4gDzp0ZKxsrhk934VByzkR5PsaXMg3BoqNyvA';

app.use(cors());
app.use(express.json());

// ---------------- TOKEN HELPERS ----------------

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

function parseJwtExpiryMs(authHeaderOrToken) {
  const payload = decodeJwtPayload(authHeaderOrToken);
  return payload?.exp ? Number(payload.exp) * 1000 : 0;
}

function validateTidalJwt(token) {
  const raw = String(token || '').replace(/^Bearer\s+/i, '').trim();
  if (!raw) return { valid: false, reason: 'Empty token' };
  const parts = raw.split('.');
  if (parts.length !== 3) return { valid: false, reason: 'Not a JWT format' };
  const payload = decodeJwtPayload(raw);
  if (!payload) return { valid: false, reason: 'Invalid JWT payload' };
  const now = Date.now();
  const expMs = payload.exp ? Number(payload.exp) * 1000 : 0;
  if (expMs > 0 && expMs <= now + 60 * 1000) {
    return { valid: false, reason: 'JWT token expired or expiring within 1m' };
  }
  return { valid: true, token: raw, expMs: expMs > now ? expMs : now + 50 * 60 * 1000 };
}

function pickBestTidalJwt() {
  const envToken = process.env.TIDAL_BEARER_TOKEN || '';
  const envCheck = validateTidalJwt(envToken);
  const hardCheck = validateTidalJwt(HARDCODED_TIDAL_JWT);

  if (envCheck.valid && hardCheck.valid) {
    return envCheck.expMs >= hardCheck.expMs ? `Bearer ${envCheck.token}` : `Bearer ${hardCheck.token}`;
  }
  if (envCheck.valid) return `Bearer ${envCheck.token}`;
  if (hardCheck.valid) return `Bearer ${hardCheck.token}`;
  return envToken || HARDCODED_TIDAL_JWT;
}

let runtimeTidalAuth = pickBestTidalJwt();
let pendingTidalJwtPromise = null;
let lastAutoSearchAt = null;
let lastAutoSearchStatus = 'pending';

async function getTidalSearchJwt(forceRefresh = false) {
  if (!forceRefresh) {
    const check = validateTidalJwt(runtimeTidalAuth);
    if (check.valid) return `Bearer ${check.token}`;
  }

  if (!TIDAL_JWT_SOURCE_URL) {
    const best = pickBestTidalJwt();
    const check = validateTidalJwt(best);
    if (check.valid) {
      runtimeTidalAuth = `Bearer ${check.token}`;
      return runtimeTidalAuth;
    }
    return null;
  }

  if (pendingTidalJwtPromise) return pendingTidalJwtPromise;

  pendingTidalJwtPromise = (async () => {
    try {
      const res = await fetchWithTimeout(TIDAL_JWT_SOURCE_URL, {
        headers: { 'User-Agent': 'Mozilla/5.0', 'Referer': `${FRONTEND_URL}/` }
      }, 10000);
      if (!res.ok) return null;

      const text = await res.text();
      const match = text.match(/eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/);
      if (match) {
        const check = validateTidalJwt(match[0]);
        if (check.valid) {
          runtimeTidalAuth = `Bearer ${check.token}`;
          console.log(`[TIDAL-JWT] Auto-refreshed. Valid until: ${new Date(check.expMs).toISOString()}`);
          return runtimeTidalAuth;
        }
      }
    } catch (err) {
      console.error('[TIDAL-JWT] Auto-fetch error:', err?.message || err);
    } finally {
      pendingTidalJwtPromise = null;
    }
    return null;
  })();

  return pendingTidalJwtPromise;
}

async function autoSearchAndRefreshToken() {
  lastAutoSearchAt = new Date().toISOString();
  try {
    if (TIDAL_JWT_SOURCE_URL) {
      await getTidalSearchJwt(true);
    }

    const authHeader = await getTidalSearchJwt(false);
    const tidalUrl = `${TIDAL_API}/search/tracks?query=${encodeURIComponent(AUTO_SEARCH_QUERY)}&limit=5&offset=0&countryCode=US`;

    const res = await fetchWithTimeout(tidalUrl, {
      headers: {
        'User-Agent': 'Mozilla/5.0',
        ...(authHeader ? { 'Authorization': authHeader } : {}),
        'Referer': `${FRONTEND_URL}/`
      }
    }, 10000);

    const respAuthHeader = res.headers.get('authorization') || res.headers.get('x-tidal-token') || '';
    const bodyText = await res.text();
    const jwtMatch = (respAuthHeader + ' ' + bodyText).match(/eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/);

    if (jwtMatch) {
      const check = validateTidalJwt(jwtMatch[0]);
      if (check.valid) {
        runtimeTidalAuth = `Bearer ${check.token}`;
        console.log(`[AUTO-SEARCH] Token extracted via "${AUTO_SEARCH_QUERY}". Valid until: ${new Date(check.expMs).toISOString()}`);
      }
    }

    if (res.ok) {
      lastAutoSearchStatus = 'ok';
      console.log(`[AUTO-SEARCH] "${AUTO_SEARCH_QUERY}" search ok (HTTP ${res.status})`);
    } else {
      lastAutoSearchStatus = `http_${res.status}`;
      console.warn(`[AUTO-SEARCH] "${AUTO_SEARCH_QUERY}" returned HTTP ${res.status}`);
    }
  } catch (err) {
    lastAutoSearchStatus = `error: ${err?.message || err}`;
    console.error('[AUTO-SEARCH] Error:', err?.message || err);
  }
}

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
      }, 10000);

      if (!tokenRes.ok) {
        console.warn(`[PROXY-TOKEN] Upstream returned HTTP ${tokenRes.status}`);
        return activeProxyToken || null;
      }

      const data = await tokenRes.json();
      const token = String(data?.access_token || '').trim();
      const expiresInSec = Number(data?.expires_in || 600);

      if (!token || token.length < 16) return activeProxyToken || null;

      activeProxyToken = token;
      proxyTokenExpiresAt = Date.now() + Math.max(expiresInSec - 60, 60) * 1000;
      console.log(`[PROXY-TOKEN] Refreshed for /manifests. Valid until: ${new Date(proxyTokenExpiresAt).toISOString()}`);
      return activeProxyToken;
    } catch (err) {
      console.error('[PROXY-TOKEN] Auto-fetch error:', err?.message || err);
    } finally {
      pendingProxyTokenPromise = null;
    }
    return activeProxyToken || null;
  })();

  return pendingProxyTokenPromise;
}

// ---------------- CACHE & UTILS ----------------

const dashCache = new Map();
const activeDownloads = new Map();
const MAX_CACHE_BYTES = 150 * 1024 * 1024; // Increased to 150 MB to fit larger FLAC files
const CACHE_TTL_MS = 5 * 60 * 1000; // 5 minutes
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

async function fetchWithTimeout(url, options = {}, timeoutMs = 15000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timer);
  }
}

getProxyToken(true);
setInterval(() => getProxyToken(false), 8 * 60 * 1000).unref();
autoSearchAndRefreshToken();
setInterval(() => autoSearchAndRefreshToken(), AUTO_SEARCH_INTERVAL_MS).unref();

if (TIDAL_JWT_SOURCE_URL) {
  getTidalSearchJwt(true);
  setInterval(() => getTidalSearchJwt(false), 20 * 60 * 1000).unref();
}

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

function buildCoverUrl(coverId) {
  if (!coverId || typeof coverId !== 'string') return undefined;
  return `https://resources.tidal.com/images/${coverId.replace(/-/g, '/')}/640x640.jpg`;
}

function parseMpdDurationSec(xml) {
  const match = xml.match(/mediaPresentationDuration="PT(?:(\d+)H)?(?:(\d+)M)?(?:([\d.]+)S)?"/i);
  if (!match) return 0;
  return Number(match[1] || 0) * 3600 + Number(match[2] || 0) * 60 + Number(match[3] || 0);
}

// FIXED: Scans ALL <Representation> blocks and prioritizes FLAC (highest bandwidth) over AAC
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
    const replaceVars = (url) =>
      url.replace(/\$RepresentationID\$/g, repId);

    const segmentUrls = [replaceVars(initMatch[1])];
    for (let i = 0; i < totalSegments; i++) {
      segmentUrls.push(
        replaceVars(mediaMatch[1]).replace(/\$Number\$/g, String(startNumber + i))
      );
    }

    const codec = codecMatch ? codecMatch[1] : '';
    const bandwidth = bwMatch ? parseInt(bwMatch[1], 10) : 0;

    candidates.push({
      type: 'dash',
      segmentUrls,
      codec,
      bandwidth,
      isFlac: isFlacCodec(codec),
      mpdDurationSec
    });
  }

  // Fallback for single-template MPDs without <Representation> wrappers
  if (candidates.length === 0) {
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
    const codec = codecMatch ? codecMatch[1] : '';
    return {
      type: 'dash',
      segmentUrls,
      codec,
      isFlac: isFlacCodec(codec),
      bandwidth: 0,
      mpdDurationSec
    };
  }

  // Sort: FLAC strictly first, then highest bandwidth first
  candidates.sort((a, b) => {
    if (a.isFlac !== b.isFlac) return a.isFlac ? -1 : 1;
    return b.bandwidth - a.bandwidth;
  });

  const best = candidates[0];
  console.log(`[MPD] Found ${candidates.length} stream(s). Selected codec="${best.codec}" bandwidth=${best.bandwidth}`);
  return best;
}

function runFfmpeg(args) {
  return new Promise((resolve, reject) => {
    const proc = spawn(FFMPEG_PATH, args, { stdio: ['ignore', 'ignore', 'pipe'] });
    let stderr = '';
    proc.stderr.on('data', (chunk) => {
      stderr += chunk.toString();
    });
    proc.on('error', (err) => reject(err));
    proc.on('close', (code) => {
      if (code === 0) resolve();
      else reject(new Error(`ffmpeg exited ${code}: ${stderr.slice(-250)}`));
    });
  });
}

// FIXED: Preserves true FLAC lossless audio in a .flac container without downgrading to AAC
async function remuxToSeekableAudio(inputBuffer, codec) {
  const flac = isFlacCodec(codec);
  const tmpDir = os.tmpdir();
  const stamp = `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
  const inPath = path.join(tmpDir, `tidal_in_${stamp}.mp4`);
  const outExt = flac ? 'flac' : 'm4a';
  const outPath = path.join(tmpDir, `tidal_out_${stamp}.${outExt}`);

  try {
    await fs.promises.writeFile(inPath, inputBuffer);

    if (flac) {
      // Try pure FLAC copy into seekable .flac container (0 quality loss)
      try {
        await runFfmpeg(['-y', '-i', inPath, '-vn', '-c:a', 'copy', outPath]);
        const outBuffer = await fs.promises.readFile(outPath);
        if (outBuffer.length > 0) {
          return { buffer: outBuffer, format: 'FLAC', mimeType: 'audio/flac', ext: 'flac' };
        }
      } catch (flacCopyErr) {
        console.warn('[REMUX] FLAC copy failed, trying re-mux to FLAC:', flacCopyErr?.message || flacCopyErr);
        await runFfmpeg(['-y', '-i', inPath, '-vn', '-c:a', 'flac', outPath]);
        const outBuffer = await fs.promises.readFile(outPath);
        if (outBuffer.length > 0) {
          return { buffer: outBuffer, format: 'FLAC', mimeType: 'audio/flac', ext: 'flac' };
        }
      }
    }

    // Fallback / non-FLAC: seekable M4A (+faststart)
    try {
      await runFfmpeg(['-y', '-i', inPath, '-vn', '-c:a', 'copy', '-movflags', '+faststart', outPath]);
    } catch (copyErr) {
      console.warn('[REMUX] Copy to M4A failed, transcoding to AAC 320k:', copyErr?.message || copyErr);
      await runFfmpeg(['-y', '-i', inPath, '-vn', '-c:a', 'aac', '-b:a', '320k', '-movflags', '+faststart', outPath]);
    }

    const outBuffer = await fs.promises.readFile(outPath);
    return {
      buffer: outBuffer.length > 0 ? outBuffer : inputBuffer,
      format: 'M4A',
      mimeType: 'audio/mp4',
      ext: 'm4a'
    };
  } catch (err) {
    console.warn('[REMUX] FFmpeg fallback (serving raw buffer):', err?.message || err);
    return {
      buffer: inputBuffer,
      format: flac ? 'FLAC' : 'M4A',
      mimeType: flac ? 'audio/flac' : 'audio/mp4',
      ext: flac ? 'flac' : 'm4a'
    };
  } finally {
    fs.promises.unlink(inPath).catch(() => {});
    fs.promises.unlink(outPath).catch(() => {});
  }
}

async function downloadAndCombineDashSegments(segmentUrls, headers, concurrency = 20) {
  const results = new Array(segmentUrls.length);
  for (let i = 0; i < segmentUrls.length; i += concurrency) {
    const batch = segmentUrls.slice(i, i + concurrency);
    await Promise.all(
      batch.map(async (segUrl, idx) => {
        const segRes = await fetchWithTimeout(segUrl, { headers }, 20000);
        if (!segRes.ok) throw new Error(`Segment ${i + idx} failed with status ${segRes.status}`);
        results[i + idx] = Buffer.from(await segRes.arrayBuffer());
      })
    );
  }
  return Buffer.concat(results);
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
  res.set('X-Stream-Mode', `DASH-Remuxed-${format || 'M4A'}-Seekable-5m-Cache`);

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
    format: item.audioQuality === 'LOSSLESS' || item.audioQuality === 'HI_RES_LOSSLESS' ? 'FLAC' : 'M4A',
    mimeType: item.audioQuality === 'LOSSLESS' || item.audioQuality === 'HI_RES_LOSSLESS' ? 'audio/flac' : 'audio/mp4',
    bitrateKbps
  };
}

// ---------------- ROUTES ----------------

app.get('/', (req, res) => {
  cleanupExpiredCache();
  const tidalJwtExp = parseJwtExpiryMs(runtimeTidalAuth);
  res.json({
    status: 'ok',
    service: 'tidal-dash-bridge',
    outputFormat: 'FLAC (fallback M4A)',
    autoSearchQuery: AUTO_SEARCH_QUERY,
    autoSearchIntervalHours: 2,
    lastAutoSearchAt,
    lastAutoSearchStatus,
    proxyManifestTokenReady: Boolean(activeProxyToken),
    proxyManifestTokenValidUntil: proxyTokenExpiresAt ? new Date(proxyTokenExpiresAt).toISOString() : null,
    tidalSearchJwtValidUntil: tidalJwtExp ? new Date(tidalJwtExp).toISOString() : null,
    tidalJwtAutoFetchEnabled: Boolean(TIDAL_JWT_SOURCE_URL),
    cachedTracks: dashCache.size,
    cacheUsedMB: Number((currentCacheBytes / (1024 * 1024)).toFixed(2)),
    cacheLimitMB: 150,
    cacheTTLMin: 5
  });
});

app.post('/admin/set-token', (req, res) => {
  const secret = process.env.ADMIN_SECRET;
  if (secret && req.headers['x-admin-secret'] !== secret) {
    return res.status(403).json({ error: 'Invalid admin secret' });
  }
  const incoming = String(req.body?.token || req.body?.authorization || '').trim();
  const check = validateTidalJwt(incoming);
  if (!check.valid) {
    return res.status(400).json({ error: `Invalid JWT token: ${check.reason}` });
  }
  runtimeTidalAuth = `Bearer ${check.token}`;
  return res.json({ ok: true, validUntil: new Date(check.expMs).toISOString() });
});

app.get('/search', async (req, res) => {
  const q = String(req.query.q || '').trim();
  const countryCode = String(req.query.countryCode || 'US').trim() || 'US';
  const debug = req.query.debug === '1';
  if (!q) return res.json(debug ? { error: 'Query missing' } : []);

  const authHeader = await getTidalSearchJwt(false);
  if (!authHeader) {
    const errObj = { error: 'Tidal search JWT expired/invalid' };
    console.error('[SEARCH]', errObj);
    return res.status(401).json(debug ? errObj : []);
  }

  const tidalUrl = `${TIDAL_API}/search/tracks?query=${encodeURIComponent(q)}&limit=25&offset=0&countryCode=${encodeURIComponent(countryCode)}`;
  try {
    let response = await fetchWithTimeout(tidalUrl, {
      headers: { 'User-Agent': 'Mozilla/5.0', 'Authorization': authHeader, 'Referer': `${FRONTEND_URL}/` }
    }, 10000);

    if (response.status === 401 && TIDAL_JWT_SOURCE_URL) {
      const refreshed = await getTidalSearchJwt(true);
      if (refreshed) {
        response = await fetchWithTimeout(tidalUrl, {
          headers: { 'User-Agent': 'Mozilla/5.0', 'Authorization': refreshed, 'Referer': `${FRONTEND_URL}/` }
        }, 10000);
      }
    }

    if (!response.ok) {
      const errText = await response.text();
      console.error(`[SEARCH] HTTP ${response.status}:`, errText.slice(0, 200));
      return res.json(debug ? { query: q, status: response.status, error: errText.slice(0, 200) } : []);
    }

    const data = await response.json();
    const list = extractTrackList(data).slice(0, 25).map(formatTrackItem);
    return res.json(debug ? { source: 'tidal-jwt', count: list.length, sample: list[0] } : list);
  } catch (err) {
    console.error('[SEARCH] Exception:', err?.message || err);
    return res.json(debug ? { query: q, error: String(err?.message || err) } : []);
  }
});

// Stream Endpoint (Prioritizes LOSSLESS FLAC, falls back to M4A/AAC)
app.get('/play/:id', async (req, res) => {
  const id = String(req.params.id || '').trim();
  const targetUrl = String(req.query.url || '').trim();
  const durationSecQuery = Number(req.query.durationSec || 0);
  const debugLog = [];

  try {
    if (id && !targetUrl) {
      const cached = getCachedDash(id);
      if (cached) return serveBufferWithRange(req, res, cached, id);
    }
    if (id && !targetUrl && activeDownloads.has(id)) {
      return serveBufferWithRange(req, res, await activeDownloads.get(id), id);
    }

    let streamInfo = targetUrl ? { type: 'direct', url: targetUrl, codec: '' } : null;
    let meta = {};

    if (!streamInfo && id) {
      // Step 1: hifi.odskyler.com/manifests (LOSSLESS -> HI_RES_LOSSLESS -> HI_RES)
      let proxyToken = await getProxyToken(false);
      for (const q of ['LOSSLESS', 'HI_RES_LOSSLESS', 'HI_RES']) {
        if (!proxyToken) break;
        const proxyManifestUrl = `${PROXY_HOST}/manifests?id=${encodeURIComponent(id)}&quality=${q}`;
        try {
          let mRes = await fetchWithTimeout(proxyManifestUrl, {
            headers: {
              'User-Agent': 'Mozilla/5.0',
              'Authorization': `Bearer ${proxyToken}`,
              'Referer': `${FRONTEND_URL}/`
            }
          }, 12000);

          if (mRes.status === 401) {
            proxyToken = await getProxyToken(true);
            if (proxyToken) {
              mRes = await fetchWithTimeout(proxyManifestUrl, {
                headers: {
                  'User-Agent': 'Mozilla/5.0',
                  'Authorization': `Bearer ${proxyToken}`,
                  'Referer': `${FRONTEND_URL}/`
                }
              }, 12000);
            }
          }

          if (!mRes.ok) {
            const errBody = await mRes.text().catch(() => '');
            debugLog.push({ url: proxyManifestUrl, status: mRes.status, error: errBody.slice(0, 150) });
            continue;
          }

          const manifestJson = await mRes.json();
          const mpdUri = manifestJson?.data?.attributes?.uri;
          const formats = manifestJson?.data?.attributes?.formats;
          if (mpdUri && /^https?:\/\//i.test(mpdUri)) {
            const mpdRes = await fetchWithTimeout(mpdUri, { headers: { 'User-Agent': 'Mozilla/5.0' } }, 12000);
            if (!mpdRes.ok) {
              debugLog.push({ url: mpdUri, status: mpdRes.status, error: 'MPD download failed' });
              continue;
            }
            const dashInfo = parseDashMpd(await mpdRes.text());
            if (dashInfo && dashInfo.segmentUrls.length > 0) {
              meta = {
                audioQuality: q,
                codec: dashInfo.codec || (Array.isArray(formats) ? formats[0] : '')
              };
              streamInfo = dashInfo;
              break;
            }
          }
        } catch (e) {
          debugLog.push({ url: proxyManifestUrl, error: String(e?.message || e) });
        }
      }

      // Step 2: Fallback -> api.tidal.com
      if (!streamInfo) {
        const authHeader = await getTidalSearchJwt(false);
        for (const q of ['LOSSLESS', 'HI_RES_LOSSLESS', 'HIGH']) {
          const candidateUrl = `${TIDAL_API}/tracks/${encodeURIComponent(id)}/playbackinfopostpaywall?audioquality=${q}&playbackmode=STREAM&assetpresentation=FULL`;
          try {
            const infoRes = await fetchWithTimeout(candidateUrl, {
              headers: {
                'User-Agent': 'Mozilla/5.0',
                'Authorization': authHeader || runtimeTidalAuth,
                'Referer': `${FRONTEND_URL}/`
              }
            }, 12000);

            if (!infoRes.ok) {
              const errBody = await infoRes.text().catch(() => '');
              debugLog.push({ url: candidateUrl, status: infoRes.status, error: errBody.slice(0, 150) });
              continue;
            }

            const parsed = await infoRes.json();
            const extracted = extractStreamInfo(parsed);
            if (extracted) {
              meta = { ...parsed, audioQuality: q, codec: extracted.codec || parsed?.codec };
              streamInfo = extracted;
              break;
            }
          } catch (e) {
            debugLog.push({ url: candidateUrl, error: String(e?.message || e) });
          }
        }
      }
    }

    if (!streamInfo) {
      return res.status(404).json({ error: 'High quality stream URL not available from upstream', id, debug: debugLog });
    }

    const commonHeaders = {
      'User-Agent': 'Mozilla/5.0',
      'Referer': `${FRONTEND_URL}/`,
      'Connection': 'keep-alive'
    };

    if (streamInfo.type === 'dash' && Array.isArray(streamInfo.segmentUrls) && streamInfo.segmentUrls.length > 0) {
      const downloadPromise = (async () => {
        const rawCombinedBuffer = await downloadAndCombineDashSegments(streamInfo.segmentUrls, commonHeaders, 20);
        const remuxed = await remuxToSeekableAudio(rawCombinedBuffer, streamInfo.codec || meta.codec);
        const contentLength = remuxed.buffer.length;
        const effectiveDuration = durationSecQuery > 0 ? durationSecQuery : (streamInfo.mpdDurationSec || 0);
        const cacheEntry = {
          buffer: remuxed.buffer,
          contentLength,
          mimeType: remuxed.mimeType,
          format: remuxed.format,
          ext: remuxed.ext,
          audioQuality: meta?.audioQuality || '',
          bitrateKbps: calculateRealBitrateKbps(meta, contentLength, effectiveDuration)
        };
        if (id) setCachedDash(id, cacheEntry);
        return cacheEntry;
      })();

      activeDownloads.set(id, downloadPromise);
      try {
        return serveBufferWithRange(req, res, await downloadPromise, id);
      } finally {
        activeDownloads.delete(id);
      }
    }

    if (req.headers.range) commonHeaders.Range = req.headers.range;
    const upstreamRes = await fetchWithTimeout(streamInfo.url, { headers: commonHeaders }, 45000);
    if (!upstreamRes.ok && upstreamRes.status !== 206) {
      return res.status(upstreamRes.status).send('Upstream stream error');
    }

    const flac = isFlacCodec(streamInfo.codec || meta.codec);
    const contentLength = Number(upstreamRes.headers.get('content-length') || 0);
    const realBitrateKbps = calculateRealBitrateKbps(meta, contentLength, durationSecQuery);
    const safeId = String(id || 'track').replace(/[^a-zA-Z0-9_-]/g, '');

    res.status(upstreamRes.status);
    res.set('Content-Type', flac ? 'audio/flac' : 'audio/mp4');
    res.set('Content-Disposition', `inline; filename="${safeId}.${flac ? 'flac' : 'm4a'}"`);
    res.set('Connection', 'keep-alive');
    res.set('X-Audio-Format', flac ? 'FLAC' : 'M4A');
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
