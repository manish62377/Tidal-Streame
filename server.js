const express = require('express');
const cors = require('cors');
const { Readable } = require('stream');
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const ytSearch = require('yt-search'); // npm install yt-search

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

// ---------------- SEARCH & METADATA CLEANING ----------------

const BLOCKED_KEYWORDS = [
  'cover', 'remix', 'slowed', 'reverb', 'karaoke',
  'instrumental', 'lofi', 'lo-fi', '8d audio', 'live at',
  'acoustic', 'unplugged', 'mashup', 'nightcore', 'sped up', 'chipmunk'
];

const LABEL_CHANNELS = /(t-series|sony music|zee music|yrf|yash raj|tips|saregama|speed records|universal music|warner music|vevo|topic|lyrics|music india|official)/i;

// Track ID -> Metadata Cache
const ytMetaCache = new Map();

function cleanTitle(rawTitle) {
  return String(rawTitle || '')
    .replace(/\s*[\(\[]\s*(official\s*(music\s*)?(video|audio)|lyric(s|al)?(\s*video)?|full\s*(song|audio|video)|4k|hd|hq)\s*[\)\]]\s*/gi, ' ')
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

  // If title is in "Artist - Song Title" or "Song Title - Artist" format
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

function isOriginalTrack(video) {
  const title = (video.title || '').toLowerCase();
  const author = (video.author?.name || '').toLowerCase();

  for (const word of BLOCKED_KEYWORDS) {
    if (title.includes(word)) return false;
  }

  const isOfficial =
    author.includes('topic') ||
    author.includes('vevo') ||
    title.includes('official audio') ||
    title.includes('official music video');

  const validDuration = video.seconds >= 60 && video.seconds <= 600;
  return validDuration && (isOfficial || !title.includes('cover'));
}

async function searchYouTubeMetadata(query, limit = 25) {
  // 1. Primary: iTunes Search for clean studio metadata (Exact Title + All Credited Artists + Exact Duration)
  try {
    const itunesUrl = `https://itunes.apple.com/search?term=${encodeURIComponent(query)}&entity=song&limit=${limit}`;
    const iRes = await fetchWithTimeout(itunesUrl, { headers: { 'User-Agent': 'Mozilla/5.0' } }, 8000);
    if (iRes.ok) {
      const iData = await iRes.json();
      const tracks = iData?.results || [];
      if (tracks.length > 0) {
        return tracks.map((t) => {
          const cleanT = cleanTitle(t.trackName) || t.trackName;
          const artists = splitArtists(t.artistName);
          const meta = {
            id: `it_${t.trackId}`,
            itunesId: t.trackId,
            title: cleanT,
            artists: artists,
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
      }
    }
  } catch (err) {
    console.warn('[ITUNES-SEARCH] Fallback to YouTube:', err?.message || err);
  }

  // 2. Fallback: YouTube metadata with label-stripping and multi-artist parsing
  try {
    const result = await ytSearch(`${query} official audio`);
    const videos = result.videos || [];

    const filtered = videos.filter(isOriginalTrack);
    const finalList = (filtered.length > 0 ? filtered : videos).slice(0, limit);

    return finalList.map((v) => {
      const { title, artists } = extractArtistAndTitle(v.title, v.author?.name);
      const finalArtists = (artists.length === 1 && artists[0] === 'Unknown Artist')
        ? splitArtists(query)
        : artists;

      const meta = {
        id: `yt_${v.videoId}`,
        ytId: v.videoId,
        title: title,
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
  } catch (err) {
    console.error('[YT-SEARCH] Error:', err?.message || err);
    return [];
  }
}

// ---------------- TIDAL ID RESOLVER (SONG.LINK + ITUNES + MUSICBRAINZ) ----------------

function extractTidalIdFromHtml(html) {
  if (!html) return null;
  const urlMatch = html.match(/tidal\.com\/(?:browse\/)?track\/(\d+)/i);
  if (urlMatch) return urlMatch[1];

  const entityMatch = html.match(/TIDAL_SONG::(\d+)/i);
  if (entityMatch) return entityMatch[1];

  return null;
}

async function resolveViaMusicBrainz(title, artist, targetDurationSec, debugLog = null) {
  if (!title) return null;
  const mbHeaders = {
    'User-Agent': 'TidalDashBridge/1.0 (https://tidal-streame.onrender.com)',
    'Accept': 'application/json'
  };

  try {
    const queryParts = [`recording:"${title}"`];
    if (artist && artist.toLowerCase() !== 'unknown artist') {
      queryParts.push(`artist:"${artist}"`);
    }
    const mbSearchUrl = `https://musicbrainz.org/ws/2/recording/?query=${encodeURIComponent(queryParts.join(' AND '))}&fmt=json&limit=5`;
    const res = await fetchWithTimeout(mbSearchUrl, { headers: mbHeaders }, 10000);
    if (debugLog) debugLog.push({ step: 'musicbrainz_search', status: res.status });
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
    const relRes = await fetchWithTimeout(mbDetailUrl, { headers: mbHeaders }, 10000);
    if (debugLog) debugLog.push({ step: 'musicbrainz_rels', status: relRes.status, mbid: best.id });
    if (!relRes.ok) return null;

    const relData = await relRes.json();
    const relations = relData?.relations || [];
    for (const rel of relations) {
      const resource = rel?.url?.resource || '';
      const tidalId = extractTidalIdFromHtml(resource);
      if (tidalId) {
        console.log(`[RESOLVER] Matched MusicBrainz ${best.id} -> Tidal ID ${tidalId}`);
        return tidalId;
      }
    }
  } catch (err) {
    if (debugLog) debugLog.push({ step: 'musicbrainz', error: err?.message || String(err) });
  }
  return null;
}

async function resolveTidalTrackId(title, artist, targetDurationSec, rawId = '', debugLog = null) {
  const cleanId = String(rawId || '').trim();
  const browserHeaders = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8'
  };

  // Method 0: Direct Song.link via iTunes ID (it_123456789)
  if (cleanId.startsWith('it_')) {
    const itunesTrackId = cleanId.replace(/^it_/, '').trim();
    try {
      const applePageUrl = `https://song.link/i/${encodeURIComponent(itunesTrackId)}`;
      const sRes = await fetchWithTimeout(applePageUrl, { headers: browserHeaders }, 12000);
      const html = await sRes.text();
      if (debugLog) debugLog.push({ step: 'songlink_page_direct_apple', status: sRes.status, trackId: itunesTrackId, len: html.length });

      if (sRes.ok) {
        const tidalId = extractTidalIdFromHtml(html);
        if (tidalId) {
          console.log(`[RESOLVER] Matched Direct iTunes ${itunesTrackId} -> Tidal ID ${tidalId}`);
          return tidalId;
        }
      }
    } catch (err) {
      if (debugLog) debugLog.push({ step: 'songlink_page_direct_apple', error: err?.message || String(err) });
    }
  }

  // Method 1: Song.link web page directly via YouTube ID (yt_xxxxxxxxxxx)
  const cleanYtId = cleanId.replace(/^yt_/, '').trim();
  if (cleanYtId && !cleanId.startsWith('it_') && cleanYtId.length >= 6) {
    try {
      const pageUrl = `https://song.link/y/${encodeURIComponent(cleanYtId)}`;
      const res = await fetchWithTimeout(pageUrl, { headers: browserHeaders }, 12000);
      const html = await res.text();
      if (debugLog) debugLog.push({ step: 'songlink_page_yt', status: res.status, len: html.length });

      if (res.ok) {
        const tidalId = extractTidalIdFromHtml(html);
        if (tidalId) {
          console.log(`[RESOLVER] Matched YouTube ${cleanYtId} -> Tidal ID ${tidalId} via song.link page`);
          return tidalId;
        }
      }
    } catch (err) {
      if (debugLog) debugLog.push({ step: 'songlink_page_yt', error: err?.message || String(err) });
    }
  }

  // Method 2: iTunes Search -> Song.link web page via Apple Music Track ID
  const cleanQ = `${artist || ''} ${title || ''}`.trim();
  if (cleanQ) {
    try {
      const itunesUrl = `https://itunes.apple.com/search?term=${encodeURIComponent(cleanQ)}&entity=song&limit=5`;
      const iRes = await fetchWithTimeout(itunesUrl, { headers: { 'User-Agent': 'Mozilla/5.0' } }, 8000);
      const iText = await iRes.text();
      if (debugLog) debugLog.push({ step: 'itunes', status: iRes.status });

      if (iRes.ok) {
        const iData = JSON.parse(iText);
        const tracks = iData?.results || [];
        if (tracks.length > 0) {
          let best = tracks[0];
          if (targetDurationSec > 0) {
            best = tracks.find(t => Math.abs((t.trackTimeMillis || 0) / 1000 - targetDurationSec) <= 5) || tracks[0];
          }

          if (best?.trackId) {
            const applePageUrl = `https://song.link/i/${encodeURIComponent(best.trackId)}`;
            const sRes = await fetchWithTimeout(applePageUrl, { headers: browserHeaders }, 12000);
            const html = await sRes.text();
            if (debugLog) debugLog.push({ step: 'songlink_page_apple', status: sRes.status, trackId: best.trackId, len: html.length });

            if (sRes.ok) {
              const tidalId = extractTidalIdFromHtml(html);
              if (tidalId) {
                console.log(`[RESOLVER] Matched iTunes ${best.trackId} -> Tidal ID ${tidalId} via song.link page`);
                return tidalId;
              }
            }
          }
        }
      }
    } catch (err) {
      if (debugLog) debugLog.push({ step: 'itunes_songlink_page', error: err?.message || String(err) });
    }
  }

  // Method 3: MusicBrainz Backup (free, no token)
  const mbTidalId = await resolveViaMusicBrainz(title, artist, targetDurationSec, debugLog);
  if (mbTidalId) return mbTidalId;

  return null;
}

// ---------------- PROXY TOKEN HELPER (AUTO-REFRESHING) ----------------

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
const MAX_CACHE_BYTES = 150 * 1024 * 1024; // 150 MB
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

// ---------------- ROUTES ----------------

app.get('/', (req, res) => {
  cleanupExpiredCache();
  res.json({
    status: 'ok',
    service: 'itunes-youtube-tidal-dash-bridge',
    searchProvider: 'iTunes Search (Primary) + YouTube (Fallback, multi-artist parsed)',
    idResolver: 'Song.link Direct (Apple) + Song.link (YT) + iTunes -> Song.link + MusicBrainz Backup',
    streamProvider: 'Tidal (hifi.odskyler.com/manifests)',
    outputFormat: 'FLAC (fallback M4A)',
    proxyManifestTokenReady: Boolean(activeProxyToken),
    proxyManifestTokenValidUntil: proxyTokenExpiresAt ? new Date(proxyTokenExpiresAt).toISOString() : null,
    cachedTracks: dashCache.size,
    ytMetaCached: ytMetaCache.size,
    cacheUsedMB: Number((currentCacheBytes / (1024 * 1024)).toFixed(2)),
    cacheLimitMB: 150,
    cacheTTLMin: 5
  });
});

// SEARCH: iTunes-first with clean title + all credited artists (no label clutter)
app.get('/search', async (req, res) => {
  const q = String(req.query.q || '').trim();
  const debug = req.query.debug === '1';
  if (!q) return res.json(debug ? { error: 'Query missing' } : []);

  try {
    const list = await searchYouTubeMetadata(q, 25);
    return res.json(debug ? { source: list[0]?.source || 'none', count: list.length, sample: list[0] } : list);
  } catch (err) {
    console.error('[SEARCH] Exception:', err?.message || err);
    return res.json(debug ? { query: q, error: String(err?.message || err) } : []);
  }
});

// PLAY: Streams LOSSLESS FLAC from hifi.odskyler.com/manifests
app.get('/play/:id', async (req, res) => {
  const rawId = String(req.params.id || '').trim();
  const targetUrl = String(req.query.url || '').trim();
  let durationSecQuery = Number(req.query.durationSec || 0);
  const titleQuery = String(req.query.title || '').trim();
  const artistQuery = String(req.query.artist || '').trim();
  const debugLog = [];

  try {
    if (rawId && !targetUrl) {
      const cached = getCachedDash(rawId);
      if (cached) return serveBufferWithRange(req, res, cached, rawId);
    }
    if (rawId && !targetUrl && activeDownloads.has(rawId)) {
      return serveBufferWithRange(req, res, await activeDownloads.get(rawId), rawId);
    }

    let tidalId = /^\d+$/.test(rawId) ? rawId : null;

    if (!tidalId && !targetUrl) {
      const cachedMeta = ytMetaCache.get(rawId);
      const searchTitle = titleQuery || cachedMeta?.title || '';
      const searchArtist = artistQuery || cachedMeta?.artists?.[0] || '';
      if (!durationSecQuery && cachedMeta?.durationSec) {
        durationSecQuery = cachedMeta.durationSec;
      }

      if (searchTitle || searchArtist || rawId) {
        tidalId = await resolveTidalTrackId(searchTitle, searchArtist, durationSecQuery, rawId, debugLog);
      }

      if (!tidalId) {
        return res.status(404).json({
          error: 'Could not map metadata to a Tidal Track ID',
          rawId,
          title: searchTitle,
          artist: searchArtist,
          debug: debugLog
        });
      }
    }

    let streamInfo = targetUrl ? { type: 'direct', url: targetUrl, codec: '' } : null;
    let meta = {};

    if (!streamInfo && tidalId) {
      let proxyToken = await getProxyToken(false);
      for (const q of ['LOSSLESS', 'HI_RES_LOSSLESS', 'HI_RES']) {
        if (!proxyToken) break;
        const proxyManifestUrl = `${PROXY_HOST}/manifests?id=${encodeURIComponent(tidalId)}&quality=${q}`;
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
    }

    if (!streamInfo) {
      return res.status(404).json({
        error: 'High quality stream URL not available from upstream',
        id: tidalId || rawId,
        debug: debugLog
      });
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
        if (rawId) setCachedDash(rawId, cacheEntry);
        if (tidalId && tidalId !== rawId) setCachedDash(tidalId, cacheEntry);
        return cacheEntry;
      })();

      activeDownloads.set(rawId, downloadPromise);
      try {
        return serveBufferWithRange(req, res, await downloadPromise, tidalId || rawId);
      } finally {
        activeDownloads.delete(rawId);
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
    const safeId = String(tidalId || rawId || 'track').replace(/[^a-zA-Z0-9_-]/g, '');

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
