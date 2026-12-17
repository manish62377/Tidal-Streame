const express = require('express');
const cors = require('cors');
const { Readable } = require('stream');

const app = express();
const PORT = process.env.PORT || 3000;
const FRONTEND_URL = 'https://tidal.odskyler.com';
const TIDAL_API = 'https://api.tidal.com/v1';
const PROXY_HOST = 'https://hifi.odskyler.com';

// आपके Network टैब से मिला Authorization हेडर (Fallback के लिए)
const DEFAULT_TIDAL_AUTH =
  process.env.TIDAL_BEARER_TOKEN ||
  'Bearer eyJraWQiOiJ2OU1GbFhqWSIsImFsZyI6IkVTMjU2In0.eyJ0eXBlIjoibzJfYWNjZXNzIiwic2NvcGUiOiIiLCJnVmVyIjowLCJzVmVyIjowLCJjaWQiOjEzNTU3LCJhdCI6IklOVEVSTkFMIiwiZXhwIjoxNzk3NTA5MjE5LCJpc3MiOiJodHRwczovL2F1dGgudGlkYWwuY29tL3YxIn0.lRxiyRZahCB-EhtP-JNcJkuButqDH6J-Vj4QfuNyJAwkrviRLVPKLX5JOeteNWf2h28Gm04ApOqY593OMJRjVw';

// इन-मेमोरी ऑटो-टोकन स्टोर (hifi.odskyler.com के लिए)
let activeProxyToken = process.env.HIFI_BEARER_TOKEN || null;
let proxyTokenExpiresAt = activeProxyToken ? Date.now() + 55 * 60 * 1000 : 0;

app.use(cors());

// hifi.odskyler.com/token से ताज़ा टोकन फेच/रिफ्रेश करने का फंक्शन
async function getAutoToken(forceRefresh = false) {
  const now = Date.now();
  if (!forceRefresh && activeProxyToken && now < proxyTokenExpiresAt - 60000) {
    return activeProxyToken;
  }

  try {
    const tokenRes = await fetch(`${PROXY_HOST}/token`, {
      headers: {
        'User-Agent': 'Mozilla/5.0',
        'Referer': `${FRONTEND_URL}/`
      }
    });

    if (!tokenRes.ok) return null;

    const tokenData = await tokenRes.json();
    const fetchedToken =
      tokenData?.access_token ||
      tokenData?.token ||
      tokenData?.data?.token ||
      tokenData?.data?.access_token ||
      null;

    if (fetchedToken) {
      activeProxyToken = String(fetchedToken).replace(/^Bearer\s+/i, '').trim();
      proxyTokenExpiresAt = Date.now() + 55 * 60 * 1000;
      return activeProxyToken;
    }
  } catch (err) {
    console.error('Token fetch error:', err);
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

// Base64 DASH MPD (XML) manifest se .mp4 / .m4s segments ki list nikalne ke liye helper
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

  // SegmentTimeline se total chunks calculate karna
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
    codec: codecMatch ? codecMatch[1] : ''
  };
}

// Direct URL, Base64 JSON manifest, ya Base64 DASH MPD manifest parse karne ke liye helper
function extractStreamInfo(parsed) {
  const direct =
    parsed?.OriginalTrackUrl ||
    parsed?.url ||
    parsed?.streamUrl ||
    '';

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
      // 1. JSON Manifest (BTS)
      if (decoded.startsWith('{')) {
        const json = JSON.parse(decoded);
        const manifestUrl = Array.isArray(json?.urls) ? json.urls[0] : '';
        if (manifestUrl && /^https?:\/\//i.test(manifestUrl)) {
          return { type: 'direct', url: manifestUrl, codec: json?.codecs || parsed?.codec || '' };
        }
      }
      // 2. XML DASH Manifest (MPD) -> chhote-chhote mp4/m4s segments
      if (decoded.includes('<MPD') || decoded.includes('<SegmentTemplate')) {
        const dashInfo = parseDashMpd(decoded);
        if (dashInfo) {
          return {
            type: 'dash',
            segmentUrls: dashInfo.segmentUrls,
            codec: dashInfo.codec || parsed?.codec || ''
          };
        }
      }
    } catch (_) {
      // Parse error par skip
    }
  }

  return null;
}

// अलग-अलग सर्च रिस्पॉन्स फ़ॉर्मेट से ट्रैक लिस्ट निकालने का हेल्पर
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
  const artistsList = Array.isArray(item.artists) && item.artists.length > 0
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
  res.json({
    status: 'ok',
    service: 'tidal-dash-bridge',
    frontend: FRONTEND_URL,
    api: TIDAL_API,
    proxy: PROXY_HOST
  });
});

// 1. Search Endpoint (पहले hifi.odskyler.com प्रॉक्सी + ऑटो-टोकन, फिर api.tidal.com फ़ॉलबैक)
app.get('/search', async (req, res) => {
  const q = String(req.query.q || '').trim();
  const countryCode = String(req.query.countryCode || 'US').trim() || 'US';
  const debug = req.query.debug === '1';

  if (!q) return res.json(debug ? { error: 'Query missing' } : []);

  const debugLog = [];

  try {
    // Step 1: पहले hifi.odskyler.com के संभावित सर्च एंडपॉइंट्स पर Auto-Token के साथ ट्राय करें
    let proxyToken = await getAutoToken();
    const proxyCandidates = [
      `${PROXY_HOST}/search/tracks?query=${encodeURIComponent(q)}&limit=25&offset=0&countryCode=${encodeURIComponent(countryCode)}`,
      `${PROXY_HOST}/search?s=${encodeURIComponent(q)}`,
      `${PROXY_HOST}/search?q=${encodeURIComponent(q)}&limit=25`
    ];

    for (const url of proxyCandidates) {
      try {
        const headers = {
          'User-Agent': 'Mozilla/5.0',
          'Referer': `${FRONTEND_URL}/`
        };
        if (proxyToken) headers['Authorization'] = `Bearer ${proxyToken}`;

        let response = await fetch(url, { headers });

        // 401 आने पर टोकन रिफ्रेश करके एक बार फिर ट्राय करें
        if (response.status === 401) {
          proxyToken = await getAutoToken(true);
          if (proxyToken) {
            headers['Authorization'] = `Bearer ${proxyToken}`;
            response = await fetch(url, { headers });
          }
        }

        if (!response.ok) {
          const errText = await response.text();
          debugLog.push({ url, status: response.status, error: errText.slice(0, 200) });
          continue;
        }

        const data = await response.json();
        const list = extractTrackList(data);
        console.log('[SEARCH] Proxy hit:', url, 'Found:', list.length);

        if (list.length > 0) {
          const results = list.slice(0, 25).map(formatTrackItem);
          if (debug) {
            return res.json({ source: url, count: results.length, sample: results[0] });
          }
          return res.json(results);
        } else {
          debugLog.push({ url, status: response.status, error: 'Empty list returned' });
        }
      } catch (e) {
        debugLog.push({ url, error: String(e?.message || e) });
      }
    }

    // Step 2: Fallback -> असली api.tidal.com (DEFAULT_TIDAL_AUTH के साथ)
    const tidalUrl = `${TIDAL_API}/search/tracks?query=${encodeURIComponent(q)}&limit=25&offset=0&countryCode=${encodeURIComponent(countryCode)}`;
    const fallbackRes = await fetch(tidalUrl, {
      headers: {
        'User-Agent': 'Mozilla/5.0',
        'Authorization': DEFAULT_TIDAL_AUTH,
        'Referer': `${FRONTEND_URL}/`
      }
    });

    if (fallbackRes.ok) {
      const data = await fallbackRes.json();
      const list = extractTrackList(data);
      if (list.length > 0) {
        const results = list.slice(0, 25).map(formatTrackItem);
        if (debug) {
          return res.json({ source: tidalUrl, count: results.length, sample: results[0] });
        }
        return res.json(results);
      }
      debugLog.push({ url: tidalUrl, status: fallbackRes.status, error: 'Empty list returned' });
    } else {
      const errText = await fallbackRes.text();
      debugLog.push({ url: tidalUrl, status: fallbackRes.status, error: errText.slice(0, 200) });
    }

    console.error('[SEARCH] All candidates failed:', JSON.stringify(debugLog));
    return res.json(debug ? { query: q, failed: true, attempts: debugLog } : []);
  } catch (err) {
    console.error('[SEARCH] Exception:', err?.message || err);
    return res.json(debug ? { query: q, error: String(err?.message || err), attempts: debugLog } : []);
  }
});

// 2. Stream Endpoint (Auto-Token hifi.odskyler.com/manifests -> fallback api.tidal.com + DASH combining)
app.get('/play/:id', async (req, res) => {
  const id = String(req.params.id || '').trim();
  const targetUrl = String(req.query.url || '').trim();
  const durationSec = Number(req.query.durationSec || 0);
  const debugLog = [];

  try {
    let streamInfo = targetUrl ? { type: 'direct', url: targetUrl, codec: '' } : null;
    let meta = {};

    if (!streamInfo && id) {
      const qualities = ['HI_RES_LOSSLESS', 'LOSSLESS'];

      // Step 1: Pehle hifi.odskyler.com/manifests try karein (Auto-Token ke saath)
      let proxyToken = await getAutoToken();
      for (const q of qualities) {
        if (!proxyToken) {
          debugLog.push({ url: `${PROXY_HOST}/token`, error: 'Auto token unavailable' });
          break;
        }

        const proxyManifestUrl = `${PROXY_HOST}/manifests?id=${encodeURIComponent(id)}&quality=${q}`;
        try {
          let mRes = await fetch(proxyManifestUrl, {
            headers: {
              'User-Agent': 'Mozilla/5.0',
              'Authorization': `Bearer ${proxyToken}`,
              'Referer': `${FRONTEND_URL}/`
            }
          });

          // Agar token expire ho gaya ho (401), to ek baar force refresh karke retry karein
          if (mRes.status === 401) {
            proxyToken = await getAutoToken(true);
            if (proxyToken) {
              mRes = await fetch(proxyManifestUrl, {
                headers: {
                  'User-Agent': 'Mozilla/5.0',
                  'Authorization': `Bearer ${proxyToken}`,
                  'Referer': `${FRONTEND_URL}/`
                }
              });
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
            const mpdRes = await fetch(mpdUri, {
              headers: { 'User-Agent': 'Mozilla/5.0' }
            });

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

      // Step 2: Fallback -> aapke purane candidates
      if (!streamInfo) {
        const candidates = [];
        for (const q of qualities) {
          candidates.push(`${TIDAL_API}/tracks/${encodeURIComponent(id)}/playbackinfopostpaywall?audioquality=${q}&playbackmode=STREAM&assetpresentation=FULL`);
          candidates.push(`${FRONTEND_URL}/track/?id=${encodeURIComponent(id)}&quality=${q}`);
        }

        for (const candidateUrl of candidates) {
          try {
            const infoRes = await fetch(candidateUrl, {
              headers: {
                'User-Agent': 'Mozilla/5.0',
                'Authorization': DEFAULT_TIDAL_AUTH,
                'Referer': `${FRONTEND_URL}/`
              }
            });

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
              debugLog.push({
                url: candidateUrl,
                status: infoRes.status,
                error: 'No direct URL or supported manifest'
              });
            }
          } catch (e) {
            debugLog.push({ url: candidateUrl, error: String(e?.message || e) });
          }
        }
      }
    }

    if (!streamInfo) {
      return res.status(404).json({
        error: 'Direct stream URL not available from upstream',
        id,
        debug: debugLog
      });
    }

    const commonHeaders = {
      'User-Agent': 'Mozilla/5.0',
      'Referer': `${FRONTEND_URL}/`
    };

    // Case A: DASH Segments (.mp4 / .m4s tukdon ko ek saath jodkar stream karna)
    if (streamInfo.type === 'dash' && Array.isArray(streamInfo.segmentUrls) && streamInfo.segmentUrls.length > 0) {
      const detected = detectRealAudioFormat(
        '',
        streamInfo.segmentUrls[0],
        meta?.codec || meta?.audioQuality,
        meta?.audioQuality
      );

      res.status(200);
      res.set('Content-Type', detected.mimeType);
      res.set('X-Audio-Format', detected.format);
      if (meta?.audioQuality) {
        res.set('X-Audio-Quality', String(meta.audioQuality));
      }
      res.set('X-Stream-Mode', 'DASH-Combined');

      for (const segUrl of streamInfo.segmentUrls) {
        const segRes = await fetch(segUrl, { headers: commonHeaders });
        if (!segRes.ok) break;
        const arrayBuf = await segRes.arrayBuffer();
        res.write(Buffer.from(arrayBuf));
      }
      return res.end();
    }

    // Case B: Direct single audio URL
    if (req.headers.range) commonHeaders.Range = req.headers.range;

    const upstreamRes = await fetch(streamInfo.url, { headers: commonHeaders });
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
    const realBitrateKbps = calculateRealBitrateKbps(meta, contentLength, durationSec);

    res.status(upstreamRes.status);
    res.set('Content-Type', detected.mimeType);
    res.set('X-Audio-Format', detected.format);
    if (meta?.audioQuality) {
      res.set('X-Audio-Quality', String(meta.audioQuality));
    }
    if (realBitrateKbps > 0) {
      res.set('X-Audio-Bitrate-Kbps', String(realBitrateKbps));
    }
    res.set('Accept-Ranges', 'bytes');
    if (contentLength > 0) res.set('Content-Length', String(contentLength));
    if (upstreamRes.headers.get('content-range')) {
      res.set('Content-Range', upstreamRes.headers.get('content-range'));
    }

    Readable.fromWeb(upstreamRes.body).pipe(res);
  } catch (err) {
    res.status(500).send('Proxy stream error');
  }
});

app.listen(PORT, () => console.log(`Server running on port ${PORT}`));
