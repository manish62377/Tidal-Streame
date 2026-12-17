const express = require('express');
const cors = require('cors');
const { Readable } = require('stream');

const app = express();
const PORT = process.env.PORT || 3000;
const FRONTEND_URL = 'https://tidal.odskyler.com';
const TIDAL_API = 'https://api.tidal.com/v1';

// आपके Network टैब से मिला Authorization हेडर (ज़रूरत पड़ने पर Environment Variable से भी override हो सकता है)
const DEFAULT_TIDAL_AUTH =
  process.env.TIDAL_BEARER_TOKEN ||
  'Bearer eyJraWQiOiJ2OU1GbFhqWSIsImFsZyI6IkVTMjU2In0.eyJ0eXBlIjoibzJfYWNjZXNzIiwic2NvcGUiOiIiLCJnVmVyIjowLCJzVmVyIjowLCJjaWQiOjEzNTU3LCJhdCI6IklOVEVSTkFMIiwiZXhwIjoxNzk3NTA5MjE5LCJpc3MiOiJodHRwczovL2F1dGgudGlkYWwuY29tL3YxIn0.lRxiyRZahCB-EhtP-JNcJkuButqDH6J-Vj4QfuNyJAwkrviRLVPKLX5JOeteNWf2h28Gm04ApOqY593OMJRjVw';

app.use(cors());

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
  if (qual.includes('lossless') || qual.includes('hires')) {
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

app.get('/', (req, res) => {
  res.json({
    status: 'ok',
    service: 'tidal-dash-bridge',
    frontend: FRONTEND_URL,
    api: TIDAL_API
  });
});

// 1. Search Endpoint (असली api.tidal.com/v1/search/tracks से डेटा लेकर)
app.get('/search', async (req, res) => {
  const q = String(req.query.q || '').trim();
  const countryCode = String(req.query.countryCode || 'US').trim() || 'US';
  if (!q) return res.json([]);

  try {
    const searchUrl = `${TIDAL_API}/search/tracks?query=${encodeURIComponent(q)}&limit=25&offset=0&countryCode=${encodeURIComponent(countryCode)}`;
    const response = await fetch(searchUrl, {
      headers: {
        'User-Agent': 'Mozilla/5.0',
        'Authorization': DEFAULT_TIDAL_AUTH,
        'Referer': `${FRONTEND_URL}/`
      }
    });

    if (!response.ok) return res.json([]);

    const data = await response.json();
    const list = Array.isArray(data?.items)
      ? data.items
      : Array.isArray(data)
        ? data
        : [];

    const results = list.slice(0, 25).map((item) => {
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
    });

    return res.json(results);
  } catch (err) {
    return res.json([]);
  }
});

// 2. Stream Endpoint
app.get('/play/:id', async (req, res) => {
  const id = String(req.params.id || '').trim();
  const targetUrl = String(req.query.url || '').trim();
  const durationSec = Number(req.query.durationSec || 0);

  try {
    let streamUrl = targetUrl;
    let meta = {};

    if (!streamUrl && id) {
      const candidates = [
        `${FRONTEND_URL}/track/?id=${encodeURIComponent(id)}&quality=LOSSLESS`,
        `${TIDAL_API}/tracks/${encodeURIComponent(id)}/playbackinfopostpaywall?audioquality=LOSSLESS&playbackmode=STREAM&assetpresentation=FULL`
      ];

      for (const candidateUrl of candidates) {
        const infoRes = await fetch(candidateUrl, {
          headers: {
            'User-Agent': 'Mozilla/5.0',
            'Authorization': DEFAULT_TIDAL_AUTH,
            'Referer': `${FRONTEND_URL}/`
          }
        });
        if (infoRes.ok) {
          const parsed = await infoRes.json();
          meta = parsed;
          streamUrl =
            parsed?.OriginalTrackUrl ||
            parsed?.url ||
            parsed?.streamUrl ||
            parsed?.manifest ||
            '';
          if (streamUrl) break;
        }
      }
    }

    if (!streamUrl || !/^https?:\/\//i.test(streamUrl)) {
      return res.status(404).json({
        error: 'Direct stream URL not available from upstream',
        id
      });
    }

    const headers = {
      'User-Agent': 'Mozilla/5.0',
      'Referer': `${FRONTEND_URL}/`
    };
    if (req.headers.range) headers.Range = req.headers.range;

    const upstreamRes = await fetch(streamUrl, { headers });
    if (!upstreamRes.ok && upstreamRes.status !== 206) {
      return res.status(upstreamRes.status).send('Upstream stream error');
    }

    const rawType = upstreamRes.headers.get('content-type');
    const contentLength = Number(upstreamRes.headers.get('content-length') || 0);
    const detected = detectRealAudioFormat(
      rawType,
      streamUrl,
      meta?.codec || meta?.audioQuality,
      meta?.audioQuality
    );
    const realBitrateKbps = calculateRealBitrateKbps(meta, contentLength, durationSec);

    res.status(upstreamRes.status);
    res.set('Content-Type', detected.mimeType);
    res.set('X-Audio-Format', detected.format);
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
