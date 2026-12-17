const express = require('express');
const cors = require('cors');
const { Readable } = require('stream');

const app = express();
const PORT = process.env.PORT || 3000;
const APP_KEY = process.env.APP_KEY || "";

app.use(cors());

// हेल्थ चेक
app.get('/', (req, res) => {
  res.json({ status: 'ok', service: 'Tidal DASH Bridge' });
});

// 1. Search Endpoint (ArchiveTune के searchTracks के लिए)
app.get('/search', async (req, res) => {
  if (APP_KEY && req.query.k !== APP_KEY) return res.status(401).json([]);
  const q = String(req.query.q || '').trim();
  if (!q) return res.json([]);

  try {
    // यहाँ आपकी टारगेट वेबसाइट का search API कॉल होगा।
    // अभी टेस्टिंग के लिए खाली array या आपका रिज़ल्ट रिटर्न होगा:
    return res.json([]);
  } catch (err) {
    return res.json([]);
  }
});

// 2. Manifest Fetch & Parse Endpoint (DASH manifest से सेगमेंट्स चेक करने के लिए)
app.get('/manifest', async (req, res) => {
  if (APP_KEY && req.query.k !== APP_KEY) return res.status(401).json({ error: 'Unauthorized' });
  const targetUrl = req.query.url;
  if (!targetUrl) return res.status(400).json({ error: 'url parameter required' });

  try {
    const response = await fetch(targetUrl, {
      headers: {
        'User-Agent': 'Mozilla/5.0 (Linux; Android 10) AppleWebKit/537.36'
      }
    });
    if (!response.ok) return res.status(response.status).json({ error: 'Manifest fetch failed' });

    const text = await response.text();
    // अगर XML/MPD है तो BaseURL या segment URLs चेक करें
    const segments = [...text.matchAll(/media="([^"]+)"/g)].map(m => m[1]);
    res.json({
      ok: true,
      contentType: response.headers.get('content-type'),
      segmentCount: segments.length,
      preview: text.slice(0, 500)
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// 3. Play / Stream Endpoint (ArchiveTune के getTrackStreamUrl के लिए)
app.get('/play/:id', async (req, res) => {
  if (APP_KEY && req.query.k !== APP_KEY) return res.status(401).send('Unauthorized');
  const segmentOrTrackUrl = req.query.url || decodeURIComponent(req.params.id || '');

  if (!segmentOrTrackUrl.startsWith('http')) {
    return res.status(404).send('Pass a valid track/manifest URL via ?url=');
  }

  try {
    const headers = {
      'User-Agent': 'Mozilla/5.0 (Linux; Android 10) AppleWebKit/537.36'
    };
    if (req.headers.range) headers['Range'] = req.headers.range;

    const response = await fetch(segmentOrTrackUrl, { headers });
    if (!response.ok) return res.status(response.status).send('Stream fetch failed');

    res.status(response.status);
    res.set('Content-Type', response.headers.get('content-type') || 'audio/mp4');
    if (response.headers.get('content-length')) {
      res.set('Content-Length', response.headers.get('content-length'));
    }
    if (response.headers.get('content-range')) {
      res.set('Content-Range', response.headers.get('content-range'));
    }

    Readable.fromWeb(response.body).pipe(res);
  } catch (err) {
    res.status(500).send(err.message);
  }
});

app.listen(PORT, () => console.log(`Server running on port ${PORT}`));
