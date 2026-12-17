const express = require('express');
const cors = require('cors');
const { Readable } = require('stream');

const app = express();
const PORT = process.env.PORT || 10000;

app.use(cors());
app.use(express.json());

// आपका वेबसाइट API बेस URL
const API_BASE = (process.env.API_BASE || 'https://tidal.odskyler.com').replace(/\/+$/, '');

// 1. हर आने वाली रिक्वेस्ट को Render Logs में दिखाने के लिए
app.use((req, res, next) => {
  console.log(`[${new Date().toISOString()}] ${req.method} ${req.originalUrl}`);
  next();
});

// 2. होम और डिबग चेक
app.get('/', (req, res) => {
  res.json({
    status: 'Live',
    message: 'Tidal Stream Server सही से चल रहा है।',
    apiBase: API_BASE,
    endpoints: {
      search: '/search?q=Chammak challo',
      playById: '/play/SONG_ID',
      streamProxy: '/stream?url=AUDIO_URL',
      debug: '/debug'
    }
  });
});

app.get('/debug', (req, res) => {
  res.json({
    status: 'OK',
    nodeVersion: process.version,
    uptime: process.uptime(),
    apiBase: API_BASE,
    timestamp: new Date().toISOString()
  });
});

// 3. सर्च रूट
app.get('/search', async (req, res) => {
  try {
    const query = req.query.q;
    if (!query) {
      return res.status(400).json({
        error: 'Query Missing',
        message: 'सर्च करने के लिए ?q=गाने_का_नाम डालें।'
      });
    }

    const searchUrl = `${API_BASE}/search/?s=${encodeURIComponent(query)}`;
    console.log('Fetching search:', searchUrl);

    const response = await fetch(searchUrl, {
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
        'Accept': 'application/json'
      }
    });

    if (!response.ok) {
      const errorText = await response.text().catch(() => 'No error body');
      return res.status(response.status).json({
        error: 'Search API Error',
        step: 'Upstream Search Fetch',
        status: response.status,
        statusText: response.statusText,
        targetUrl: searchUrl,
        details: errorText.slice(0, 500)
      });
    }

    const data = await response.json();
    res.json(data);

  } catch (err) {
    console.error('Search Error:', err);
    res.status(500).json({
      error: 'Search Route Crash',
      step: 'Search Try-Catch',
      message: err.message,
      cause: err.cause ? String(err.cause) : null,
      stack: err.stack
    });
  }
});

// 4. कॉमन स्ट्रीम प्रॉक्सी फंक्शन (Detailed Error के साथ)
async function proxyAudioStream(targetUrl, req, res) {
  try {
    if (!targetUrl) {
      return res.status(400).json({
        error: 'URL Missing',
        message: 'स्ट्रीम करने के लिए ऑडियो URL नहीं मिला।'
      });
    }

    const fetchHeaders = {
      'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
    };

    if (req.headers.range) {
      fetchHeaders['Range'] = req.headers.range;
    }

    console.log('Proxying audio:', targetUrl);
    const response = await fetch(targetUrl, { headers: fetchHeaders });

    if (!response.ok) {
      const errorBody = await response.text().catch(() => 'Could not read error body');
      return res.status(response.status).json({
        error: 'Proxy Stream Error (Upstream Failed)',
        step: 'Fetching Audio Stream URL',
        status: response.status,
        statusText: response.statusText,
        targetUrl: targetUrl,
        upstreamResponse: errorBody.slice(0, 500)
      });
    }

    // ज़रूरी हेडर्स कॉपी करें
    res.status(response.status);
    response.headers.forEach((value, key) => {
      const lowerKey = key.toLowerCase();
      if (lowerKey !== 'content-encoding' && lowerKey !== 'transfer-encoding') {
        res.setHeader(key, value);
      }
    });

    if (!response.body) {
      return res.status(500).json({
        error: 'Proxy Stream Error (Empty Body)',
        step: 'Checking response.body',
        targetUrl: targetUrl,
        message: 'सामने वाले सर्वर से कोई ऑडियो डेटा नहीं मिला।'
      });
    }

    const nodeStream = Readable.fromWeb(response.body);

    nodeStream.on('error', (streamErr) => {
      console.error('Stream Pipe Error:', streamErr);
      if (!res.headersSent) {
        res.status(500).json({
          error: 'Proxy Stream Error (During Streaming)',
          step: 'Node Stream Pipe',
          message: streamErr.message,
          stack: streamErr.stack
        });
      } else {
        res.end();
      }
    });

    nodeStream.pipe(res);

  } catch (err) {
    console.error('Proxy Catch Error:', err);
    if (!res.headersSent) {
      res.status(500).json({
        error: 'Proxy Stream Error (Server Catch)',
        step: 'proxyAudioStream Catch Block',
        targetUrl: targetUrl,
        message: err.message,
        cause: err.cause ? String(err.cause) : null,
        stack: err.stack
      });
    } else {
      res.end();
    }
  }
}

// 5. डायरेक्ट /stream?url=... रूट
app.get('/stream', async (req, res) => {
  await proxyAudioStream(req.query.url, req, res);
});

// 6. सॉन्ग ID से प्ले करने के लिए /play/:id रूट
app.get('/play/:id', async (req, res) => {
  try {
    const trackId = req.params.id;
    const trackInfoUrl = `${API_BASE}/track/?id=${encodeURIComponent(trackId)}&quality=HIGH`;

    console.log('Fetching playback info:', trackInfoUrl);
    const infoRes = await fetch(trackInfoUrl, {
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
        'Accept': 'application/json'
      }
    });

    if (!infoRes.ok) {
      const errorText = await infoRes.text().catch(() => 'No details');
      return res.status(infoRes.status).json({
        error: 'Playback Info Fetch Failed',
        step: 'Getting Stream URL from Track ID',
        trackId: trackId,
        status: infoRes.status,
        statusText: infoRes.statusText,
        targetUrl: trackInfoUrl,
        details: errorText.slice(0, 500)
      });
    }

    const infoData = await infoRes.json();

    // अलग-अलग API रिस्पॉन्स फॉर्मेट से ऑडियो URL निकालने की कोशिश
    let audioUrl =
      infoData.streamUrl ||
      infoData.url ||
      (infoData.urls && infoData.urls[0]) ||
      (infoData.data && (infoData.data.streamUrl || infoData.data.url)) ||
      (Array.isArray(infoData) && infoData[2] && infoData[2].OriginalTrackUrl);

    if (!audioUrl) {
      return res.status(404).json({
        error: 'Stream URL Not Found in Response',
        step: 'Parsing Track Playback JSON',
        trackId: trackId,
        receivedKeys: Object.keys(infoData),
        rawSample: JSON.stringify(infoData).slice(0, 500)
      });
    }

    await proxyAudioStream(audioUrl, req, res);

  } catch (err) {
    console.error('Play Route Error:', err);
    if (!res.headersSent) {
      res.status(500).json({
        error: 'Play Route Crash',
        step: '/play/:id Try-Catch',
        trackId: req.params.id,
        message: err.message,
        cause: err.cause ? String(err.cause) : null,
        stack: err.stack
      });
    }
  }
});

// 7. गलत रूट के लिए 404
app.use((req, res) => {
  res.status(404).json({
    error: 'Route Not Found',
    message: `आपने गलत पता खोला है: ${req.originalUrl}`,
    availableRoutes: ['/', '/debug', '/search?q=...', '/play/:id', '/stream?url=...']
  });
});

app.listen(PORT, '0.0.0.0', () => {
  console.log(`Server running on port ${PORT}`);
});
