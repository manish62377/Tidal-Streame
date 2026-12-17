const express = require('express');
const cors = require('cors');
const { Readable } = require('stream');

const app = express();
const PORT = process.env.PORT || 10000;

app.use(cors());
app.use(express.json());

// 1. हर आने वाली रिक्वेस्ट को Render Logs में दिखाने के लिए (Request Logger)
app.use((req, res, next) => {
  console.log(`[${new Date().toISOString()}] ${req.method} ${req.originalUrl}`);
  next();
});

// 2. होम और डिबग चेक (यह देखने के लिए कि सर्वर लाइव है)
app.get('/', (req, res) => {
  res.json({
    status: "Live",
    message: "Tidal Stream Server सही से चल रहा है।",
    endpoints: {
      search: "/search?q=गाने_का_नाम",
      stream_proxy: "/stream?url=असली_ऑडियो_लिंक",
      debug: "/debug"
    }
  });
});

app.get('/debug', (req, res) => {
  res.json({
    status: "OK",
    nodeVersion: process.version,
    uptime: process.uptime(),
    timestamp: new Date().toISOString()
  });
});

// 3. सर्च रूट (आपकी ज़रूरत के हिसाब से अगर पहले से कोई अलग API थी तो यहाँ URL बदल सकते हैं)
app.get('/search', async (req, res) => {
  try {
    const query = req.query.q;
    if (!query) {
      return res.status(400).json({
        error: "Query Missing",
        message: "सर्च करने के लिए ?q=गाने_का_नाम डालें।"
      });
    }

    // यहाँ अपना सर्च API एंडपॉइंट रखें (उदाहरण के लिए नीचे दिया है)
    const searchUrl = `https://tidal.401658.xyz/search/?s=${encodeURIComponent(query)}`;

    const response = await fetch(searchUrl, {
      headers: {
        'User-Agent': 'Mozilla/5.0'
      }
    });

    if (!response.ok) {
      const errorText = await response.text().catch(() => 'No details');
      return res.status(response.status).json({
        error: "Search API Error",
        step: "Upstream Search Fetch",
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
      error: "Search Route Crash",
      message: err.message,
      cause: err.cause ? String(err.cause) : null,
      stack: err.stack
    });
  }
});

// 4. प्रॉक्सी स्ट्रीम रूट (पूरा एरर पकड़ने के साथ)
app.get('/stream', async (req, res) => {
  try {
    const targetUrl = req.query.url;

    if (!targetUrl) {
      return res.status(400).json({
        error: "URL Missing",
        message: "स्ट्रीम के लिए ?url=असली_लिंक देना ज़रूरी है।"
      });
    }

    const fetchHeaders = {
      'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
    };

    if (req.headers.range) {
      fetchHeaders['Range'] = req.headers.range;
    }

    const response = await fetch(targetUrl, { headers: fetchHeaders });

    // अगर ऑडियो लिंक से 200 या 206 नहीं मिला तो असली एरर स्क्रीन पर दिखाएं
    if (!response.ok) {
      const errorBody = await response.text().catch(() => 'Could not read error body');
      return res.status(response.status).json({
        error: "Proxy Stream Error (Upstream Failed)",
        step: "Fetching Audio URL",
        status: response.status,
        statusText: response.statusText,
        targetUrl: targetUrl,
        upstreamResponse: errorBody.slice(0, 500)
      });
    }

    // हेडर्स आगे भेजें
    res.status(response.status);
    response.headers.forEach((value, key) => {
      const lowerKey = key.toLowerCase();
      if (lowerKey !== 'content-encoding' && lowerKey !== 'transfer-encoding') {
        res.setHeader(key, value);
      }
    });

    if (!response.body) {
      return res.status(500).json({
        error: "Proxy Stream Error (Empty Body)",
        message: "सामने वाले सर्वर से कोई ऑडियो डेटा नहीं मिला।"
      });
    }

    // Node.js 18+ में Web Stream को पाइप करने का सही तरीका
    const nodeStream = Readable.fromWeb(response.body);

    nodeStream.on('error', (streamErr) => {
      console.error('Stream Pipe Error:', streamErr);
      if (!res.headersSent) {
        res.status(500).json({
          error: "Proxy Stream Error (During Streaming)",
          step: "Node Stream Pipe",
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
        error: "Proxy Stream Error (Server Catch)",
        step: "Main Try-Catch Block",
        message: err.message,
        cause: err.cause ? String(err.cause) : null,
        stack: err.stack
      });
    } else {
      res.end();
    }
  }
});

// 5. अगर कोई गलत रूट खोला जाए तो साफ़ 404 एरर दिखे
app.use((req, res) => {
  res.status(404).json({
    error: "Route Not Found",
    message: `आपने गलत पता खोला है: ${req.originalUrl}`,
    availableRoutes: ["/", "/debug", "/search?q=...", "/stream?url=..."]
  });
});

app.listen(PORT, '0.0.0.0', () => {
  console.log(`Server running on port ${PORT}`);
});
