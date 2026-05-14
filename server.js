const express = require('express');
const path = require('path');
const fs = require('fs');

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const messages = JSON.parse(
  fs.readFileSync(path.join(__dirname, 'demos.json'), 'utf-8')
);

// Track open SSE connections per demoId
const clients = {};

// Demo page subscribes here
app.get('/stream/:demoId', (req, res) => {
  const { demoId } = req.params;
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  if (!clients[demoId]) clients[demoId] = [];
  clients[demoId].push(res);

  const keepalive = setInterval(() => res.write(': keepalive\n\n'), 20000);

  req.on('close', () => {
    clearInterval(keepalive);
    clients[demoId] = clients[demoId].filter(c => c !== res);
  });
});

// Browser hits this to start a demo — server proxies to N8N (avoids CORS)
app.post('/trigger/:demoId', async (req, res) => {
  const { demoId } = req.params;
  const config = messages[demoId]?.webhook;
  if (!config?.url) {
    return res.status(404).json({ error: `No webhook configured for ${demoId}` });
  }
  try {
    const r = await fetch(config.url, { method: config.method || 'POST' });
    res.json({ ok: r.ok, status: r.status });
  } catch (err) {
    res.status(502).json({ error: err.message });
  }
});

// N8N pings here between workflow steps
app.post('/step', (req, res) => {
  const { demoId, stepId } = req.body;
  if (!demoId || !stepId) {
    return res.status(400).json({ error: 'demoId and stepId required' });
  }
  const template = messages[demoId]?.messages?.[stepId];
  if (!template) {
    return res.status(404).json({ error: `No message for ${demoId}/${stepId}` });
  }
  const vars = req.body.vars || {};
  const message = template.replace(/\{(\w+)\}/g, (_, key) =>
    vars[key] !== undefined ? vars[key] : `{${key}}`
  );
  const subscribers = clients[demoId] || [];
  const payload = JSON.stringify({ stepId, message, ts: Date.now() });
  subscribers.forEach(c => c.write(`data: ${payload}\n\n`));
  res.json({ ok: true, sent: subscribers.length });
});

app.listen(PORT, () => console.log(`Demo server on ${PORT}`));