const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const KEY = process.env.KEY || '';
const byName = new Map();

function clean(s, max) {
  return typeof s === 'string' ? s.replace(/[\u0000-\u001f]/g, '').slice(0, max) : '';
}

function send(ws, obj) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}

function broadcast(from, obj) {
  const msg = JSON.stringify(obj);
  for (const ws of byName.values()) {
    if (ws !== from && ws.readyState === ws.OPEN) ws.send(msg);
  }
}

function publicState(ws) {
  return { name: ws.name, cos: ws.cos || [], ped: ws.ped || '', cfg: ws.cfg || {} };
}

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Narciso server OK - ' + byName.size + ' online');
    return;
  }
  res.writeHead(404);
  res.end();
});

const wss = new WebSocketServer({ server, maxPayload: 8192 });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.name = null;
  ws.bucket = 30;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (data) => {
    if (--ws.bucket < 0) {
      console.warn('[NARCISO DEBUG] rate-limit drop');
      return;
    }

    let m;
    try { m = JSON.parse(data.toString()); } catch (e) {
      console.warn('[NARCISO DEBUG] invalid JSON from socket');
      return;
    }
    if (!m || typeof m.t !== 'string') {
      console.warn('[NARCISO DEBUG] message without t field');
      return;
    }
    if (m.t !== 'ping') {
      const who = ws.name || '(unregistered)';
      console.log('[NARCISO DEBUG] inbound t=' + m.t + ' from=' + who);
    }

    if (m.t === 'ping') {
      send(ws, { t: 'pong' });
      return;
    }

    if (m.t === 'hello') {
      if (KEY && m.key !== KEY) { ws.close(1008, 'clave'); return; }

      const name = clean(m.name, 16);
      if (!/^[A-Za-z0-9_]{1,16}$/.test(name)) { ws.close(1008, 'nombre'); return; }

      const lower = name.toLowerCase();
      const old = byName.get(lower);
      if (old && old !== ws) {
        try { old.close(4000, 'reemplazado'); } catch (e) {}
      }

      ws.name = name;
      byName.set(lower, ws);

      const players = [];
      for (const other of byName.values()) {
        if (other !== ws) players.push(publicState(other));
      }

      console.log('[NARCISO DEBUG] HELLO accepted name=' + name + ' online=' + byName.size);
      send(ws, { t: 'welcome', online: byName.size, players });
      // Existing clients need to learn about the newly joined player too.
      broadcast(ws, Object.assign({ t: 'join', online: byName.size }, publicState(ws)));
      return;
    }

    if (!ws.name) return;

    if (m.t === 'state') {
      ws.cos = Array.isArray(m.cos)
        ? m.cos.slice(0, 40).map((c) => clean(c, 64)).filter(Boolean)
        : [];
      ws.ped = clean(m.ped, 64);
      ws.cfg = {};
      if (m.cfg && typeof m.cfg === 'object' && JSON.stringify(m.cfg).length <= 3000) ws.cfg = m.cfg;

      const cfgKeys = ws.cfg && typeof ws.cfg === 'object' ? Object.keys(ws.cfg).join(',') : '';
      console.log('[NARCISO DEBUG] STATE accepted name=' + ws.name +
        ' cos=' + ws.cos.length + ' ped=' + (ws.ped || '(empty)') +
        ' cfgKeys=' + (cfgKeys || '(none)'));
      broadcast(ws, Object.assign({ t: 'state', online: byName.size }, publicState(ws)));
      return;
    }

    if (m.t === 'emote') {
      const emoteId = clean(m.id, 64);
      console.log('[NARCISO DEBUG] EMOTE accepted name=' + ws.name + ' id=' + (emoteId || '(empty)'));
      broadcast(ws, { t: 'emote', name: ws.name, id: emoteId });
    }
  });

  ws.on('close', () => {
    if (ws.name && byName.get(ws.name.toLowerCase()) === ws) {
      byName.delete(ws.name.toLowerCase());
      console.log('[NARCISO DEBUG] LEAVE name=' + ws.name + ' online=' + byName.size);
      broadcast(ws, { t: 'leave', name: ws.name, online: byName.size });
    }
  });

  ws.on('error', () => {});
});

setInterval(() => {
  for (const ws of wss.clients) ws.bucket = 30;
}, 1000);

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  }
}, 30000);

server.listen(PORT, () => console.log('Narciso server escuchando en el puerto ' + PORT));
