'use strict';
/**
 * RoolChat server: static hosting + WebSocket signaling + matchmaking.
 * Видео/аудио идут напрямую P2P (WebRTC), сервер видит только сигналы.
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = +process.env.PORT || 8080;
const TRUST_PROXY = process.env.TRUST_PROXY === '1';
const STUN = (process.env.STUN_URLS || 'stun:stun.l.google.com:19302,stun:stun.cloudflare.com:3478').split(',');
const TURN_URL = process.env.TURN_URL || '';       // например turn:turn.example.com:3478
const TURN_SECRET = process.env.TURN_SECRET || ''; // тот же, что static-auth-secret у coturn
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').filter(Boolean);
const TAG_WAIT_MS = 5000;      // сколько ждём совпадения по тегам, потом ищем любого
const REPORT_LIMIT = 3;        // жалоб до временного бана
const BAN_MS = 60 * 60 * 1000;
const PUB = path.join(__dirname, '..', 'public');

/* ---------- статика (кэш в памяти + gzip) ---------- */
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.svg': 'image/svg+xml',
  '.webmanifest': 'application/manifest+json', '.png': 'image/png', '.ico': 'image/x-icon' };
const files = new Map();
function loadStatic() {
  for (const f of fs.readdirSync(PUB)) {
    const buf = fs.readFileSync(path.join(PUB, f));
    const ext = path.extname(f);
    files.set('/' + f, { type: MIME[ext] || 'application/octet-stream', buf,
      gz: /html|js|svg|manifest/.test(ext) ? zlib.gzipSync(buf, { level: 9 }) : null,
      etag: '"' + crypto.createHash('md5').update(buf).digest('hex') + '"' });
  }
  files.set('/', files.get('/index.html'));
}
loadStatic();

const SEC = {
  'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'no-referrer',
  'Permissions-Policy': 'camera=(self), microphone=(self), geolocation=()',
  'Content-Security-Policy': "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; media-src 'self' blob:; connect-src 'self' ws: wss:; frame-ancestors 'none'"
};

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ ok: true, online: wss.clients.size, waiting: queue.length, pairs: pairs() }));
  }
  const f = files.get(url);
  if (!f) { res.writeHead(404, SEC); return res.end('Not found'); }
  const h = { ...SEC, 'Content-Type': f.type, ETag: f.etag, 'Cache-Control': url === '/sw.js' || url === '/' || url === '/index.html' ? 'no-cache' : 'public, max-age=86400' };
  if (req.headers['if-none-match'] === f.etag) { res.writeHead(304, h); return res.end(); }
  if (f.gz && /gzip/.test(req.headers['accept-encoding'] || '')) { h['Content-Encoding'] = 'gzip'; res.writeHead(200, h); return res.end(f.gz); }
  res.writeHead(200, h); res.end(f.buf);
});

/* ---------- состояние ---------- */
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024, perMessageDeflate: false,
  verifyClient: ({ origin }) => !ALLOWED_ORIGINS.length || !origin || ALLOWED_ORIGINS.includes(origin) });
let queue = [];                 // ожидающие
const bans = new Map();         // ipHash -> until
const reports = new Map();      // ipHash -> [timestamps]
const pairs = () => Math.floor([...wss.clients].filter(c => c.peer).length / 2);
const hashIp = ip => crypto.createHash('sha256').update(String(ip)).digest('hex').slice(0, 16);
const send = (c, o) => { if (c && c.readyState === 1) c.send(JSON.stringify(o)); };

function iceServers() {
  const list = [{ urls: STUN }];
  if (TURN_URL && TURN_SECRET) { // временные учётки по схеме coturn use-auth-secret
    const username = String(Math.floor(Date.now() / 1000) + 6 * 3600) + ':' + crypto.randomBytes(4).toString('hex');
    const credential = crypto.createHmac('sha1', TURN_SECRET).update(username).digest('base64');
    list.push({ urls: [TURN_URL, TURN_URL + '?transport=tcp'], username, credential });
  }
  return list;
}

function leave(c, notify = true) {
  queue = queue.filter(q => q !== c);
  const p = c.peer;
  if (p) {
    c.peer = p.peer = null; c.pid = p.pid = null;
    if (notify) send(p, { type: 'partner_left' });
  }
  c.state = 'idle';
}

/* ---------- подбор собеседника ---------- */
function compatible(a, b, now) {
  if (a === b || a.recent.has(b.uid) || b.recent.has(a.uid)) return -1;
  const common = a.tags.filter(t => b.tags.includes(t)).length;
  if (common > 0) return 10 + common;
  if (!a.tags.length || !b.tags.length || now - a.since > TAG_WAIT_MS || now - b.since > TAG_WAIT_MS) return 1;
  return -1;
}
function pump() {
  const now = Date.now();
  queue = queue.filter(c => c.readyState === 1);
  for (let i = 0; i < queue.length; i++) {
    const a = queue[i]; let best = -1, bs = 0;
    for (let j = 0; j < queue.length; j++) { const s = compatible(a, queue[j], now); if (s > bs) { bs = s; best = j; } }
    if (best < 0) continue;
    const b = queue[best];
    queue = queue.filter(q => q !== a && q !== b);
    const pid = crypto.randomBytes(6).toString('hex');
    a.peer = b; b.peer = a; a.pid = b.pid = pid; a.state = b.state = 'chat';
    a.recent.add(b.uid); b.recent.add(a.uid);
    if (a.recent.size > 20) a.recent.delete(a.recent.values().next().value);
    if (b.recent.size > 20) b.recent.delete(b.recent.values().next().value);
    const common = a.tags.filter(t => b.tags.includes(t));
    const [newer, older] = a.since > b.since ? [a, b] : [b, a]; // оффер шлёт тот, кто пришёл позже
    send(newer, { type: 'matched', pid, initiator: true, common });
    send(older, { type: 'matched', pid, initiator: false, common });
    return pump();
  }
}
setInterval(pump, 1000);

/* ---------- соединения ---------- */
let uidSeq = 0;
wss.on('connection', (ws, req) => {
  const ip = (TRUST_PROXY && req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  ws.ip = hashIp(ip); ws.uid = ++uidSeq; ws.recent = new Set(); ws.tags = []; ws.state = 'idle';
  ws.alive = true; ws.tokens = 80; ws.peer = null;
  if ((bans.get(ws.ip) || 0) > Date.now()) { send(ws, { type: 'banned' }); return ws.close(); }
  ws.on('pong', () => { ws.alive = true; });
  send(ws, { type: 'hello', iceServers: iceServers(), online: wss.clients.size });

  ws.on('message', raw => {
    if (--ws.tokens < 0) return;                 // rate limit
    let d; try { d = JSON.parse(raw); } catch { return; }
    if (!d || typeof d.type !== 'string') return;
    switch (d.type) {
      case 'find':
        leave(ws, true);
        ws.tags = (Array.isArray(d.tags) ? d.tags : []).slice(0, 5)
          .map(t => String(t).toLowerCase().trim().slice(0, 24)).filter(Boolean);
        ws.state = 'wait'; ws.since = Date.now(); queue.push(ws);
        send(ws, { type: 'waiting' }); pump(); break;
      case 'stop': leave(ws, true); break;
      case 'offer': case 'answer': case 'candidate':
        if (ws.peer && d.pid === ws.pid) send(ws.peer, { type: d.type, sdp: d.sdp, candidate: d.candidate });
        break;
      case 'chat':
        if (ws.peer && d.pid === ws.pid && typeof d.text === 'string' && d.text.trim())
          send(ws.peer, { type: 'chat', text: d.text.trim().slice(0, 500) });
        break;
      case 'typing':
        if (ws.peer && d.pid === ws.pid) send(ws.peer, { type: 'typing' });
        break;
      case 'report': {
        if (!ws.peer || d.pid !== ws.pid) break;
        const k = ws.peer.ip, now = Date.now();
        const arr = (reports.get(k) || []).filter(t => now - t < BAN_MS); arr.push(now); reports.set(k, arr);
        if (arr.length >= REPORT_LIMIT) { bans.set(k, now + BAN_MS); const p = ws.peer; leave(ws, false); send(p, { type: 'banned' }); p.close(); }
        else { leave(ws, true); }
        break; }
    }
  });
  ws.on('close', () => leave(ws, true));
  ws.on('error', () => {});
});

setInterval(() => { for (const ws of wss.clients) { ws.tokens = Math.min(80, ws.tokens + 20); if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); } }, 5000);
setInterval(() => { const m = JSON.stringify({ type: 'stats', online: wss.clients.size, waiting: queue.length });
  for (const c of wss.clients) if (c.readyState === 1) c.send(m); }, 3000);
setInterval(() => { const n = Date.now(); for (const [k, v] of bans) if (v < n) bans.delete(k); }, 600000);

if (require.main === module) server.listen(PORT, () => console.log(`RoolChat on :${PORT}`));
module.exports = { server, wss };
