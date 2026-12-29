import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import zlib from 'node:zlib';
import { WebSocketServer } from 'ws';

const PORT = process.env.PORT || 10000;
const DIR = path.join(import.meta.dirname, 'public');
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8' };
const files = new Map();
for (const f of fs.readdirSync(DIR)) {
  const type = TYPES[path.extname(f)];
  if (!type) continue;
  const raw = fs.readFileSync(path.join(DIR, f));
  files.set('/' + f, { type, raw, gz: zlib.gzipSync(raw, { level: 9 }), tag: '"' + (await import('node:crypto')).createHash('sha1').update(raw).digest('hex').slice(0, 20) + '"' });
}
files.set('/', files.get('/index.html'));

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/saglik') return res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify({ tamam: true, oda: rooms.size, oyuncu: wss.clients.size }));
  const f = files.get(url.pathname);
  if (!f || (req.method !== 'GET' && req.method !== 'HEAD')) return res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' }).end('Bulunamadı');
  const head = { 'content-type': f.type, etag: f.tag, 'cache-control': 'no-cache', 'x-content-type-options': 'nosniff', vary: 'accept-encoding' };
  if (req.headers['if-none-match'] === f.tag) return res.writeHead(304, head).end();
  const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
  if (gz) head['content-encoding'] = 'gzip';
  const body = gz ? f.gz : f.raw;
  head['content-length'] = body.length;
  res.writeHead(200, head).end(req.method === 'HEAD' ? undefined : body);
});

const rooms = new Map();
const wss = new WebSocketServer({ noServer: true, maxPayload: 65536, perMessageDeflate: false });
let nextId = 1;
const SNAP = 72, ALL = 65;

server.on('upgrade', (req, sock, head) => {
  const url = new URL(req.url, 'http://x'), code = url.searchParams.get('r') || '', mode = url.searchParams.get('m') || '';
  let same = false;
  try { same = new URL(req.headers.origin).host === (req.headers['x-forwarded-host'] || req.headers.host); } catch {}
  if (url.pathname !== '/ws' || !same || !/^[A-Z0-9]{5}$/.test(code)) return sock.destroy();
  wss.handleUpgrade(req, sock, head, ws => enter(ws, code, mode));
});

function enter(ws, code, mode) {
  let room = rooms.get(code);
  if (mode === 'kur' && room) return ws.close(4001, 'kod dolu');
  if (mode === 'gir' && !room) return ws.close(4004, 'oda yok');
  if (!room) rooms.set(code, room = { all: new Set(), host: null });
  const id = Buffer.from((nextId++).toString(36));
  ws.pre = Buffer.concat([Buffer.from([id.length]), id]);
  ws.alive = true; ws.n = 0; ws.t = Date.now();
  room.all.add(ws);
  if (mode === 'kur') room.host = ws;
  ws.send(Buffer.concat([ws.pre, Buffer.from('W')]));
  const put = (to, b, lossy) => { if (to !== ws && to.readyState === 1 && !(lossy && to.bufferedAmount > 131072)) to.send(b); };
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('message', (d, bin) => {
    if (!bin || !d.length) return;
    const now = Date.now();
    if (now - ws.t > 1000) { ws.t = now; ws.n = 0; }
    if (++ws.n > 90) return;
    const b = Buffer.concat([ws.pre, d]), snap = d[0] === SNAP;
    if (snap) room.host = ws;
    if (snap || d[0] === ALL || !room.host) for (const o of room.all) put(o, b, snap);
    else put(room.host, b, false);
  });
  ws.on('close', () => {
    room.all.delete(ws);
    if (room.host === ws) room.host = null;
    if (!room.all.size) { if (rooms.get(code) === room) rooms.delete(code); return; }
    const b = Buffer.concat([ws.pre, Buffer.from('L')]);
    for (const o of room.all) put(o, b, false);
  });
}
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); } }, 20000);

server.listen(PORT, '0.0.0.0', () => console.log('Karantina 34 hazır, port ' + PORT));
process.on('SIGTERM', () => { for (const ws of wss.clients) ws.close(1012); server.close(() => process.exit(0)); setTimeout(() => process.exit(0), 4000); });
