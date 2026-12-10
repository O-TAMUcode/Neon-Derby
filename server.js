// ネオン・ダービー online server — no dependencies, Node 18+
// Serves index.html and relays live events (Server-Sent Events) between players.
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 3000;
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, 'data.json');
const JP_BASE = 500;
const INDEX = path.join(__dirname, 'index.html');

/* ---------- storage (JSON file; on Render's free plan it resets on restart/redeploy) ---------- */
let store = { players: {}, jp: { base: 0, lastNick: null, lastPot: 0, at: 0 } };
try { const s = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')); if (s && s.players) store = Object.assign(store, s); } catch (e) {}
let saveTimer = null;
function saveSoon() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    fs.writeFile(DATA_FILE + '.tmp', JSON.stringify(store), err => { if (!err) fs.rename(DATA_FILE + '.tmp', DATA_FILE, () => {}); });
  }, 2000);
}

/* ---------- helpers ---------- */
const ID_RE = /^[a-f0-9]{16,48}$/;
const clean = (s, n = 12) => String(s == null ? '' : s).replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, n);
const num = (v, lo, hi, d = 0) => { const x = Number(v); return Number.isFinite(x) ? Math.min(hi, Math.max(lo, x)) : d; };
function sumContrib() { let t = 0; for (const p of Object.values(store.players)) t += p.contrib || 0; return t; }
function jpPayload() { return { pot: Math.max(JP_BASE, Math.round(JP_BASE + sumContrib() - (store.jp.base || 0))), lastNick: store.jp.lastNick, lastPot: store.jp.lastPot, at: store.jp.at }; }
function playersPayload() {
  return Object.entries(store.players)
    .map(([id, p]) => ({ id, nick: p.nick, medals: p.medals, contrib: p.contrib }))
    .sort((a, b) => b.medals - a.medals).slice(0, 20);
}

/* ---------- live connections ---------- */
const clients = new Map();      // res -> uid
const presence = new Map();     // uid -> { p, conns }
function send(res, ev, data) { try { res.write(`event: ${ev}\ndata: ${JSON.stringify(data)}\n\n`); } catch (e) {} }
function broadcast(ev, data) { for (const res of clients.keys()) send(res, ev, data); }
function peersList() { return [...presence].filter(([, v]) => v.conns > 0).slice(0, 100).map(([peer, v]) => ({ peer, presence: v.p })); }
const throttles = {};
function throttled(key, ms, fn) {
  if (throttles[key]) { throttles[key].pending = true; return; }
  fn(); throttles[key] = { pending: false };
  setTimeout(() => { const t = throttles[key]; delete throttles[key]; if (t.pending) throttled(key, ms, fn); }, ms);
}
const pushPeers = () => throttled('peers', 300, () => broadcast('peers', peersList()));
const pushPlayers = () => throttled('players', 800, () => { broadcast('players', playersPayload()); broadcast('jp', jpPayload()); });
setInterval(() => { for (const res of clients.keys()) { try { res.write(': ping\n\n'); } catch (e) {} } }, 25000);

/* ---------- http ---------- */
function json(res, code, obj) { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)); }
function readBody(req) {
  return new Promise((resolve, reject) => {
    let b = ''; req.on('data', c => { b += c; if (b.length > 8192) { reject(new Error('too large')); req.destroy(); } });
    req.on('end', () => { try { resolve(JSON.parse(b || '{}')); } catch (e) { reject(e); } });
  });
}
const rate = new Map();
function limited(uid) { const now = Date.now(); const r = rate.get(uid) || { t: now, n: 0 }; if (now - r.t > 1000) { r.t = now; r.n = 0; } r.n++; rate.set(uid, r); return r.n > 30; }

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  const p = url.pathname;
  try {
    if (req.method === 'GET' && (p === '/' || p === '/index.html')) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      return fs.createReadStream(INDEX).pipe(res);
    }
    if (p === '/api/ping') return json(res, 200, { ok: true, now: Date.now() });

    if (req.method === 'GET' && p === '/api/events') {
      const uid = url.searchParams.get('uid');
      if (!ID_RE.test(uid || '')) return json(res, 400, { error: 'bad uid' });
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', 'Connection': 'keep-alive', 'X-Accel-Buffering': 'no' });
      res.write('retry: 3000\n\n');
      clients.set(res, uid);
      const pr = presence.get(uid) || { p: {}, conns: 0 }; pr.conns++; presence.set(uid, pr);
      send(res, 'peers', peersList()); send(res, 'players', playersPayload()); send(res, 'jp', jpPayload());
      pushPeers();
      req.on('close', () => { clients.delete(res); const v = presence.get(uid); if (v) { v.conns--; if (v.conns <= 0) presence.delete(uid); } pushPeers(); });
      return;
    }

    if (req.method === 'GET' && p === '/api/me') {
      const uid = url.searchParams.get('uid'), token = url.searchParams.get('token');
      const pl = store.players[uid];
      if (!pl || pl.token !== token) return json(res, 200, { player: null });
      const { token: _t, ...pub } = pl; return json(res, 200, { player: pub });
    }

    if (req.method === 'POST') {
      const b = await readBody(req);
      const uid = String(b.uid || '');
      if (!ID_RE.test(uid)) return json(res, 400, { error: 'bad uid' });
      if (limited(uid)) return json(res, 429, { error: 'slow down' });

      if (p === '/api/presence') {
        const pr = presence.get(uid) || { p: {}, conns: 0 };
        pr.p = { nick: clean(b.nick) || 'プレイヤー', medals: Math.floor(num(b.medals, 0, 1e9)), bet: Math.floor(num(b.bet, 0, 1e6)), r: Math.floor(num(b.r, 0, 1e12)) };
        presence.set(uid, pr); pushPeers();
        return json(res, 200, { ok: true });
      }
      if (p === '/api/emit') {
        const topic = String(b.topic || '');
        if (!['bet', 'cheer', 'win'].includes(topic)) return json(res, 400, { error: 'bad topic' });
        const d = b.data && typeof b.data === 'object' ? b.data : {};
        let data;
        if (topic === 'bet') data = { r: Math.floor(num(d.r, 0, 1e12)), k: String(d.k || '').slice(0, 8), a: Math.floor(num(d.a, 0, 99)) };
        else if (topic === 'cheer') data = { i: Math.floor(num(d.i, 0, 9)) };
        else data = { p: Math.floor(num(d.p, 0, 1e7)), jp: d.jp ? 1 : 0 };
        broadcast('msg', { topic, data, peer: uid });
        return json(res, 200, { ok: true });
      }
      if (p === '/api/player') {
        const token = String(b.token || '');
        const cur = store.players[uid];
        if (cur && cur.token !== token) return json(res, 403, { error: 'not yours' });
        if (!cur && Object.keys(store.players).length >= 5000) return json(res, 507, { error: 'full' });
        store.players[uid] = {
          token, nick: clean(b.nick) || 'プレイヤー',
          medals: Math.floor(num(b.medals, 0, 1e9)), contrib: Math.floor(num(b.contrib, 0, 1e9)),
          zeroAt: b.zeroAt == null ? null : num(b.zeroAt, 0, 1e15, null), updatedAt: Date.now(),
        };
        saveSoon(); pushPlayers();
        return json(res, 200, { ok: true });
      }
      if (p === '/api/jackpot') {
        const cur = store.players[uid];
        if (!cur || cur.token !== String(b.token || '')) return json(res, 403, { error: 'not yours' });
        const pot = jpPayload().pot;
        store.jp = { base: sumContrib(), lastNick: clean(b.nick) || cur.nick, lastPot: pot, at: Date.now() };
        saveSoon(); broadcast('jp', jpPayload());
        return json(res, 200, { pot });
      }
    }
    json(res, 404, { error: 'not found' });
  } catch (e) {
    json(res, 400, { error: 'bad request' });
  }
});
server.listen(PORT, () => console.log(`ネオン・ダービー: http://localhost:${PORT}`));
