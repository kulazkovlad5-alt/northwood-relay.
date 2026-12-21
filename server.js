'use strict';
// NORTHWOOD relay: tiny dependency-free WebSocket relay for 2-player games.
// Node.js built-ins only. Stores nothing on disk; everything lives in memory.
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT !== undefined ? Number(process.env.PORT) : 8080;
const MAX_MSG = 16 * 1024;                       // max message size (bytes)
const RATE_LIMIT = 30;                           // msgs per second per socket
const PING_MS = Number(process.env.PING_MS) || 25000;
const DEAD_MS = Number(process.env.DEAD_MS) || 60000;
const ROOM_IDLE_MS = Number(process.env.ROOM_IDLE_MS) || 3600 * 1000;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

const rooms = new Map();   // code -> { slots: [sock|null, sock|null], last: ms }
let quickQueue = [];       // sockets waiting for a quick match

// ---------- frame helpers ----------
function makeFrame(op, payload) {
  payload = payload || Buffer.alloc(0);
  const len = payload.length;
  let head;
  if (len < 126) {
    head = Buffer.from([0x80 | op, len]);
  } else if (len < 65536) {
    head = Buffer.alloc(4);
    head[0] = 0x80 | op; head[1] = 126; head.writeUInt16BE(len, 2);
  } else {
    head = Buffer.alloc(10);
    head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([head, payload]);
}

function rawSend(sock, buf) {
  if (sock.destroyed || !sock.writable) return;
  try { sock.write(buf); } catch (_) { /* ignore */ }
}
function sendText(sock, str) { rawSend(sock, makeFrame(1, Buffer.from(str, 'utf8'))); }
function sendSys(sock, obj) { sendText(sock, JSON.stringify(Object.assign({ t: 'sys' }, obj))); }

function closeSock(sock, code, reason) {
  if (sock._closing) return;
  sock._closing = true;
  const r = Buffer.from(reason || '', 'utf8');
  const p = Buffer.alloc(2 + r.length);
  p.writeUInt16BE(code || 1000, 0); r.copy(p, 2);
  rawSend(sock, makeFrame(8, p));
  try { sock.end(); } catch (_) { /* ignore */ }
  setTimeout(() => { try { sock.destroy(); } catch (_) {} }, 2000).unref();
}

// ---------- rooms ----------
function peerOf(sock) {
  const room = sock._room;
  if (!room) return null;
  const other = room.slots[0] === sock ? room.slots[1] : room.slots[0];
  return other && !other.destroyed ? other : null;
}

function joinRoom(sock, code) {
  let room = rooms.get(code);
  if (!room) { room = { code, slots: [null, null], last: Date.now() }; rooms.set(code, room); }
  const idx = room.slots[0] ? (room.slots[1] ? -1 : 1) : 0;
  if (idx < 0) {
    sendSys(sock, { e: 'full' });
    closeSock(sock, 1000, 'full');
    return false;
  }
  room.slots[idx] = sock;
  room.last = Date.now();
  sock._room = room;
  const count = room.slots.filter(Boolean).length;
  sendSys(sock, { e: 'joined', n: idx + 1, count });
  const other = peerOf(sock);
  if (other) sendSys(other, { e: 'peer_joined' });
  return true;
}

function leave(sock) {
  quickQueue = quickQueue.filter((s) => s !== sock);
  const room = sock._room;
  if (!room) return;
  sock._room = null;
  const i = room.slots.indexOf(sock);
  if (i >= 0) room.slots[i] = null;
  const other = room.slots[0] || room.slots[1];
  if (other) sendSys(other, { e: 'peer_left' });
  else rooms.delete(room.code);
}

function quickJoin(sock) {
  while (quickQueue.length) {
    const w = quickQueue.shift();
    if (w.destroyed || w._closing) continue;
    const code = '~' + crypto.randomBytes(6).toString('hex');
    // waiter first (slot 1), then newcomer (slot 2)
    const room = { code, slots: [w, null], last: Date.now() };
    rooms.set(code, room);
    w._room = room;
    sock._room = room;
    room.slots[1] = sock;
    sendSys(sock, { e: 'joined', n: 2, count: 2 });
    sendSys(w, { e: 'peer_joined' });
    return;
  }
  quickQueue.push(sock);
  sendSys(sock, { e: 'joined', n: 1, count: 1 });
}

// ---------- websocket connection ----------
function onMessage(sock, op, data) {
  const now = Date.now();
  if (now - sock._rateStart >= 1000) { sock._rateStart = now; sock._rateCount = 0; }
  if (++sock._rateCount > RATE_LIMIT) return;          // drop extras
  const room = sock._room;
  if (!room) return;
  room.last = now;
  const other = peerOf(sock);
  if (other) rawSend(other, makeFrame(op, data));
}

function onFrameData(sock, chunk) {
  if (sock._closing) return;
  sock._buf = sock._buf.length ? Buffer.concat([sock._buf, chunk]) : chunk;
  sock._seen = Date.now();
  for (;;) {
    const b = sock._buf;
    if (b.length < 2) return;
    const fin = (b[0] & 0x80) !== 0;
    const op = b[0] & 0x0f;
    if (b[0] & 0x70) return closeSock(sock, 1002, 'rsv');
    const masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f;
    let off = 2;
    if (len === 126) {
      if (b.length < 4) return;
      len = b.readUInt16BE(2); off = 4;
    } else if (len === 127) {
      if (b.length < 10) return;
      const big = b.readBigUInt64BE(2);
      if (big > BigInt(MAX_MSG)) return closeSock(sock, 1009, 'too big');
      len = Number(big); off = 10;
    }
    if (!masked) return closeSock(sock, 1002, 'unmasked');
    const isCtrl = op >= 8;
    if (isCtrl && (len > 125 || !fin)) return closeSock(sock, 1002, 'bad control');
    if (len > MAX_MSG) return closeSock(sock, 1009, 'too big');
    if (b.length < off + 4 + len) return;               // need more bytes
    const mask = b.subarray(off, off + 4);
    const payload = Buffer.from(b.subarray(off + 4, off + 4 + len));
    for (let i = 0; i < len; i++) payload[i] ^= mask[i & 3];
    sock._buf = b.subarray(off + 4 + len);

    if (op === 8) {                                     // close
      closeSock(sock, payload.length >= 2 ? payload.readUInt16BE(0) : 1000);
      return;
    } else if (op === 9) {                              // ping -> pong
      rawSend(sock, makeFrame(10, payload));
    } else if (op === 10) {                             // pong
      /* liveness already recorded */
    } else if (op === 1 || op === 2) {
      if (sock._frag) return closeSock(sock, 1002, 'protocol');
      if (fin) onMessage(sock, op, payload);
      else sock._frag = { op, chunks: [payload], size: len };
    } else if (op === 0) {
      const f = sock._frag;
      if (!f) return closeSock(sock, 1002, 'protocol');
      f.size += len;
      if (f.size > MAX_MSG) return closeSock(sock, 1009, 'too big');
      f.chunks.push(payload);
      if (fin) { sock._frag = null; onMessage(sock, f.op, Buffer.concat(f.chunks)); }
    } else {
      return closeSock(sock, 1002, 'bad opcode');
    }
  }
}

// ---------- рейтинг (лидерборд) ----------
// Игроки без аккаунтов: ключ - короткий ID, который игра создаёт на устройстве.
// Данные лежат в файле DATA_DIR/top.json. На бесплатном Render диск стирается при перезапуске -
// для постоянного рейтинга подключи Persistent Disk и укажи DATA_DIR на него (см. README_SERVER.md).
const fs = require('fs');
const pathMod = require('path');
const DATA_DIR = process.env.DATA_DIR || pathMod.join(__dirname, 'data');
const TOP_FILE = pathMod.join(DATA_DIR, 'top.json');
let topDb = {};
try { topDb = JSON.parse(fs.readFileSync(TOP_FILE, 'utf8')); } catch (_) { topDb = {}; }
let topTimer = null;
function saveTop() {
  if (topTimer) return;
  topTimer = setTimeout(() => {
    topTimer = null;
    try {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      fs.writeFileSync(TOP_FILE + '.tmp', JSON.stringify(topDb));
      fs.renameSync(TOP_FILE + '.tmp', TOP_FILE);
    } catch (e) { console.log('top save failed', e.message); }
  }, 500);
  if (topTimer.unref) topTimer.unref();
}
const rate = new Map();
function limited(ip) {
  const now = Date.now();
  const r = rate.get(ip) || { n: 0, t: now };
  if (now - r.t > 60000) { r.n = 0; r.t = now; }
  r.n++; rate.set(ip, r);
  return r.n > 240;
}
function num(v, max) { v = Number(v); return Number.isFinite(v) ? Math.max(0, Math.min(max, Math.floor(v))) : 0; }
function cleanNick(v) { return String(v || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 16) || 'Игрок'; }
function jsonRes(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Content-Type' });
  res.end(JSON.stringify(obj));
}
function topList(limit) {
  return Object.entries(topDb)
    .filter(([, p]) => !p.banned)
    .sort((a, b) => b[1].level - a[1].level || b[1].xp - a[1].xp || b[1].wins - a[1].wins)
    .slice(0, limit)
    .map(([id, p], i) => ({ rank: i + 1, id, nick: p.nick, avatar: p.avatar, frame: p.frame, level: p.level, wins: p.wins }));
}
// ---------- коалиции ----------
// Группа игроков: общий чат и подарки друг другу. Данные - в DATA_DIR/coal.json.
const COAL_FILE = pathMod.join(DATA_DIR, 'coal.json');
let coalDb = { coals: {}, member: {}, inbox: {} };
try { coalDb = Object.assign(coalDb, JSON.parse(fs.readFileSync(COAL_FILE, 'utf8'))); } catch (_) {}
let coalTimer = null;
function saveCoal() {
  if (coalTimer) return;
  coalTimer = setTimeout(() => {
    coalTimer = null;
    try {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      fs.writeFileSync(COAL_FILE + '.tmp', JSON.stringify(coalDb));
      fs.renameSync(COAL_FILE + '.tmp', COAL_FILE);
    } catch (e) { console.log('coal save failed', e.message); }
  }, 500);
  if (coalTimer.unref) coalTimer.unref();
}
const MAX_COAL_MEMBERS = 30;
function cleanId(v) { return String(v || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8); }
function cleanText(v, n) { return String(v || '').replace(/[\u0000-\u001f<>]/g, ' ').trim().slice(0, n); }
function coalView(c) {
  return {
    cid: c.cid, name: c.name, owner: c.owner,
    members: c.members.map((m) => ({ id: m.id, nick: m.nick, level: (topDb[m.id] || {}).level || 0 })),
  };
}
function readBody(req, res, cb) {
  let body = '';
  req.on('data', (d) => { body += d; if (body.length > 4096) req.destroy(); });
  req.on('end', () => {
    let j;
    try { j = JSON.parse(body || '{}'); } catch (_) { return jsonRes(res, 400, { ok: false, error: 'json' }); }
    cb(j);
  });
}
function handleCoal(req, res, path) {
  const q = new URL(req.url, 'http://x').searchParams;
  if (req.method === 'GET' && path === '/api/coal/list') {
    const list = Object.values(coalDb.coals).map((c) => ({ cid: c.cid, name: c.name, count: c.members.length }))
      .sort((a, b) => b.count - a.count).slice(0, 100);
    return jsonRes(res, 200, { ok: true, list });
  }
  if (req.method === 'GET' && path === '/api/coal/info') {
    const id = cleanId(q.get('id'));
    const cid = coalDb.member[id];
    const c = cid && coalDb.coals[cid];
    return jsonRes(res, 200, { ok: true, coal: c ? coalView(c) : null });
  }
  if (req.method === 'GET' && path === '/api/coal/chat') {
    const id = cleanId(q.get('id'));
    const c = coalDb.coals[coalDb.member[id]];
    if (!c) return jsonRes(res, 200, { ok: true, msgs: [], last: 0, coal: false });
    const since = Number(q.get('since')) || 0;
    return jsonRes(res, 200, { ok: true, coal: true, msgs: c.chat.filter((m) => m.n > since), last: c.seq });
  }
  if (req.method === 'GET' && path === '/api/inbox') {
    const id = cleanId(q.get('id'));
    const items = coalDb.inbox[id] || [];
    if (items.length) { delete coalDb.inbox[id]; saveCoal(); }
    return jsonRes(res, 200, { ok: true, items });
  }
  if (req.method !== 'POST') return jsonRes(res, 404, { ok: false, error: 'not_found' });
  return readBody(req, res, (j) => {
    const id = cleanId(j.id);
    if (id.length < 4) return jsonRes(res, 400, { ok: false, error: 'id' });
    const nick = cleanNick(j.nick);
    if (path === '/api/coal/create') {
      if (coalDb.member[id]) return jsonRes(res, 200, { ok: false, error: 'already_in' });
      const name = cleanText(j.name, 18);
      if (name.length < 3) return jsonRes(res, 200, { ok: false, error: 'name' });
      if (Object.values(coalDb.coals).some((c) => c.name.toLowerCase() === name.toLowerCase())) return jsonRes(res, 200, { ok: false, error: 'name_taken' });
      const cid = 'C' + Date.now().toString(36).toUpperCase() + Math.floor(Math.random() * 90 + 10);
      coalDb.coals[cid] = { cid, name, owner: id, members: [{ id, nick }], chat: [], seq: 0 };
      coalDb.member[id] = cid; saveCoal();
      return jsonRes(res, 200, { ok: true, coal: coalView(coalDb.coals[cid]) });
    }
    if (path === '/api/coal/join') {
      if (coalDb.member[id]) return jsonRes(res, 200, { ok: false, error: 'already_in' });
      const c = coalDb.coals[String(j.cid)];
      if (!c) return jsonRes(res, 200, { ok: false, error: 'no_coal' });
      if (c.members.length >= MAX_COAL_MEMBERS) return jsonRes(res, 200, { ok: false, error: 'full' });
      c.members.push({ id, nick }); coalDb.member[id] = c.cid;
      c.chat.push({ n: ++c.seq, id: '', nick: '', text: nick + ' вступил в коалицию', t: Date.now() });
      saveCoal();
      return jsonRes(res, 200, { ok: true, coal: coalView(c) });
    }
    const c = coalDb.coals[coalDb.member[id]];
    if (!c) return jsonRes(res, 200, { ok: false, error: 'not_in' });
    if (path === '/api/coal/leave') {
      c.members = c.members.filter((m) => m.id !== id); delete coalDb.member[id];
      if (c.members.length === 0) delete coalDb.coals[c.cid];
      else {
        if (c.owner === id) c.owner = c.members[0].id;
        c.chat.push({ n: ++c.seq, id: '', nick: '', text: nick + ' покинул коалицию', t: Date.now() });
      }
      saveCoal();
      return jsonRes(res, 200, { ok: true });
    }
    if (path === '/api/coal/say') {
      const text = cleanText(j.text, 200);
      if (!text) return jsonRes(res, 200, { ok: false, error: 'empty' });
      c.chat.push({ n: ++c.seq, id, nick: (c.members.find((m) => m.id === id) || {}).nick || nick, text, t: Date.now() });
      if (c.chat.length > 100) c.chat = c.chat.slice(-100);
      saveCoal();
      return jsonRes(res, 200, { ok: true });
    }
    if (path === '/api/coal/gift') {
      const to = cleanId(j.to);
      const kind = String(j.kind);
      const qty = Math.max(1, Math.min(1000, Math.floor(Number(j.qty) || 0)));
      if (!['smalu', 'radar', 'drone', 'plank'].includes(kind)) return jsonRes(res, 400, { ok: false, error: 'kind' });
      if (to === id || !c.members.some((m) => m.id === to)) return jsonRes(res, 200, { ok: false, error: 'bad_target' });
      const from = (c.members.find((m) => m.id === id) || {}).nick || nick;
      (coalDb.inbox[to] = coalDb.inbox[to] || []).push({ kind, qty, from, t: Date.now() });
      c.chat.push({ n: ++c.seq, id: '', nick: '', text: from + ' подарил ' + ((c.members.find((m) => m.id === to) || {}).nick || '') + ': ' + qty + ' ' + ({ smalu: 'смалу', radar: 'радар', drone: 'дрон', plank: 'досок' })[kind], t: Date.now() });
      saveCoal();
      return jsonRes(res, 200, { ok: true });
    }
    return jsonRes(res, 404, { ok: false, error: 'not_found' });
  });
}

function handleApi(req, res, path) {
  if (req.method === 'OPTIONS') return jsonRes(res, 204, {});
  if (limited(req.socket.remoteAddress || '')) return jsonRes(res, 429, { ok: false, error: 'rate' });
  if (path.startsWith('/api/coal/') || path === '/api/inbox') return handleCoal(req, res, path);
  if (req.method === 'GET' && path === '/api/ping') return jsonRes(res, 200, { ok: true, time: Date.now(), players: Object.keys(topDb).length });
  if (req.method === 'GET' && path === '/api/top') {
    const q = new URL(req.url, 'http://x').searchParams;
    return jsonRes(res, 200, { ok: true, top: topList(Math.max(1, Math.min(1000, Number(q.get('limit')) || 1000))) });
  }
  if (req.method === 'POST' && path === '/api/score') {
    let body = '';
    req.on('data', (d) => { body += d; if (body.length > 4096) req.destroy(); });
    req.on('end', () => {
      let j;
      try { j = JSON.parse(body); } catch (_) { return jsonRes(res, 400, { ok: false, error: 'json' }); }
      const id = String(j.id || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8);
      if (id.length < 4) return jsonRes(res, 400, { ok: false, error: 'id' });
      const old = topDb[id] || { banned: false };
      if (old.banned) return jsonRes(res, 200, { ok: true, banned: true });
      topDb[id] = {
        banned: false, nick: cleanNick(j.nick), avatar: num(j.avatar, 50), frame: num(j.frame, 50),
        level: num(j.level, 999), xp: num(j.xp, 1e12), wins: num(j.wins, 1e6), seen: Date.now(),
      };
      saveTop();
      const better = Object.values(topDb).filter((p) => !p.banned && (p.level > topDb[id].level || (p.level === topDb[id].level && p.xp > topDb[id].xp))).length;
      return jsonRes(res, 200, { ok: true, rank: better + 1 });
    });
    return;
  }
  return jsonRes(res, 404, { ok: false, error: 'not_found' });
}

// ---------- http ----------
const server = http.createServer((req, res) => {
  const path = (req.url || '/').split('?')[0];
  if (path.startsWith('/api/')) return handleApi(req, res, path);
  if ((req.method === 'GET' || req.method === 'HEAD') && path === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    return res.end(req.method === 'HEAD' ? undefined : 'NORTHWOOD relay OK');
  }
  if ((req.method === 'GET' || req.method === 'HEAD') && path === '/stats') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    const body = JSON.stringify({ rooms: rooms.size, waiting: quickQueue.length });
    return res.end(req.method === 'HEAD' ? undefined : body);
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('not found');
});

function reject(socket, status, msg) {
  try { socket.end(`HTTP/1.1 ${status} ${msg}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`); } catch (_) {}
  setTimeout(() => socket.destroy(), 1000).unref();
}

server.on('upgrade', (req, socket, head) => {
  socket.on('error', () => {});
  const key = req.headers['sec-websocket-key'];
  const upg = String(req.headers.upgrade || '').toLowerCase();
  if (!key || upg !== 'websocket' || req.headers['sec-websocket-version'] !== '13') {
    return reject(socket, 400, 'Bad Request');
  }
  let url;
  try { url = new URL(req.url, 'http://x'); } catch (_) { return reject(socket, 400, 'Bad Request'); }
  const quick = url.searchParams.get('quick') === '1';
  let code = (url.searchParams.get('room') || '').toUpperCase();
  if (!quick && !/^[A-Z0-9_-]{4,8}$/.test(code)) return reject(socket, 400, 'Bad Request');

  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`);
  socket.setNoDelay(true);
  socket.setTimeout(0);

  socket._buf = Buffer.alloc(0);
  socket._frag = null;
  socket._room = null;
  socket._closing = false;
  socket._seen = Date.now();
  socket._rateStart = Date.now();
  socket._rateCount = 0;

  const pinger = setInterval(() => {
    if (Date.now() - socket._seen > DEAD_MS) { socket.destroy(); return; }
    rawSend(socket, makeFrame(9, Buffer.alloc(0)));
  }, PING_MS);
  let gone = false;
  const cleanup = () => { if (gone) return; gone = true; clearInterval(pinger); leave(socket); };
  socket.on('close', cleanup);
  socket.on('end', () => { closeSock(socket, 1000); });
  socket.on('error', () => { socket.destroy(); });
  socket.on('data', (d) => onFrameData(socket, d));

  if (quick) quickJoin(socket); else joinRoom(socket, code);
  if (head && head.length) onFrameData(socket, head);
});

// idle room sweeper
setInterval(() => {
  const now = Date.now();
  for (const room of Array.from(rooms.values())) {
    if (now - room.last > ROOM_IDLE_MS) {
      for (const s of room.slots) if (s) closeSock(s, 1001, 'idle');
      rooms.delete(room.code);
    }
  }
}, Math.min(60000, ROOM_IDLE_MS)).unref();

server.listen(PORT, '0.0.0.0', () => {
  console.log(`NORTHWOOD relay listening on ${server.address().port}`);
});
