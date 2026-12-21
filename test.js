'use strict';
const http = require('http');
const crypto = require('crypto');
const { spawn } = require('child_process');
const path = require('path');

let passed = 0, failed = 0;
function ok(cond, name) {
  if (cond) { passed++; console.log('  ok   ' + name); }
  else { failed++; console.log('  FAIL ' + name); }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

class Client {
  constructor(port, query, opts = {}) {
    this.msgs = []; this.ctrl = []; this.closed = false; this.closeCode = null;
    this.buf = Buffer.alloc(0); this.waiters = []; this.autoPong = opts.autoPong !== false;
    this.ready = new Promise((resolve, reject) => {
      const req = http.request({
        host: '127.0.0.1', port, path: '/' + query,
        headers: {
          Connection: 'Upgrade', Upgrade: 'websocket', 'Sec-WebSocket-Version': '13',
          'Sec-WebSocket-Key': (this.key = crypto.randomBytes(16).toString('base64')),
        },
      });
      req.on('upgrade', (res, socket, head) => {
        const exp = crypto.createHash('sha1').update(this.key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
        this.acceptOk = res.headers['sec-websocket-accept'] === exp;
        this.socket = socket;
        socket.on('data', (d) => this._data(d));
        socket.on('close', () => { this.closed = true; this._wake(); });
        socket.on('error', () => {});
        if (head.length) this._data(head);
        resolve(this);
      });
      req.on('response', (res) => { this.status = res.statusCode; resolve(this); });
      req.on('error', reject);
      req.end();
    });
  }
  _data(d) {
    this.buf = Buffer.concat([this.buf, d]);
    for (;;) {
      const b = this.buf;
      if (b.length < 2) return;
      const op = b[0] & 15; let len = b[1] & 127; let off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
      if (b.length < off + len) return;
      const p = b.subarray(off, off + len); this.buf = b.subarray(off + len);
      if (op === 1) { this.msgs.push(p.toString()); }
      else if (op === 2) { this.msgs.push(Buffer.from(p)); }
      else if (op === 8) { this.closeCode = p.length >= 2 ? p.readUInt16BE(0) : 1005; this.ctrl.push({ op, p: Buffer.from(p) }); this.sendRaw(8, p); }
      else if (op === 9) { this.ctrl.push({ op, p: Buffer.from(p) }); if (this.autoPong) this.sendRaw(10, p); }
      else if (op === 10) { this.ctrl.push({ op, p: Buffer.from(p) }); }
      this._wake();
    }
  }
  _wake() { const w = this.waiters; this.waiters = []; w.forEach((f) => f()); }
  async waitFor(pred, ms = 3000) {
    const end = Date.now() + ms;
    while (!pred()) {
      const left = end - Date.now();
      if (left <= 0) return false;
      await new Promise((r) => { this.waiters.push(r); setTimeout(r, left); });
    }
    return true;
  }
  async next(ms = 3000) {
    const got = await this.waitFor(() => this.msgs.length > 0, ms);
    return got ? this.msgs.shift() : undefined;
  }
  async nextJson(ms) { const m = await this.next(ms); return m === undefined ? undefined : JSON.parse(m); }
  // build a masked frame
  static frame(op, payload, { fin = true, lenMode = 'auto' } = {}) {
    const mask = crypto.randomBytes(4); const len = payload.length;
    let head;
    if (lenMode === '64' || (lenMode === 'auto' && len > 65535)) {
      head = Buffer.alloc(10); head[1] = 0x80 | 127; head.writeBigUInt64BE(BigInt(len), 2);
    } else if (lenMode === '16' || (lenMode === 'auto' && len > 125)) {
      head = Buffer.alloc(4); head[1] = 0x80 | 126; head.writeUInt16BE(len, 2);
    } else { head = Buffer.alloc(2); head[1] = 0x80 | len; }
    head[0] = (fin ? 0x80 : 0) | op;
    const body = Buffer.from(payload); for (let i = 0; i < len; i++) body[i] ^= mask[i & 3];
    return Buffer.concat([head, mask, body]);
  }
  sendRaw(op, payload, o) { if (!this.socket.destroyed) this.socket.write(Client.frame(op, payload, o)); }
  text(s, o) { this.sendRaw(1, Buffer.from(s), o); }
  bin(b, o) { this.sendRaw(2, b, o); }
  close() { try { this.socket.destroy(); } catch (_) {} }
}

function get(port, p) {
  return new Promise((resolve, reject) => {
    http.get({ host: '127.0.0.1', port, path: p }, (res) => {
      let d = ''; res.on('data', (c) => (d += c)); res.on('end', () => resolve({ status: res.statusCode, body: d }));
    }).on('error', reject);
  });
}

async function main() {
  const child = spawn(process.execPath, [path.join(__dirname, 'server.js')], {
    env: Object.assign({}, process.env, { PORT: '0', PING_MS: '300', DEAD_MS: '1500' }),
  });
  child.stderr.on('data', (d) => process.stderr.write(d));
  const port = await new Promise((resolve, reject) => {
    child.stdout.on('data', (d) => { const m = /listening on (\d+)/.exec(d.toString()); if (m) resolve(Number(m[1])); });
    child.on('exit', () => reject(new Error('server exited')));
    setTimeout(() => reject(new Error('server start timeout')), 5000);
  });
  console.log('server on port', port);
  const open = [];
  const mk = async (q, o) => { const c = await new Client(port, q, o).ready; open.push(c); return c; };

  try {
    console.log('HTTP');
    let r = await get(port, '/');
    ok(r.status === 200 && r.body === 'NORTHWOOD relay OK', 'GET / -> 200 NORTHWOOD relay OK');
    r = await get(port, '/stats');
    ok(r.status === 200 && JSON.parse(r.body).rooms === 0 && JSON.parse(r.body).waiting === 0, 'GET /stats -> {rooms:0,waiting:0}');

    console.log('Rooms');
    const a = await mk('?room=abcd');
    ok(a.acceptOk, 'handshake Sec-WebSocket-Accept valid');
    let j = await a.nextJson();
    ok(j && j.t === 'sys' && j.e === 'joined' && j.n === 1 && j.count === 1, 'A joined n=1 count=1');
    const b = await mk('?room=ABCD');
    j = await b.nextJson();
    ok(j && j.e === 'joined' && j.n === 2 && j.count === 2, 'B joined same room (case-insensitive) n=2 count=2');
    j = await a.nextJson();
    ok(j && j.e === 'peer_joined', 'A got peer_joined');
    r = await get(port, '/stats');
    ok(JSON.parse(r.body).rooms === 1, '/stats shows 1 room');

    a.text('{"hello":"from A"}');
    ok((await b.next()) === '{"hello":"from A"}', 'A -> B text forwarded unchanged');
    b.text('{"hello":"from B"}');
    ok((await a.next()) === '{"hello":"from B"}', 'B -> A text forwarded unchanged');
    const bin = Buffer.from([0, 1, 2, 250, 251, 252]);
    a.bin(bin);
    const gb = await b.next();
    ok(Buffer.isBuffer(gb) && gb.equals(bin), 'binary message forwarded');
    const m200 = 'x'.repeat(200);
    a.text(m200);
    ok((await b.next()) === m200, '200-byte message (16-bit length) forwarded');
    const m10k = 'y'.repeat(10 * 1024);
    b.text(m10k);
    ok((await a.next()) === m10k, '10 KB message forwarded');
    const m64 = 'z'.repeat(1000);
    a.text(m64, { lenMode: '64' });
    ok((await b.next()) === m64, 'frame with 64-bit length header parsed');
    // fragmentation with an interleaved ping
    a.sendRaw(1, Buffer.from('frag'), { fin: false });
    a.sendRaw(9, Buffer.from('mid'));
    a.sendRaw(0, Buffer.from('men'), { fin: false });
    a.sendRaw(0, Buffer.from('ted'), { fin: true });
    ok((await b.next()) === 'fragmented', 'fragmented message reassembled + forwarded (with interleaved ping)');
    ok(await a.waitFor(() => a.ctrl.some((c) => c.op === 10 && c.p.toString() === 'mid')), 'pong for interleaved ping');

    console.log('Full room');
    const c = await mk('?room=abcd');
    j = await c.nextJson();
    ok(j && j.e === 'full', 'third socket gets {"e":"full"}');
    ok(await c.waitFor(() => c.closed), 'third socket is closed');
    ok(a.msgs.length === 0 && b.msgs.length === 0, 'full socket did not disturb the pair');

    console.log('Ping/pong');
    a.sendRaw(9, Buffer.from('hi'));
    ok(await a.waitFor(() => a.ctrl.some((x) => x.op === 10 && x.p.toString() === 'hi')), 'client ping -> server pong (same payload)');
    ok(await a.waitFor(() => a.ctrl.some((x) => x.op === 9)), 'server sends periodic ping');

    console.log('Leave');
    a.sendRaw(8, Buffer.from([0x03, 0xe8]));
    ok(await a.waitFor(() => a.closed), 'A close handshake completes');
    j = await b.nextJson();
    ok(j && j.e === 'peer_left', 'B got peer_left');
    const a2 = await mk('?room=ABCD');
    j = await a2.nextJson();
    ok(j && j.e === 'joined' && j.n === 1 && j.count === 2, 'rejoiner takes the free slot n=1 count=2');
    j = await b.nextJson();
    ok(j && j.e === 'peer_joined', 'B got peer_joined for rejoiner');
    a2.close(); b.close();
    await sleep(200);
    r = await get(port, '/stats');
    ok(JSON.parse(r.body).rooms === 0, 'empty room deleted');

    console.log('Size / rate limits');
    const s1 = await mk('?room=SIZE1'); await s1.nextJson();
    const s2 = await mk('?room=SIZE1'); await s2.nextJson(); await s1.nextJson();
    s1.text('k'.repeat(16 * 1024));
    ok((await s2.next()) === 'k'.repeat(16 * 1024), 'exactly 16 KB message forwarded');
    s1.text('q'.repeat(20 * 1024));
    ok(await s1.waitFor(() => s1.closed), '20 KB message -> sender closed');
    ok(s1.closeCode === 1009, 'close code 1009 (message too big)');
    j = await s2.nextJson();
    ok(j && j.e === 'peer_left', 'peer got peer_left after oversize drop');
    ok(s2.msgs.length === 0, '20 KB message was NOT forwarded');
    const s3 = await mk('?room=SIZE1'); await s3.nextJson(); await s2.nextJson();
    s3.text('w'.repeat(70000));
    ok(await s3.waitFor(() => s3.closed), '70000-byte (64-bit sized) message -> closed');
    s2.close(); s3.close();

    const r1 = await mk('?room=RATE1'); await r1.nextJson();
    const r2 = await mk('?room=RATE1'); await r2.nextJson(); await r1.nextJson();
    for (let i = 0; i < 100; i++) r1.text('m' + i);
    await sleep(500);
    ok(r2.msgs.length > 0 && r2.msgs.length <= 31, `rate limit drops extras (got ${r2.msgs.length}/100)`);
    r1.close(); r2.close();

    console.log('Quick match');
    const q1 = await mk('?quick=1');
    j = await q1.nextJson();
    ok(j && j.e === 'joined' && j.n === 1 && j.count === 1, 'Q1 waiting: joined n=1 count=1');
    r = await get(port, '/stats');
    ok(JSON.parse(r.body).waiting === 1, '/stats waiting=1');
    const q2 = await mk('?quick=1');
    j = await q2.nextJson();
    ok(j && j.e === 'joined' && j.n === 2 && j.count === 2, 'Q2 paired: n=2 count=2');
    j = await q1.nextJson();
    ok(j && j.e === 'peer_joined', 'Q1 got peer_joined');
    q1.text('qa'); ok((await q2.next()) === 'qa', 'quick pair: Q1 -> Q2');
    q2.text('qb'); ok((await q1.next()) === 'qb', 'quick pair: Q2 -> Q1');
    r = await get(port, '/stats');
    ok(JSON.parse(r.body).waiting === 0, '/stats waiting=0 after pairing');
    const q3 = await mk('?quick=1');
    j = await q3.nextJson();
    ok(j && j.e === 'joined' && j.n === 1 && j.count === 1, 'Q3 waits (new queue entry)');
    q3.close(); await sleep(200);
    r = await get(port, '/stats');
    ok(JSON.parse(r.body).waiting === 0, 'disconnected waiter removed from queue');
    q1.close(); q2.close();

    console.log('Bad requests / dead sockets');
    const bad = await new Client(port, '?room=ab').ready;
    ok(bad.status === 400, 'invalid room code -> HTTP 400');
    const dead = await mk('?room=DEAD1', { autoPong: false });
    await dead.nextJson();
    ok(await dead.waitFor(() => dead.closed, 4000), 'socket that never answers pings is dropped');
  } catch (e) {
    failed++; console.log('  FAIL exception: ' + (e && e.stack || e));
  }
  open.forEach((c) => c.close());
  child.kill();
  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
}
main();
