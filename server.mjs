// Hydro Thunder Tornado online: serves the built game from dist/ and runs race rooms on the websocket path /play. Node only, no packages.
//   node server.mjs [--port 5190] [--dist dist] [--host 0.0.0.0]
import http from 'node:http';
import { createHash, randomBytes, randomInt } from 'node:crypto';
import { createReadStream, realpathSync } from 'node:fs';
import { realpath, stat } from 'node:fs/promises';
import { networkInterfaces } from 'node:os';
import { dirname, extname, join, resolve, sep } from 'node:path';
import { pipeline } from 'node:stream';
import { fileURLToPath } from 'node:url';
const FRIENDS = (process.env.ROOMS_FROM ?? '').toLowerCase().split(',').map(s => s.trim()).filter(Boolean); // pages on other addresses that may use these rooms, e.g. name.github.io

export const DEFAULTS = {
  maxConn: 64, perIp: 12, maxRooms: 16, maxMsg: 16384, rate: 80, burst: 160,
  pingEvery: 5000, idle: 15000, lurk: 180000, // ms: ping, silent link is dead, connection that never joins a room
  goDelay: 6500, loadWait: 25000, loadMax: 90000, grace: 45000, next: 14000, hold: 12000, raceMax: 1600000,
  clockCheck: true // a finish time may not be longer than the time since the start signal
};
const POINTS = [15, 12, 10, 8, 6, 4, 3, 2], SEATS = 8, ABC = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const IN_ROOM = ['leave', 'look', 'ready', 'cup', 'start', 'loaded', 's', 'fin'];
const now = () => Math.round(performance.timeOrigin + performance.now());

// ---------------------------------------------------------------- websocket (RFC 6455)
const frame = (op, data) => {
  const n = data.length, h = n < 126 ? Buffer.from([128 | op, n]) : n < 65536 ? Buffer.from([128 | op, 126, n >> 8, n & 255]) : Buffer.alloc(10);
  if (n >= 65536) { h[0] = 128 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, data]);
};

class Conn {
  constructor(socket, ip, hub) {
    Object.assign(this, { socket, ip, hub, o: hub.o, buf: Buffer.alloc(0), parts: null, size: 0, op: 0, dead: false, room: null, player: null, tokens: hub.o.burst, filled: performance.now(), heard: now(), born: now(), strikes: 0 });
    socket.setNoDelay(true); socket.setTimeout(0);
    socket.on('data', d => { try { this.data(d); } catch (e) { console.error('ws:', e); this.close(1011); } });
    socket.on('error', () => this.drop());
    socket.on('end', () => this.drop());
    socket.on('close', () => this.drop());
  }
  write(op, data, droppable) {
    const s = this.socket; if (this.dead || s.destroyed) return;
    if (s.writableLength > (droppable ? 262144 : 1048576)) { if (!droppable) this.drop(); return; } // a reader that cannot keep up
    s.write(frame(op, data));
  }
  send(msg, droppable) { this.write(1, Buffer.from(JSON.stringify(msg)), droppable); }
  close(code = 1000) {
    if (this.dead) return; const b = Buffer.alloc(2); b.writeUInt16BE(code); this.write(8, b); this.socket.end(); setTimeout(() => this.socket.destroy(), 500).unref(); this.drop();
  }
  drop() { if (this.dead) return; this.dead = true; this.buf = Buffer.alloc(0); this.parts = null; this.socket.end(); setTimeout(() => this.socket.destroy(), 500).unref(); this.hub.gone(this); }
  data(chunk) {
    if (this.dead) return; this.buf = this.buf.length ? Buffer.concat([this.buf, chunk]) : chunk;
    while (!this.dead && this.buf.length >= 2) {
      const b = this.buf, fin = b[0] & 128, op = b[0] & 15, masked = b[1] & 128; let len = b[1] & 127, at = 2;
      if (b[0] & 112 || !masked || ![0, 1, 2, 8, 9, 10].includes(op) || (op > 7 && (!fin || len > 125))) return this.close(1002);
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); at = 4; }
      else if (len === 127) { if (b.length < 10) return; const big = b.readBigUInt64BE(2); if (big > BigInt(this.o.maxMsg)) return this.close(1009); len = Number(big); at = 10; }
      if (len > this.o.maxMsg || (op < 8 && this.size + len > this.o.maxMsg)) return this.close(1009);
      if (b.length < at + 4 + len) return;
      const p = Buffer.from(b.subarray(at + 4, at + 4 + len)); for (let i = 0; i < len; i++) p[i] ^= b[at + (i & 3)];
      this.buf = b.subarray(at + 4 + len);
      // token bucket over frames, so floods of pings or empty fragments count too
      const t = performance.now(); this.tokens = Math.min(this.o.burst, this.tokens + (t - this.filled) / 1000 * this.o.rate); this.filled = t; if (--this.tokens < 0) return this.close(1008);
      this.heard = now();
      if (op === 8) return this.close(len >= 2 ? 1000 : len ? 1002 : 1000);
      if (op === 9) { this.write(10, p); continue; }
      if (op === 10) continue;
      if (op === 0 ? !this.parts : this.parts) return this.close(1002);
      if (op) { this.parts = []; this.op = op; this.size = 0; }
      this.parts.push(p); this.size += len; if (!fin) continue;
      const all = Buffer.concat(this.parts); this.parts = null; this.size = 0;
      let text; try { text = new TextDecoder('utf-8', { fatal: true }).decode(all); } catch { return this.close(1007); }
      this.hub.message(this, text);
    }
  }
}

// ---------------------------------------------------------------- field checks
const int = (v, a, b) => Number.isInteger(v) && v >= a && v <= b;
const num = (v, a, b) => typeof v === 'number' && Number.isFinite(v) && v >= a && v <= b;
const cleanName = v => [...String(typeof v === 'string' ? v : '').slice(0, 200).replace(/\s+/g, ' ').replace(/\p{C}/gu, '').trim()].slice(0, 16).join('').trim() || 'Player';
const cleanLook = v => v && int(v.boat, 0, 7) && int(v.paint, 0, 13) && int(v.pattern, 0, 5) && int(v.finish, 0, 3) ? { boat: v.boat, paint: v.paint, pattern: v.pattern, finish: v.finish } : null;
// one boat: [slot,x,y,z,vx,vy,vz,yaw,pitch,roll,boost,thr,trick,path,prog]
const RANGE = [null, 1e6, 1e5, 1e6, 500, 500, 500, 1e6, 1e3, 1e3, 10, 10, 1e3, 1e3, 1e7];
const cleanBoat = a => Array.isArray(a) && a.length === 15 && int(a[0], 0, SEATS - 1) && a.every((v, i) => !i || num(v, -RANGE[i], RANGE[i])) ? a.slice() : null;

// ---------------------------------------------------------------- rooms
class Hub {
  constructor(o) {
    this.o = { ...DEFAULTS, ...o }; this.conns = new Set(); this.ips = new Map(); this.rooms = new Map(); this.keys = new Map();
    this.tick = setInterval(() => this.sweep(), Math.min(this.o.pingEvery, 5000)); this.tick.unref();
  }
  lan() { // addresses for friends, told only to the player who sits at this computer, and only when others can reach it
    const a = this.http?.address(); if (!a || typeof a !== 'object' || !['::', '0.0.0.0'].includes(a.address)) return [];
    return Object.values(networkInterfaces()).flat().filter(i => i.family === 'IPv4' && !i.internal && /^(192\.168|10\.|172\.(1[6-9]|2\d|3[01])\.)/.test(i.address)).slice(0, 3).map(i => `http://${i.address}:${a.port}`);
  }
  close() { clearInterval(this.tick); for (const r of this.rooms.values()) this.kill(r); for (const c of this.conns) { c.dead = true; c.socket.destroy(); } this.conns.clear(); this.ips.clear(); }
  sweep() {
    const t = now();
    for (const c of this.conns) {
      if (t - c.heard > this.o.idle) c.close(1001);
      else if (!c.room && t - c.born > this.o.lurk) c.close(1001);
      else c.write(9, Buffer.alloc(0));
    }
  }
  upgrade(req, socket, head) {
    const no = code => { socket.on('error', () => {}); socket.end(`HTTP/1.1 ${code}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`); setTimeout(() => socket.destroy(), 500).unref(); };
    const h = req.headers, key = h['sec-websocket-key'], ip = socket.remoteAddress ?? '?';
    if (req.method !== 'GET' || String(h.upgrade).toLowerCase() !== 'websocket' || h['sec-websocket-version'] !== '13' || !/^[A-Za-z0-9+/]{22}==$/.test(key ?? '')) return no('400 Bad Request');
    if (h.origin !== undefined) { let host = ''; try { host = new URL(h.origin).host; } catch {} if (!host || host !== String(h.host).toLowerCase() && !FRIENDS.includes(host)) return no('403 Forbidden'); }
    if (this.conns.size >= this.o.maxConn || (this.ips.get(ip) ?? 0) >= this.o.perIp) return no('503 Service Unavailable');
    socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')}\r\n\r\n`);
    const c = new Conn(socket, ip, this); this.conns.add(c); this.ips.set(ip, (this.ips.get(ip) ?? 0) + 1);
    if (head?.length) c.data(head);
  }
  gone(c) {
    if (!this.conns.delete(c)) return; const n = this.ips.get(c.ip) - 1; if (n > 0) this.ips.set(c.ip, n); else this.ips.delete(c.ip);
    const { room, player } = c; if (!room || player.conn !== c) return;
    player.conn = null; player.here = false; player.timer = setTimeout(() => this.remove(room, player), this.o.hold); this.changed(room);
  }
  bad(c, why) { // refusals by game rules are free; rubbish and code guessing add up (one forgiven every 5 s)
    c.send({ t: 'err', why }); if (!/^(bad|unknown|no such|seat)/.test(why)) return;
    const t = now(); c.strikes = Math.max(0, c.strikes - (t - (c.struck ?? t)) / 5000) + 1; c.struck = t; if (c.strikes > 9.5) c.close(1008);
  }
  message(c, text) {
    let m; try { m = JSON.parse(text); } catch { return this.bad(c, 'bad json'); }
    if (!m || typeof m !== 'object' || Array.isArray(m)) return this.bad(c, 'bad message');
    const { room: r, player: p } = c, host = r && p.id === r.host;
    switch (m.t) {
      case 'ping': if (num(m.c, -1e15, 1e15)) c.send({ t: 'pong', c: m.c, s: now() }); else this.bad(c, 'bad ping'); return;
      case 'create': case 'join': {
        if (r) return this.bad(c, 'already in a room');
        const look = cleanLook(m.look); if (!look) return this.bad(c, 'bad look');
        let room;
        if (m.t === 'create') {
          if (this.rooms.size >= this.o.maxRooms) return this.bad(c, 'server full');
          let code; do code = Array.from({ length: 4 }, () => ABC[randomInt(ABC.length)]).join(''); while (this.rooms.has(code));
          room = { code, players: new Map(), nextId: 1, host: 1, state: 'lobby', cup: 0, leg: 0, slots: null, seed: 0, timers: {} }; this.rooms.set(code, room);
        } else {
          room = typeof m.code === 'string' ? this.rooms.get(m.code.trim().toUpperCase()) : null;
          if (!room) return this.bad(c, 'no such room');
          if (room.state !== 'lobby') return this.bad(c, 'race in progress');
          if (room.players.size >= SEATS) return this.bad(c, 'room full');
        }
        const pl = { id: room.nextId++, key: randomBytes(18).toString('base64url'), name: cleanName(m.name), look, ready: false, here: true, loaded: false, conn: c, timer: null };
        room.players.set(pl.id, pl); this.keys.set(pl.key, { room, player: pl }); c.room = room; c.player = pl; return this.changed(room);
      }
      case 'back': {
        const seat = typeof m.key === 'string' && !r ? this.keys.get(m.key) : null;
        if (!seat) return this.bad(c, 'seat gone');
        const { room, player } = seat, old = player.conn; clearTimeout(player.timer); player.conn = c; player.here = true; c.room = room; c.player = player;
        if (old) { old.room = null; old.close(1000); }
        this.changed(room); return this.catchUp(room, c);
      }
    }
    if (!IN_ROOM.includes(m.t)) return this.bad(c, 'unknown type');
    if (!r) return this.bad(c, 'not in a room');
    switch (m.t) {
      case 'leave': c.room = c.player = null; c.born = now(); return this.remove(r, p);
      case 'look': { const look = cleanLook(m.look); if (!look) return this.bad(c, 'bad look'); if (r.state !== 'lobby') return this.bad(c, 'not in lobby'); p.look = look; return this.changed(r); }
      case 'ready': if (typeof m.on !== 'boolean') return this.bad(c, 'bad ready'); if (r.state !== 'lobby') return this.bad(c, 'not in lobby'); p.ready = m.on; return this.changed(r);
      case 'cup': if (!host) return this.bad(c, 'host only'); if (r.state !== 'lobby') return this.bad(c, 'not in lobby'); if (!int(m.cup, 0, 2)) return this.bad(c, 'bad cup'); r.cup = m.cup; return this.changed(r);
      case 'start': {
        if (!host) return this.bad(c, 'host only'); if (r.state !== 'lobby') return this.bad(c, 'not in lobby');
        const list = [...r.players.values()]; if (list.some(q => q !== p && !q.ready)) return this.bad(c, 'not everyone is ready');
        r.slots = Array.from({ length: SEATS }, (_, i) => ({ slot: i, id: list[i]?.id ?? null, total: 0 })); r.leg = 0; return this.race(r);
      }
      case 'loaded': {
        if (r.state !== 'race') return; // late by a whole race: nothing to do
        if (r.go) return c.send({ t: 'go', at: r.go });
        p.loaded = true; r.timers.load ??= setTimeout(() => this.go(r), this.o.loadWait); return this.maybeGo(r);
      }
      case 's': {
        if (r.state !== 'race') return; // stragglers after the flag
        if (!num(m.k, -60, 3600) || !Array.isArray(m.d) || !m.d.length || m.d.length > SEATS) return this.bad(c, 'bad state');
        const d = [];
        for (const a of m.d) {
          const b = cleanBoat(a); if (!b) return this.bad(c, 'bad state');
          const s = r.slots[b[0]]; if (this.owner(r, s) !== p.id) continue; // not yours (or not yet yours): dropped
          s.prog = b[14]; d.push(b);
        }
        if (d.length) this.all(r, { t: 's', from: p.id, k: m.k, d }, p, true); return;
      }
      case 'fin': {
        if (r.state !== 'race' || !r.go) return this.bad(c, 'no race running');
        if (!int(m.slot, 0, SEATS - 1) || !num(m.time, 60, 1500)) return this.bad(c, 'bad finish');
        if (this.o.clockCheck && m.time * 1000 > now() - r.go + 3000) return this.bad(c, 'bad finish');
        const s = r.slots[m.slot]; if (this.owner(r, s) !== p.id) return this.bad(c, 'not your boat');
        if (s.time != null) return;
        s.time = m.time; this.all(r, { t: 'fin', slot: s.slot, time: s.time });
        if (r.players.has(s.id)) r.timers.grace ??= setTimeout(() => this.end(r), this.o.grace);
        return this.maybeEnd(r);
      }
    }
  }
  owner(r, s) { return r.players.has(s.id) ? s.id : r.host; } // AI boats and boats of people who left belong to the host
  all(r, msg, not, droppable) { const data = Buffer.from(JSON.stringify(msg)); for (const p of r.players.values()) if (p !== not) p.conn?.write(1, data, droppable); }
  changed(r) {
    const list = [...r.players.values()];
    if (!r.players.get(r.host)?.here) r.host = (list.find(p => p.here) ?? r.players.get(r.host) ?? list[0]).id;
    const players = list.map(({ id, name, look, ready, here }) => ({ id, name, look, ready, here }));
    for (const p of list) p.conn?.send({ t: 'room', code: r.code, you: p.id, key: p.key, host: r.host, state: r.state, cup: r.cup, players, ...(p.conn && /^(::1|::ffff:127\.|127\.)/.test(p.conn.ip) ? { lan: this.lan() } : {}) });
    if (r.state === 'race') { this.maybeGo(r); this.maybeEnd(r); }
  }
  remove(r, p) {
    clearTimeout(p.timer); if (!r.players.delete(p.id)) return; this.keys.delete(p.key);
    if (!r.players.size) return this.kill(r);
    this.changed(r);
  }
  kill(r) { this.stop(r); for (const p of r.players.values()) { clearTimeout(p.timer); this.keys.delete(p.key); } r.players.clear(); this.rooms.delete(r.code); }
  stop(r) { for (const t of Object.values(r.timers)) clearTimeout(t); r.timers = {}; }
  raceMsg(r) {
    let ai = 0;
    return { t: 'race', leg: r.leg, cup: r.cup, seed: r.seed, host: r.host, slots: r.slots.map(s => { const p = r.players.get(s.id); return p ? { slot: s.slot, id: p.id, name: p.name, look: p.look } : { slot: s.slot, id: null, name: 'CPU ' + ++ai, look: null }; }) };
  }
  race(r) {
    this.stop(r); r.state = 'race'; r.seed = randomInt(1, 2 ** 31); r.go = 0; r.table = null;
    for (const s of r.slots) { if (!r.players.has(s.id)) s.id = null; s.time = null; s.prog = null; }
    for (const p of r.players.values()) { p.loaded = false; p.ready = false; }
    r.timers.never = setTimeout(() => this.go(r), this.o.loadMax); // nobody reported loaded at all
    this.changed(r); r.msg = this.raceMsg(r); this.all(r, r.msg);
  }
  maybeGo(r) { if (r.go || r.state !== 'race') return; const here = [...r.players.values()].filter(p => p.here); if (here.length && here.every(p => p.loaded)) this.go(r); }
  go(r) {
    if (r.go || r.state !== 'race') return; clearTimeout(r.timers.load); clearTimeout(r.timers.never);
    r.go = now() + this.o.goDelay; r.timers.max = setTimeout(() => this.end(r), this.o.goDelay + this.o.raceMax); this.all(r, { t: 'go', at: r.go });
  }
  maybeEnd(r) {
    if (r.state !== 'race' || !r.go) return;
    const humans = r.slots.filter(s => r.players.has(s.id)); if (humans.length && humans.every(s => s.time != null)) this.end(r);
  }
  end(r) {
    if (r.state !== 'race') return; this.stop(r); r.state = 'table';
    // finishers by time, then the rest by how far they got; a boat that never reported anything scores nothing
    const order = [...r.slots].sort((a, b) => (a.time ?? Infinity) - (b.time ?? Infinity) || (b.prog ?? -Infinity) - (a.prog ?? -Infinity) || a.slot - b.slot)
      .map((s, i) => { const points = s.time != null || s.prog != null ? POINTS[i] : 0; s.total += points; return { slot: s.slot, time: s.time, points }; });
    r.table = { t: 'end', leg: r.leg, order, totals: r.slots.map(s => ({ slot: s.slot, points: s.total })) };
    this.all(r, r.table); this.changed(r);
    r.timers.next = setTimeout(() => {
      if (r.leg < 2) { r.leg++; return this.race(r); }
      this.all(r, { t: 'over', totals: r.table.totals }); r.state = 'lobby'; r.slots = r.table = r.msg = null; r.leg = 0; this.changed(r);
    }, this.o.next);
  }
  catchUp(r, c) { // what a returning player missed
    if (r.state === 'lobby') return;
    c.send(r.msg);
    if (r.state === 'table') return c.send(r.table);
    if (r.go) c.send({ t: 'go', at: r.go });
    for (const s of r.slots) if (s.time != null) c.send({ t: 'fin', slot: s.slot, time: s.time });
  }
}

/** Carries the rooms on an existing http server (standalone, or Vite dev/preview). Only upgrades for /play are touched. */
export function attach(httpServer, options = {}) {
  const tag = Symbol.for('hyperwake.rooms'); httpServer[tag]?.close();
  const hub = new Hub(options); hub.http = httpServer;
  const onUp = (req, socket, head) => {
    if (req.url?.split('?')[0] !== '/play') return;
    try { hub.upgrade(req, socket, head); } catch (e) { console.error('upgrade:', e); socket.destroy(); }
  };
  const close = hub.close.bind(hub), bye = () => hub.close();
  hub.close = () => { close(); httpServer.off('upgrade', onUp); httpServer.off('close', bye); };
  httpServer.on('upgrade', onUp); httpServer.on('close', bye); httpServer[tag] = hub;
  return hub;
}

// ---------------------------------------------------------------- files from dist/ only
const MIME = {
  '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.mjs': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.json': 'application/json; charset=utf-8', '.txt': 'text/plain; charset=utf-8', '.md': 'text/plain; charset=utf-8',
  '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.webp': 'image/webp', '.avif': 'image/avif', '.gif': 'image/gif', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.ktx2': 'image/ktx2',
  '.hdr': 'image/vnd.radiance', '.exr': 'application/octet-stream', '.glb': 'model/gltf-binary', '.gltf': 'model/gltf+json', '.bin': 'application/octet-stream', '.wasm': 'application/wasm',
  '.woff': 'font/woff', '.woff2': 'font/woff2', '.ttf': 'font/ttf', '.mp3': 'audio/mpeg', '.m4a': 'audio/mp4', '.aac': 'audio/aac', '.flac': 'audio/flac', '.opus': 'audio/ogg', '.ogg': 'audio/ogg', '.wav': 'audio/wav', '.mp4': 'video/mp4', '.webm': 'video/webm'
};

/** URL path to a real file inside root, or null. */
export async function resolveFile(root, url) {
  let path; try { path = decodeURIComponent(url.split(/[?#]/)[0]); } catch { return null; }
  if (!path.startsWith('/') || /[\0\\:]/.test(path)) return null;
  const parts = path.split('/').filter(Boolean);
  if (parts.some(s => s.startsWith('.') || /[. ]$/.test(s) || /^(con|prn|aux|nul|com\d|lpt\d)(\.|$)/i.test(s))) return null;
  if (path.endsWith('/')) parts.push('index.html');
  try {
    const base = await realpath(root), file = await realpath(join(base, ...parts));
    if (!file.startsWith(base.endsWith(sep) ? base : base + sep)) return null; // a link that points outside
    const s = await stat(file); return s.isFile() ? { file, size: s.size, mtime: s.mtimeMs } : null;
  } catch { return null; }
}

/** The player's own songs: the folder music/ beside this file. Never part of dist/ or of the public page. */
export const SONGS = resolve(process.env.MUSIC_DIR ?? join(dirname(fileURLToPath(import.meta.url)), 'music'));
export async function serve(root, req, res) {
  const plain = (code, text, extra) => { res.writeHead(code, { 'Content-Type': 'text/plain; charset=utf-8', 'X-Content-Type-Options': 'nosniff', ...extra }); res.end(req.method === 'HEAD' ? undefined : text); };
  if (req.method !== 'GET' && req.method !== 'HEAD') return plain(405, 'method not allowed', { Allow: 'GET, HEAD' });
  const f = await resolveFile(root, req.url ?? '/'); if (!f) return plain(404, 'not found');
  const tag = `"${f.size.toString(36)}-${Math.round(f.mtime).toString(36)}"`, hashed = /^\/assets\/[^/?]+-[\w-]{8}\.(js|css)(\?|$)/.test(req.url);
  const head = { 'Content-Type': MIME[extname(f.file).toLowerCase()] ?? 'application/octet-stream', 'X-Content-Type-Options': 'nosniff', 'Cache-Control': hashed ? 'public, max-age=31536000, immutable' : 'no-cache', ETag: tag };
  if (req.headers['if-none-match'] === tag) { res.writeHead(304, head); return res.end(); }
  res.writeHead(200, { ...head, 'Content-Length': f.size });
  if (req.method === 'HEAD') return res.end();
  pipeline(createReadStream(f.file), res, () => {});
}

export function createGameServer({ dist = join(dirname(fileURLToPath(import.meta.url)), 'dist'), ...options } = {}) {
  const root = resolve(dist);
  const server = http.createServer((req, res) => { const song = req.url?.startsWith('/music/'); if (song) req.url = req.url.slice(6); serve(song ? SONGS : root, req, res).catch(e => { console.error('http:', e); res.destroy(); }); });
  server.maxConnections = 256; server.headersTimeout = 10000; server.requestTimeout = 30000;
  const hub = attach(server, options);
  server.on('upgrade', (req, socket) => { if (req.url?.split('?')[0] !== '/play') socket.destroy(); });
  return { server, hub, root };
}

// ---------------------------------------------------------------- command line
const isMain = () => { try { return realpathSync(process.argv[1]).toLowerCase() === realpathSync(fileURLToPath(import.meta.url)).toLowerCase(); } catch { return false; } };
if (isMain()) {
  const arg = (name, def) => { const i = process.argv.indexOf('--' + name); return i > 0 && process.argv[i + 1] !== undefined ? process.argv[i + 1] : def; };
  const port = Number(arg('port', process.env.PORT ?? 5190)), host = arg('host', '0.0.0.0');
  if (!int(port, 0, 65535)) { console.error('bad --port'); process.exit(1); }
  const { server, root } = createGameServer({ dist: arg('dist', undefined) });
  server.on('error', e => { console.error(e.code === 'EADDRINUSE' ? `port ${port} is busy, try --port ${port + 1}` : e.message); process.exit(1); });
  server.listen(port, host, async () => {
    const p = server.address().port;
    if (!await resolveFile(root, '/')) console.log(`warning: no index.html in ${root} (run: npx vite build)`);
    console.log('Hydro Thunder Tornado online. Open:');
    if (host === '0.0.0.0' || host === '::') {
      console.log(`  http://localhost:${p}/   (this computer)`);
      for (const list of Object.values(networkInterfaces())) for (const a of list ?? []) if (a.family === 'IPv4' && !a.internal) console.log(`  http://${a.address}:${p}/   (others on your network)`);
    } else console.log(`  http://${host}:${p}/`);
  });
}
