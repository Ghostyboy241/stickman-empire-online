'use strict';
// Stickman Empire online server: oda/eşleşme + hamle röleleme (WebSocket)
const http = require('http'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000, GRACE = 15000, STALE = 35000, MAXQ = 400;
const rooms = new Map(), ridIdx = new Map(); // key(lowercase) -> room ; rid -> {key,i}
const now = () => Date.now();
const clean = (s, n) => String(s == null ? '' : s).replace(/[\u0000-\u001f]/g, '').slice(0, n);
const h = (s) => crypto.createHash('sha256').update(String(s)).digest();
const send = (ws, o) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); };

function push(seat, ev) {
  ev.q = ++seat.seq; seat.box.push(ev); if (seat.box.length > MAXQ) seat.box.shift();
  if (!seat.ws) return;
  seat.pend.push(ev);
  if (!seat.tick) { seat.tick = true; setImmediate(() => { seat.tick = false; const l = seat.pend; seat.pend = []; if (l.length) send(seat.ws, { t: 'ev', l }); }); }
}
const count = (r) => r.seats.filter(Boolean).length;
function mkSeat(name, rid) { return { name, rid, token: crypto.randomBytes(12).toString('hex'), ws: null, seq: 0, box: [], pend: [], tick: false, last: now(), drop: 0 }; }
function bind(ws, key, room, i) {
  const s = room.seats[i];
  if (s.ws && s.ws !== ws) s.ws.ctx = null;
  s.ws = ws; s.drop = 0; s.last = now(); ws.ctx = { key, i };
}
function removeSeat(key, room, i) {
  const s = room.seats[i]; if (!s) return;
  if (s.ws) s.ws.ctx = null;
  ridIdx.delete(s.rid); room.seats[i] = null;
  const o = room.seats[1 - i];
  if (o) {
    room.closed = true;
    push(o, { t: 's', p: i + 1, v: 'delete', clear: true });
    push(o, { t: 'r', n: 1, closed: true });
  } else rooms.delete(key);
}
function joined(ws, room, i, key) {
  const s = room.seats[i]; bind(ws, key, room, i);
  send(ws, { t: 'joined', room: room.name, player: i + 1, token: s.token, n: count(room), st: room.startAt || 0 });
}
function seatIn(ws, key, room, name, rid) {
  const i = room.seats[0] ? 1 : 0, s = mkSeat(name, rid), o = room.seats[1 - i];
  room.seats[i] = s; ridIdx.set(rid, { key, i });
  if (o) room.startAt = now() + 700; // iki taraf ayni sunucu aninda baslar
  joined(ws, room, i, key);
  if (o) push(o, { t: 'r', n: 2, closed: false, st: room.startAt });
}
const err = (ws, code) => send(ws, { t: 'err', code });

function handle(ws, o) {
  if (!o || typeof o !== 'object') return;
  const op = o.op, c = ws.ctx, room = c && rooms.get(c.key), seat = room && room.seats[c.i];
  if (seat) seat.last = now();
  if (op === 'ping') return send(ws, { t: 'pong', c: o.c, s: now() });
  if (op === 'auto' || op === 'create' || op === 'join') {
    const rid = clean(o.rid, 40), name = clean(o.user, 32) || 'player';
    if (!rid) return err(ws, 'bad');
    const ex = ridIdx.get(rid); // yeniden gönderilen istek: aynı koltuğu ver
    if (ex) { const r = rooms.get(ex.key); if (r && r.seats[ex.i]) return joined(ws, r, ex.i, ex.key); }
    if (c && room) removeSeat(c.key, room, c.i);
    if (op === 'auto') {
      for (const [key, r] of rooms) {
        const a = r.seats[0], b = r.seats[1];
        if (!r.priv && !r.closed && ((a && !b && a.ws) )) return seatIn(ws, key, r, name, rid);
      }
      const key = 'pub-' + crypto.randomBytes(4).toString('hex');
      const r = { name: key, priv: false, pw: '', seats: [null, null], closed: false };
      rooms.set(key, r); return seatIn(ws, key, r, name, rid);
    }
    const rn = clean(o.room, 24).trim(); if (!rn) return err(ws, 'bad');
    const key = rn.toLowerCase(), pw = clean(o.password, 32);
    if (op === 'create') {
      if (rooms.has(key)) return err(ws, 'taken');
      const r = { name: rn, priv: true, pw, seats: [null, null], closed: false };
      rooms.set(key, r); return seatIn(ws, key, r, name, rid);
    }
    const r = rooms.get(key);
    if (!r) return err(ws, 'notfound');
    if (r.priv && !crypto.timingSafeEqual(h(pw), h(r.pw))) return err(ws, 'badpass');
    if (r.closed) return err(ws, 'closed');
    if (r.seats[0] && r.seats[1]) return err(ws, 'full');
    return seatIn(ws, key, r, name, rid);
  }
  if (op === 'resume') {
    const key = clean(o.room, 24).toLowerCase(), r = rooms.get(key), i = (o.player | 0) - 1, s = r && r.seats[i];
    if (!s || s.token !== o.token) return err(ws, 'gone');
    bind(ws, key, r, i); s.pend = [];
    const ack = o.ack | 0, l = s.box.filter((e) => e.q > ack);
    send(ws, { t: 'resumed', n: count(r), closed: r.closed });
    if (l.length) send(ws, { t: 'ev', l });
    return;
  }
  if (!seat) return;
  if (op === 'leave') return removeSeat(c.key, room, c.i);
  if (op === 'm' || op === 's') {
    const v = clean(o.v, 64), other = room.seats[1 - c.i];
    if (v === '' || !other) return;
    const ev = { t: op, p: c.i + 1, v, ts: now() }; // iki tarafa da ayni sirayla + sunucu zamani
    push(seat, Object.assign({}, ev)); push(other, ev);
  }
  if (op === 'k') { // son-deger durumu (kule cani vb.)
    const other = room.seats[1 - c.i], key = clean(o.key, 16), v = clean(o.v, 32);
    if (other && key) push(other, { t: 'k', key, v });
  }
}

const srv = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*'); res.setHeader('Cache-Control', 'no-store');
  if (req.url.startsWith('/rooms')) {
    const l = []; for (const r of rooms.values()) if (!r.closed) l.push({ name: r.name, players: count(r), private: r.priv });
    res.setHeader('Content-Type', 'application/json'); return res.end(JSON.stringify(l));
  }
  res.end('ok');
});
const wss = new WebSocketServer({ server: srv, maxPayload: 8192 });
wss.on('connection', (ws) => {
  ws.ctx = null; let n = 0; const iv = setInterval(() => (n = 0), 1000);
  ws.on('message', (d) => {
    let o; try { o = JSON.parse(d); } catch (e) { return; }
    for (const x of Array.isArray(o) ? o : [o]) { if (++n > 200) return; try { handle(ws, x); } catch (e) { console.error(e); } }
  });
  ws.on('error', () => {});
  ws.on('close', () => {
    clearInterval(iv); const c = ws.ctx; if (!c) return;
    const r = rooms.get(c.key), s = r && r.seats[c.i];
    if (s && s.ws === ws) { s.ws = null; s.drop = now(); }
  });
});
setInterval(() => {
  const t = now();
  for (const [key, r] of rooms) for (let i = 0; i < 2; i++) {
    const s = r.seats[i]; if (!s) continue;
    if (s.ws && t - s.last > STALE) { try { s.ws.terminate(); } catch (e) {} s.ws = null; s.drop = t; }
    if (!s.ws && s.drop && t - s.drop > GRACE) removeSeat(key, r, i);
  }
}, 2000);
srv.listen(PORT, () => console.log('listening', PORT));
