'use strict';
/* Servidor de la sala abierta de Jenga. Sin dependencias: solo Node 18+.
   - Sirve la carpeta public/ y habla WebSocket en /ws (protocolo RFC 6455 implementado a mano).
   - Una sola sala. Quien tiene el turno simula la física y manda la torre; el servidor la reenvía
     a los demás y guarda el estado al final de cada turno.
   - Jugadores: al desconectarse conservan su lugar GRACE_MS; si no vuelven, se quitan de la lista.
   - Admin: un adminId explícito. Puede empezar la partida y transferir el rol en la convocatoria. */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = +process.env.PORT || 3000;
const PUB = path.join(__dirname, 'public');
const STATE_FILE = process.env.STATE_FILE || path.join(__dirname, 'state.json');
const MAX_PLAYERS = 24;
const MIN_PLAYERS = +process.env.MIN_PLAYERS || 2;   // conectados necesarios para poder empezar
const GRACE_MS = 15000;                              // tiempo para volver tras una desconexión
const BLOCKS = 54;
const NAME_RE = /^[\p{L}\p{N}][\p{L}\p{N} ._-]{0,15}$/u;   // nombre en la convocatoria: limpio y corto
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.png': 'image/png', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.json': 'application/json' };

/* ---------- estado de la sala ---------- */
/* state: 'lobby' (convocatoria, esperando jugadores) | 'play' (partida en curso)
   roster: quienes juegan la partida en curso (los que entran después miran hasta la próxima convocatoria)
   adminId: quien puede empezar la partida y transferir el rol (se guarda en state.json) */
function fresh() { return { seed: (Math.random() * 2147483647) | 0, state: 'lobby', turnId: null, snapshot: null, loser: null, ver: 1, roster: [], overAt: 0 }; }
let G = fresh();
let players = [];                 // { id, name } en orden de llegada (el primero es el más antiguo)
let adminId = null;
const clients = new Map();        // id -> cliente conectado
const graceTimers = new Map();    // id -> temporizador de gracia de un jugador desconectado
let lastNew = 0, lastSeed = 0;

try {
  const j = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
  if (j && j.game && Array.isArray(j.players)) {
    G = Object.assign(fresh(), j.game);
    players = j.players.filter(p => p && typeof p.id === 'string' && typeof p.name === 'string').slice(0, MAX_PLAYERS);
    adminId = typeof j.adminId === 'string' ? j.adminId : null;
  }
} catch (e) { /* primera vez */ }

let saveTimer = null;
function save() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => { try { fs.writeFileSync(STATE_FILE, JSON.stringify({ game: G, players, adminId })); } catch (e) {} }, 1500);
}

const isOnline = id => clients.has(id);
const onlineCount = () => players.filter(p => isOnline(p.id)).length;
// reacciones con emoji (lista fija: el servidor no reenvía nada que no esté aquí)
const EMOJIS = ['👏', '😂', '😱', '😡', '🎉', '👀', '😬', '🔥'];
const nameOf = id => { const p = players.find(x => x.id === id); return p ? p.name : null; };

/* El admin conserva el rol mientras está conectado o en gracia; si se va de verdad,
   pasa al conectado más antiguo (el primero de la lista que siga conectado). */
function ensureAdmin() {
  const a = players.find(p => p.id === adminId);
  if (a && (isOnline(a.id) || graceTimers.has(a.id))) return;
  const first = players.find(p => isOnline(p.id));
  adminId = first ? first.id : null;
}
function toLobby(loser) {
  const v = G.ver + 1, snap = G.snapshot, turn = G.turnId;
  G = fresh(); G.ver = v;
  if (loser) { G.loser = loser; G.snapshot = snap; G.turnId = turn; G.overAt = Date.now(); G.seed = lastSeed; }
}
function roomMsg() {
  return JSON.stringify({ t: 'room', players: players.map(p => ({ id: p.id, name: p.name, online: isOnline(p.id) })),
    turnId: G.turnId, state: G.state, loser: G.loser, seed: G.seed, snapshot: G.snapshot, ver: G.ver, roster: G.roster, adminId });
}
function broadcast() { ensureAdmin(); const m = roomMsg(); for (const c of clients.values()) c.send(m); save(); }
function notice(text) { const m = JSON.stringify({ t: 'notice', text }); for (const c of clients.values()) c.send(m); }
function reply(c, msg) { c.send(JSON.stringify({ t: 'err', msg })); }

function nextOnline(fromId) {
  const n = players.length; if (!n) return null;
  const i = players.findIndex(p => p.id === fromId);
  for (let k = 1; k <= n; k++) { const p = players[(((i + k) % n) + n) % n]; if (isOnline(p.id) && G.roster.includes(p.id)) return p.id; }
  return null;
}
function ensureTurn() {
  if (G.state !== 'play') return;
  if (G.turnId && isOnline(G.turnId) && G.roster.includes(G.turnId)) return;
  const n = nextOnline(G.turnId);
  if (n) { G.turnId = n; G.ver++; }
  else toLobby(null);                                  // no queda nadie de la partida: se cancela
}

/* gracia: un jugador desconectado conserva su lugar GRACE_MS; después se quita de la lista */
function cancelGrace(id) { const t = graceTimers.get(id); if (t) { clearTimeout(t); graceTimers.delete(id); } }
function startGrace(id) {
  cancelGrace(id);
  graceTimers.set(id, setTimeout(() => { graceTimers.delete(id); removePlayer(id); broadcast(); }, GRACE_MS));
}
function removePlayer(id) {
  cancelGrace(id);
  if (!players.some(p => p.id === id)) return;
  G.roster = G.roster.filter(x => x !== id);
  ensureTurn();                                        // si tenía el turno, pasa a otro antes de quitarlo
  players = players.filter(p => p.id !== id);
}

const validSnap = a => Array.isArray(a) && a.length === BLOCKS * 7 && a.every(Number.isFinite);
const cleanName = s => String(s || '').replace(/[\u0000-\u001f<>&"]/g, '').trim().slice(0, 16);
function uniqueName(name, id) {
  const base = name || 'Jugador'; let n = base, k = 2;
  while (players.some(p => p.name.toLowerCase() === n.toLowerCase() && p.id !== id)) n = base.slice(0, 13) + ' ' + k++;
  return n;
}

function onMessage(c, text) {
  let m; try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m.t !== 'string') return;
  if (m.t === 'hello') return onHello(c, m);
  if (!c.id) return;                                   // hay que presentarse primero
  const mine = c.id === G.turnId;
  if (m.t === 'live') {
    const watching = G.state === 'lobby' && Date.now() - G.overAt < 7000;   // se sigue viendo caer la torre
    if (!mine || !(G.state === 'play' || watching) || !Array.isArray(m.b) || m.b.length !== BLOCKS * 7) return;
    const out = JSON.stringify({ t: 'live', b: m.b, h: Number.isInteger(m.h) ? m.h : -1 });
    for (const o of clients.values()) if (o !== c) o.sendLive(out);
  } else if (m.t === 'init') {                         // primera foto de una torre nueva
    if (!mine || G.state !== 'play' || G.snapshot || !validSnap(m.snap)) return;
    G.snapshot = m.snap; G.ver++; broadcast();
  } else if (m.t === 'end') {                          // fin de turno
    if (!mine || G.state !== 'play' || !validSnap(m.snap)) return;
    G.snapshot = m.snap; G.turnId = nextOnline(G.turnId) || G.turnId; G.ver++; broadcast();
  } else if (m.t === 'over') {                         // se cayó la torre
    if (!mine || G.state !== 'play') return;
    if (validSnap(m.snap)) G.snapshot = m.snap;
    lastSeed = G.seed; toLobby(nameOf(c.id)); broadcast();
  } else if (m.t === 'rename') {                       // cambiar el nombre: solo en la convocatoria
    if (G.state !== 'lobby') return reply(c, 'Solo puedes cambiar el nombre en la convocatoria.');
    const me = players.find(p => p.id === c.id); if (!me) return;
    const name = String(m.name || '').trim().replace(/\s+/g, ' ');
    if (!NAME_RE.test(name)) return reply(c, 'Usa de 1 a 16 letras, números, espacios, puntos o guiones.');
    if (name === me.name) return;
    if (players.some(p => p.id !== me.id && p.name.toLowerCase() === name.toLowerCase())) return reply(c, 'Ese nombre ya lo usa alguien.');
    const old = me.name; me.name = name;
    c.send(JSON.stringify({ t: 'welcome', id: me.id, name }));
    notice(`${old} ahora se llama ${name}`);
    broadcast();
  } else if (m.t === 'transfer') {                     // el admin pasa el rol a otro conectado
    if (G.state !== 'lobby' || c.id !== adminId) return;
    const to = players.find(p => p.id === m.to);
    if (!to || to.id === c.id) return;
    if (!isOnline(to.id)) return reply(c, 'Solo puedes pasar el admin a alguien conectado.');
    adminId = to.id;
    notice(`${to.name} es ahora el admin`);
    broadcast();
  } else if (m.t === 'start') {                        // solo el admin, con suficientes jugadores conectados
    if (G.state !== 'lobby' || c.id !== adminId || onlineCount() < MIN_PLAYERS) return;
    if (Date.now() - lastNew < 1500) return; lastNew = Date.now();
    const roster = players.filter(p => isOnline(p.id)).map(p => p.id);
    const v = G.ver + 1; G = fresh(); G.ver = v; G.state = 'play'; G.roster = roster;
    G.turnId = roster[Math.floor(Math.random() * roster.length)]; broadcast();
  } else if (m.t === 'emo') {                         // reacción con emoji: la ve toda la sala
    if (!EMOJIS.includes(m.e)) return;
    const now = Date.now(); if (c.lastEmo && now - c.lastEmo < 800) return; c.lastEmo = now;
    const out = JSON.stringify({ t: 'emo', e: m.e, from: nameOf(c.id) || 'Alguien' });
    for (const o of clients.values()) o.send(out);
  } else if (m.t === 'abort') {                        // el admin cancela la partida en curso
    if (G.state !== 'play' || c.id !== adminId) return;
    toLobby(null); broadcast();
  }
}

function onHello(c, m) {
  let id = typeof m.id === 'string' && /^[\w-]{8,64}$/.test(m.id) ? m.id : null;
  let p = id && players.find(x => x.id === id);
  if (!p) {
    if (players.length >= MAX_PLAYERS) {
      const i = players.findIndex(x => !isOnline(x.id) && x.id !== G.turnId);   // hace sitio quitando a un ausente
      if (i < 0) { reply(c, 'La sala está llena (24 jugadores).'); c.close(); return; }
      removePlayer(players[i].id);
    }
    id = crypto.randomUUID(); p = { id, name: uniqueName(cleanName(m.name), id) }; players.push(p);
  } else {
    cancelGrace(p.id);                                 // volvió a tiempo: conserva su lugar y su nombre
  }
  const old = clients.get(p.id); if (old && old !== c) { old.replaced = true; old.close(); }
  c.id = p.id; clients.set(p.id, c);
  c.send(JSON.stringify({ t: 'welcome', id: p.id, name: p.name }));
  ensureTurn(); broadcast();
}

/* ---------- WebSocket mínimo ---------- */
function frame(data, op = 1) {
  const p = Buffer.isBuffer(data) ? data : Buffer.from(data), n = p.length; let h;
  if (n < 126) h = Buffer.from([0x80 | op, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, p]);
}
function makeClient(socket) {
  const c = { id: null, alive: true, buf: Buffer.alloc(0), frags: [], fragLen: 0, rate: 0, replaced: false,
    send(s) { if (c.alive) try { socket.write(frame(s)); } catch (e) {} },
    sendLive(s) { if (c.alive && socket.writableLength < 262144) try { socket.write(frame(s)); } catch (e) {} },
    ping() { if (c.alive) try { socket.write(frame('', 9)); } catch (e) {} },
    close() { if (!c.alive) return; try { socket.write(Buffer.from([0x88, 0x00])); } catch (e) {} socket.end(); } };
  const rateTimer = setInterval(() => { c.rate = 0; }, 1000);
  let dropped = false;
  function drop() {
    if (dropped) return; dropped = true; c.alive = false; clearInterval(rateTimer);
    if (c.id && clients.get(c.id) === c) {
      clients.delete(c.id);
      ensureTurn();                                    // quien tenía el turno lo pierde al instante
      startGrace(c.id);                                // el resto conserva su lugar 15 s
      broadcast();
    }
  }
  function handle(op, fin, payload) {
    if (op === 8) { c.close(); return; }
    if (op === 9) { try { socket.write(frame(payload, 10)); } catch (e) {} return; }
    if (op === 10) return;
    if (op === 1) { c.frags = [payload]; c.fragLen = payload.length; }
    else if (op === 0) { c.frags.push(payload); c.fragLen += payload.length; if (c.fragLen > 1e6) { c.close(); return; } }
    else return;
    if (fin) { const text = Buffer.concat(c.frags).toString('utf8'); c.frags = []; c.fragLen = 0; if (++c.rate > 150) { c.close(); return; } onMessage(c, text); }
  }
  socket.setNoDelay(true);
  socket.on('data', d => {
    c.buf = Buffer.concat([c.buf, d]);
    if (c.buf.length > 2e6) { c.close(); return; }
    for (;;) {
      const b = c.buf; if (b.length < 2) break;
      const fin = !!(b[0] & 0x80), op = b[0] & 0x0f, masked = !!(b[1] & 0x80); let len = b[1] & 0x7f, off = 2;
      if (len === 126) { if (b.length < 4) break; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) break; const big = b.readBigUInt64BE(2); if (big > 1000000n) { c.close(); return; } len = Number(big); off = 10; }
      if (!masked) { c.close(); return; }
      if (b.length < off + 4 + len) break;
      const mask = b.subarray(off, off + 4), payload = Buffer.from(b.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < len; i++) payload[i] ^= mask[i & 3];
      c.buf = b.subarray(off + 4 + len);
      handle(op, fin, payload);
    }
  });
  socket.on('close', drop); socket.on('error', drop);
  return c;
}

/* ---------- HTTP ---------- */
const server = http.createServer((req, res) => {
  const url = decodeURIComponent((req.url || '/').split('?')[0]);
  if (url === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('ok'); return; }
  let file = path.normalize(path.join(PUB, url === '/' ? 'index.html' : url));
  if (!file.startsWith(PUB)) { res.writeHead(403); res.end(); return; }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('No encontrado'); return; }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});
server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if ((req.url || '').split('?')[0] !== '/ws' || !key) { socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  makeClient(socket);
});
setInterval(() => { for (const c of clients.values()) c.ping(); }, 20000);   // mantiene viva la conexión tras proxies

/* al arrancar, nadie está conectado: los jugadores guardados tienen su gracia para volver */
for (const p of players) startGrace(p.id);
ensureAdmin();

server.listen(PORT, () => console.log('Jenga: sala abierta en http://localhost:' + PORT));
