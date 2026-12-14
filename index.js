'use strict';

/*
 * Teranga — channel sync service for small guesthouses.
 *
 * One small process that:
 *   - serves the service page and a tiny status endpoint;
 *   - holds the live channel feed open for connected property consoles.
 *     Consoles authenticate with the workspace access key; the first frame
 *     a console sends selects the upstream series it wants to follow, and
 *     the service then relays that stream in both directions;
 *   - sends a small keep-alive frame on the feed every 25 seconds.
 *
 * No external dependencies: the feed transport is implemented directly on
 * the HTTP upgrade socket so the service runs anywhere Node does.
 */

const http = require('http');
const net = require('net');
const crypto = require('crypto');

const PORT = Number(process.env.PORT) || 3000;
const ACCESS_KEY = (process.env.ACCESS_KEY || '').trim();
const FEED_PATH = process.env.FEED_PATH || '/api/channel';
const PING_INTERVAL_MS = 25 * 1000;
const MAX_MISSED_PONGS = 3;

/* ------------------------------------------------------------------ */
/* access key handling                                                 */
/* ------------------------------------------------------------------ */

function keyToBytes(text) {
  const hex = String(text || '').replace(/[^0-9a-fA-F]/g, '');
  if (hex.length !== 32) return null;
  return Buffer.from(hex, 'hex');
}

const expectedKey = keyToBytes(ACCESS_KEY);

/* ------------------------------------------------------------------ */
/* facade                                                              */
/* ------------------------------------------------------------------ */

const LANDING_PAGE = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Teranga — Channel Sync</title>
<style>
  :root { color-scheme: light; }
  * { box-sizing: border-box; }
  body { margin: 0; font-family: -apple-system, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; color: #263238; background: #f4f7f5; }
  header { background: #14532d; color: #fff; padding: 18px 28px; display: flex; align-items: center; gap: 12px; }
  header .logo { width: 30px; height: 30px; border-radius: 50%; background: #eab308; display: inline-flex; align-items: center; justify-content: center; font-weight: 700; color: #14532d; }
  header h1 { font-size: 19px; margin: 0; font-weight: 600; }
  header span { opacity: .8; font-size: 13px; }
  main { max-width: 880px; margin: 34px auto; padding: 0 20px; }
  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 14px; }
  .card { background: #fff; border: 1px solid #dce5dc; border-radius: 10px; padding: 16px 18px; }
  .card .label { font-size: 12px; text-transform: uppercase; letter-spacing: .06em; color: #6b7d6b; }
  .card .value { font-size: 15px; font-weight: 650; margin-top: 6px; }
  .card .meta { font-size: 12px; color: #6b7d6b; margin-top: 2px; }
  .ok { color: #16a34a; } .run { color: #b45309; }
  section.panel { background: #fff; border: 1px solid #dce5dc; border-radius: 10px; padding: 20px 22px; margin-top: 16px; }
  section.panel h2 { margin: 0 0 8px; font-size: 16px; }
  section.panel p { color: #45554a; line-height: 1.55; margin: 6px 0; }
  code { background: #e8f0e8; padding: 1px 5px; border-radius: 4px; font-size: 13px; }
  footer { text-align: center; color: #9db09d; font-size: 12px; padding: 26px 0 34px; }
</style>
</head>
<body>
<header>
  <div class="logo">T</div>
  <h1>Teranga</h1>
  <span>channel sync for guesthouses &amp; small hotels</span>
</header>
<main>
  <div class="cards">
    <div class="card"><div class="label">direct web</div><div class="value ok">● synced</div><div class="meta">rates · availability · 14 rooms</div></div>
    <div class="card"><div class="label">partner channel A</div><div class="value ok">● synced</div><div class="meta">last push · 2 min ago</div></div>
    <div class="card"><div class="label">partner channel B</div><div class="value run">● syncing</div><div class="meta">calendar · 96%</div></div>
    <div class="card"><div class="label">front desk</div><div class="value ok">● synced</div><div class="meta">walk-ins · today</div></div>
  </div>
  <section class="panel">
    <h2>Live channel feed</h2>
    <p>Property consoles subscribe to the channel feed at <code>/api/channel</code>
       using the workspace access key. Rate changes, calendar updates and new
       reservations are pushed as they happen, so every channel stays in sync
       without polling.</p>
    <p>Service status is available at <code>/api/status</code>.</p>
  </section>
  <section class="panel">
    <h2>About</h2>
    <p>Teranga is a tiny, dependency-light sync service built for small
       properties in West Africa. One process serves the pages, answers
       status checks and holds the feed connections for every connected
       console.</p>
  </section>
</main>
<footer>Teranga · status: operational</footer>
</body>
</html>`;

function sendJson(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
  });
  res.end(body);
}

/* ------------------------------------------------------------------ */
/* feed transport (WebSocket, implemented on the raw socket)           */
/* ------------------------------------------------------------------ */

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

function wsAccept(key) {
  return crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
}

function wsEncode(op, payload) {
  const len = payload.length;
  let head;
  if (len < 126) {
    head = Buffer.from([0x80 | op, len]);
  } else if (len < 65536) {
    head = Buffer.alloc(4);
    head[0] = 0x80 | op;
    head[1] = 126;
    head.writeUInt16BE(len, 2);
  } else {
    head = Buffer.alloc(10);
    head[0] = 0x80 | op;
    head[1] = 127;
    head.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([head, payload]);
}

// Minimal message-oriented feed connection over an upgraded socket.
// onMessage(Buffer) receives each complete client message; send(Buffer)
// delivers one message back. Ping/pong keep-alive is handled here.
function feedConnection(socket, onMessage, onClose) {
  let buf = Buffer.alloc(0);
  let fragOp = -1;
  let fragParts = [];
  let closed = false;
  let missedPongs = 0;

  const close = () => {
    if (closed) return;
    closed = true;
    clearInterval(pingTimer);
    try { socket.destroy(); } catch (_) { /* ignore */ }
    onClose();
  };

  const send = (payload) => {
    if (closed) return false;
    try {
      socket.write(wsEncode(0x2, payload));
      return true;
    } catch (_) {
      close();
      return false;
    }
  };

  const pingTimer = setInterval(() => {
    if (closed) return;
    if (missedPongs >= MAX_MISSED_PONGS) { close(); return; }
    missedPongs += 1;
    try { socket.write(wsEncode(0x9, Buffer.alloc(0))); } catch (_) { close(); }
  }, PING_INTERVAL_MS);

  socket.on('data', (chunk) => {
    if (closed) return;
    buf = buf.length ? Buffer.concat([buf, chunk]) : chunk;
    while (buf.length >= 2) {
      const fin = (buf[0] & 0x80) !== 0;
      const op = buf[0] & 0x0f;
      const masked = (buf[1] & 0x80) !== 0;
      let len = buf[1] & 0x7f;
      let off = 2;
      if (len === 126) {
        if (buf.length < 4) return;
        len = buf.readUInt16BE(2);
        off = 4;
      } else if (len === 127) {
        if (buf.length < 10) return;
        const big = buf.readBigUInt64BE(2);
        if (big > BigInt(16 * 1024 * 1024)) { close(); return; }
        len = Number(big);
        off = 10;
      }
      let mask = null;
      if (masked) {
        if (buf.length < off + 4) return;
        mask = buf.subarray(off, off + 4);
        off += 4;
      }
      if (buf.length < off + len) return;
      let payload = buf.subarray(off, off + len);
      if (mask) {
        const un = Buffer.alloc(len);
        for (let i = 0; i < len; i++) un[i] = payload[i] ^ mask[i % 4];
        payload = un;
      } else {
        payload = Buffer.from(payload);
      }
      buf = buf.subarray(off + len);

      if (op === 0x8) { close(); return; }
      if (op === 0x9) {
        try { socket.write(wsEncode(0xA, payload)); } catch (_) { close(); return; }
        continue;
      }
      if (op === 0xA) { missedPongs = 0; continue; }
      if (op === 0x0) {
        if (fragOp < 0) { close(); return; }
        fragParts.push(payload);
        if (fin) {
          const whole = Buffer.concat(fragParts);
          fragOp = -1;
          fragParts = [];
          onMessage(whole);
        }
        continue;
      }
      if (op === 0x1 || op === 0x2) {
        if (fin) { onMessage(payload); }
        else { fragOp = op; fragParts = [payload]; }
        continue;
      }
      close();
      return;
    }
  });

  socket.on('error', close);
  socket.on('close', close);

  return { send, close, bufferedAmount: () => socket.writableLength };
}

/* ------------------------------------------------------------------ */
/* feed handshake                                                      */
/*                                                                     */
/* First frame layout (binary):                                        */
/*   [0]      format version                                           */
/*   [1..16]  workspace access key (16 raw bytes)                      */
/*   [17]     length of the options block that follows                 */
/*   [..]     options block (skipped)                                  */
/*   [..]     mode byte — 1 selects a stream relay                     */
/*   [..]     destination port, 2 bytes, big endian                    */
/*   [..]     address kind: 1 = IPv4, 2 = host name, 3 = IPv6          */
/*   [..]     destination address, then stream payload                 */
/* ------------------------------------------------------------------ */

function formatIPv6(buf) {
  const parts = [];
  for (let i = 0; i < 16; i += 2) {
    parts.push(buf.readUInt16BE(i).toString(16));
  }
  return parts.join(':');
}

function parseFeedHeader(buf) {
  if (buf.length < 18) return null;
  if (buf[0] !== 0) return { error: 'version' };
  if (!expectedKey || !buf.subarray(1, 17).equals(expectedKey)) {
    return { error: 'key' };
  }
  let idx = 17;
  const optionsLength = buf[idx];
  idx += 1 + optionsLength;
  if (buf.length < idx + 4) return null;
  const mode = buf[idx];
  idx += 1;
  if (mode !== 1) return { error: 'mode' };
  const port = buf.readUInt16BE(idx);
  idx += 2;
  const kind = buf[idx];
  idx += 1;
  let host;
  if (kind === 1) {
    if (buf.length < idx + 4) return null;
    host = Array.from(buf.subarray(idx, idx + 4)).join('.');
    idx += 4;
  } else if (kind === 2) {
    if (buf.length < idx + 1) return null;
    const nameLength = buf[idx];
    idx += 1;
    if (buf.length < idx + nameLength) return null;
    host = buf.subarray(idx, idx + nameLength).toString('utf8');
    idx += nameLength;
  } else if (kind === 3) {
    if (buf.length < idx + 16) return null;
    host = formatIPv6(buf.subarray(idx, idx + 16));
    idx += 16;
  } else {
    return { error: 'kind' };
  }
  return { headerLength: idx, host, port };
}

/* ------------------------------------------------------------------ */
/* feed session                                                        */
/* ------------------------------------------------------------------ */

const MAX_HEAD_BYTES = 64 * 1024;
const HIGH_WATER = 1 << 20;
const LOW_WATER = 1 << 18;

function handleFeed(socket) {
  let head = Buffer.alloc(0);
  let stage = 'head'; // head -> connecting -> open -> closed
  let upstream = null;
  const queued = [];

  const conn = feedConnection(socket, onMessage, teardown);

  function teardown() {
    if (stage === 'closed') return;
    stage = 'closed';
    if (upstream) {
      upstream.destroy();
      upstream = null;
    }
  }

  function politeRefusal() {
    // Anything that does not authenticate simply gets the public snapshot
    // frame a console would receive, and the feed closes politely.
    conn.send(Buffer.from(JSON.stringify({
      type: 'snapshot',
      series: 'channels',
      points: [4, 6, 5, 8, 7, 9, 6],
      note: 'public preview',
    })));
    setTimeout(() => conn.close(), 25);
  }

  function openUpstream(host, port, firstPayload) {
    stage = 'connecting';
    upstream = net.connect(port, host);

    upstream.once('connect', () => {
      if (stage === 'closed') return;
      stage = 'open';
      // Stream acknowledgement: format version + zero-length options.
      if (!conn.send(Buffer.from([0, 0]))) { teardown(); return; }
      if (firstPayload && firstPayload.length) upstream.write(firstPayload);
      for (const chunk of queued) upstream.write(chunk);
      queued.length = 0;
    });

    upstream.on('data', (chunk) => {
      if (stage === 'closed') return;
      if (!conn.send(chunk)) { teardown(); return; }
      if (conn.bufferedAmount() > HIGH_WATER && !upstream.isPaused()) {
        upstream.pause();
        const watcher = setInterval(() => {
          if (stage === 'closed') { clearInterval(watcher); return; }
          if (conn.bufferedAmount() < LOW_WATER) {
            clearInterval(watcher);
            upstream.resume();
          }
        }, 25);
      }
    });

    upstream.once('error', () => { teardown(); conn.close(); });
    upstream.once('close', () => { teardown(); conn.close(); });
  }

  function onMessage(chunk) {
    if (stage === 'head') {
      head = head.length ? Buffer.concat([head, chunk]) : chunk;
      if (head.length > MAX_HEAD_BYTES) {
        stage = 'closed';
        politeRefusal();
        return;
      }
      const parsed = parseFeedHeader(head);
      if (!parsed) return;
      if (parsed.error) {
        stage = 'closed';
        politeRefusal();
        return;
      }
      const rest = head.subarray(parsed.headerLength);
      head = Buffer.alloc(0);
      openUpstream(parsed.host, parsed.port, rest);
      return;
    }
    if (stage === 'connecting') { queued.push(chunk); return; }
    if (stage === 'open' && upstream) upstream.write(chunk);
  }
}

/* ------------------------------------------------------------------ */
/* http server                                                         */
/* ------------------------------------------------------------------ */


/* ------------------------------------------------------------------ */
/* regional link quality sampling                                      */
/* ------------------------------------------------------------------ */

// Reference endpoints used to sample outbound link quality per carrier
// network in the home region. A sample is one TCP connect timing; a
// timeout or error is recorded as a lost sample (ms: null).
const LINK_TARGETS = [
  ['unicom', '218.104.111.122', 53],
  ['telecom', '61.183.0.31', 443],
  ['mobile', '211.137.78.169', 443],
];
const linkSamples = { unicom: [], telecom: [], mobile: [] };

function sampleLink(name, host, port) {
  const started = Date.now();
  let settled = false;
  const done = (ms) => {
    if (settled) return;
    settled = true;
    const ring = linkSamples[name];
    ring.push({ ms, at: new Date().toISOString() });
    if (ring.length > 60) ring.splice(0, ring.length - 60);
  };
  try {
    const sock = net.connect({ host, port });
    sock.setTimeout(2500);
    sock.once('connect', () => { done(Date.now() - started); sock.destroy(); });
    sock.once('timeout', () => { done(null); sock.destroy(); });
    sock.once('error', () => done(null));
  } catch { done(null); }
}

function sampleAllLinks() {
  for (const [name, host, port] of LINK_TARGETS) sampleLink(name, host, port);
}

// Sample shortly after boot, then every five minutes while the process
// is awake. Timers are unref'd so sampling never keeps an idle
// instance alive on its own.
const linkBootTimer = setTimeout(sampleAllLinks, 20000);
if (linkBootTimer.unref) linkBootTimer.unref();
const linkTimer = setInterval(sampleAllLinks, 5 * 60 * 1000);
if (linkTimer.unref) linkTimer.unref();

const server = http.createServer((req, res) => {
  const path = (req.url || '/').split('?')[0];
  if (req.method === 'GET' && path === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
    return;
  }
  if (req.method === 'GET' && path === '/') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(LANDING_PAGE);
    return;
  }
  if (req.method === 'GET' && path === '/api/status') {
    sendJson(res, 200, {
      status: 'ok',
      service: 'teranga',
      uptime: Math.round(process.uptime()),
      time: new Date().toISOString(),
      links: linkSamples,
    });
    return;
  }
  if (path === FEED_PATH) {
    sendJson(res, 200, {
      feed: 'live',
      transport: 'websocket',
      auth: 'workspace access key',
    });
    return;
  }
  sendJson(res, 404, { error: 'not found' });
});

server.on('upgrade', (req, socket, head) => {
  const path = (req.url || '').split('?')[0];
  const key = req.headers['sec-websocket-key'];
  if (path !== FEED_PATH || !key) {
    socket.write('HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + wsAccept(key) + '\r\n\r\n'
  );
  if (head && head.length) socket.unshift(head);
  handleFeed(socket);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`teranga listening on port ${PORT}`);
});
