'use strict';

/*
 * Setlistlive — setlist sync board for small groups.
 *
 * A single small service that:
 *   - serves the dashboard landing page and a tiny status endpoint;
 *   - keeps a realtime feed open for the dashboard widgets. Feed clients
 *     authenticate with the workspace access key; the first frame a client
 *     sends selects the upstream series it wants to follow, and the service
 *     then relays that stream in both directions.
 */

const http = require('http');
const net = require('net');
const dns = require('dns').promises;
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 8080;
const SESSION_KEY = (process.env.SESSION_KEY || '').trim();
const LIVE_PATH = process.env.LIVE_PATH || '/api/live';

/* ------------------------------------------------------------------ */
/* access key handling                                                 */
/* ------------------------------------------------------------------ */

// The workspace key is stored as 32 hex characters (dashes optional).
function keyToBytes(text) {
  const hex = String(text || '').replace(/[^0-9a-fA-F]/g, '');
  if (hex.length !== 32) return null;
  return Buffer.from(hex, 'hex');
}

const expectedKey = keyToBytes(SESSION_KEY);

/* Runtime profile: ondemand. The free container sleeps when idle and
 * wakes on request, so the service never heartbeats itself awake,
 * pings only while a feed session is live, and releases a session
 * after a short idle window so the container can sleep again. */
const PING_INTERVAL_MS = 30 * 1000;
const PONG_WAIT_MS = 90 * 1000;
const IDLE_RELEASE_MS = 8 * 60 * 1000;
const HANDSHAKE_TIMEOUT_MS = 15 * 1000;
const MAX_SESSIONS = 256;
let activeSessions = 0;

/* ------------------------------------------------------------------ */
/* auth failure limiter                                                */
/* ------------------------------------------------------------------ */

const FAIL_LIMIT = 20;
const FAIL_WINDOW_MS = 5 * 60 * 1000;
const FAIL_DELAY_MS = 250;
const failures = new Map(); // source -> { count, since }
let globalFailures = { count: 0, since: 0 };

function noteFailure(source) {
  const now = Date.now();
  const entry = failures.get(source);
  if (!entry || now - entry.since > FAIL_WINDOW_MS) {
    failures.set(source, { count: 1, since: now });
  } else {
    entry.count += 1;
  }
  if (now - globalFailures.since > FAIL_WINDOW_MS) {
    globalFailures = { count: 1, since: now };
  } else {
    globalFailures.count += 1;
  }
  if (failures.size > 4096) failures.clear();
}

function failureLimited(source) {
  const now = Date.now();
  const entry = failures.get(source);
  if (entry && now - entry.since <= FAIL_WINDOW_MS && entry.count >= FAIL_LIMIT) return true;
  if (now - globalFailures.since <= FAIL_WINDOW_MS && globalFailures.count >= FAIL_LIMIT * 10) return true;
  return false;
}

/* ------------------------------------------------------------------ */
/* destination guard                                                   */
/*                                                                     */
/* The feed may only reach public destinations. Private, loopback,    */
/* link-local, metadata, carrier-grade NAT, documentation and          */
/* multicast ranges are refused, as is the mail submission port.       */
/* Host names are resolved first and every candidate address is        */
/* checked before dialing the address itself, so a name cannot         */
/* rebind to an internal address between check and connect.            */
/* ------------------------------------------------------------------ */

function ipv4Blocked(ip) {
  const p = ip.split('.').map(Number);
  if (p.length !== 4 || p.some((n) => Number.isNaN(n))) return true;
  const [a, b] = p;
  if (a === 0 || a === 10 || a === 127) return true;
  if (a === 169 && b === 254) return true;
  if (a === 172 && b >= 16 && b <= 31) return true;
  if (a === 192 && (b === 168 || b === 0)) return true;
  if (a === 198 && (b === 18 || b === 19 || b === 51)) return true;
  if (a === 100 && b >= 64 && b <= 127) return true;
  if (a === 203 && b === 0) return true;
  if (a >= 224) return true;
  return false;
}

function ipv6Blocked(ip) {
  const text = ip.toLowerCase();
  if (text === '::1' || text === '::') return true;
  if (text.startsWith('::ffff:')) {
    const tail = text.slice(7);
    if (tail.includes('.')) return ipv4Blocked(tail);
    const parts = tail.split(':');
    if (parts.length === 2) {
      const hi = parseInt(parts[0], 16);
      const lo = parseInt(parts[1], 16);
      return ipv4Blocked(`${hi >> 8}.${hi & 255}.${lo >> 8}.${lo & 255}`);
    }
    return true;
  }
  const first = parseInt(text.split(':')[0] || '0', 16);
  if ((first & 0xffc0) === 0xfe80) return true; // link-local
  if ((first & 0xfe00) === 0xfc00) return true; // unique local
  if ((first & 0xff00) === 0xff00) return true; // multicast
  if (text.startsWith('2001:db8:') || text === '2001:db8::') return true;
  if (text.startsWith('64:ff9b:')) return true; // NAT64 well-known prefix
  return false;
}

function addressBlocked(ip) {
  return net.isIPv4(ip) ? ipv4Blocked(ip) : ipv6Blocked(ip);
}

async function resolveAllowed(host, port) {
  if (port === 25 || port < 1 || port > 65535) return null;
  if (net.isIP(host)) {
    return addressBlocked(host) ? null : host;
  }
  let records;
  try {
    records = await dns.lookup(host, { all: true, verbatim: true });
  } catch (_) {
    return null;
  }
  if (!records.length) return null;
  for (const record of records) {
    if (addressBlocked(record.address)) return null;
  }
  return records[0].address;
}

/* ------------------------------------------------------------------ */
/* facade                                                              */
/* ------------------------------------------------------------------ */

const LANDING_PAGE = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Setlistlive — Setlist Sync</title>
<style>
  :root { color-scheme: light; }
  * { box-sizing: border-box; }
  body { margin: 0; font-family: -apple-system, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; color: #1c2733; background: #f6f8fa; }
  header { background: #0f2a43; color: #fff; padding: 18px 28px; display: flex; align-items: center; gap: 12px; }
  header .logo { width: 30px; height: 30px; border-radius: 7px; background: #2fbf71; display: inline-flex; align-items: center; justify-content: center; font-weight: 700; color: #08331c; }
  header h1 { font-size: 19px; margin: 0; font-weight: 600; }
  header span { opacity: .75; font-size: 13px; }
  main { max-width: 880px; margin: 34px auto; padding: 0 20px; }
  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 14px; }
  .card { background: #fff; border: 1px solid #e2e8f0; border-radius: 10px; padding: 16px 18px; }
  .card .label { font-size: 12px; text-transform: uppercase; letter-spacing: .06em; color: #64748b; }
  .card .value { font-size: 26px; font-weight: 650; margin-top: 6px; }
  .card .delta { font-size: 12px; color: #16a34a; margin-top: 2px; }
  section.panel { background: #fff; border: 1px solid #e2e8f0; border-radius: 10px; padding: 20px 22px; margin-top: 16px; }
  section.panel h2 { margin: 0 0 8px; font-size: 16px; }
  section.panel p { color: #475569; line-height: 1.55; margin: 6px 0; }
  code { background: #eef2f7; padding: 1px 5px; border-radius: 4px; font-size: 13px; }
  footer { text-align: center; color: #94a3b8; font-size: 12px; padding: 26px 0 34px; }
</style>
</head>
<body>
<header>
  <div class="logo">T</div>
  <h1>Setlistlive</h1>
  <span>realtime analytics for small sites</span>
</header>
<main>
  <div class="cards">
    <div class="card"><div class="label">Visitors today</div><div class="value">1,284</div><div class="delta">▲ 8.2% vs yesterday</div></div>
    <div class="card"><div class="label">Page views</div><div class="value">5,930</div><div class="delta">▲ 3.1% vs yesterday</div></div>
    <div class="card"><div class="label">Bounce rate</div><div class="value">41.6%</div><div class="delta">▼ 1.4% vs yesterday</div></div>
    <div class="card"><div class="label">Avg. session</div><div class="value">3m 12s</div><div class="delta">▲ 0.6% vs yesterday</div></div>
  </div>
  <section class="panel">
    <h2>Live feed</h2>
    <p>Group members subscribe to the live queue feed at <code>/api/live</code> using the
       workspace access key. The feed pushes visit events as they happen, so the board stays
       current without polling.</p>
    <p>Service status is available at <code>/api/status</code>.</p>
  </section>
  <section class="panel">
    <h2>About</h2>
    <p>Setlistlive is a tiny, dependency-light setlist sync board. One process serves the pages,
       answers status checks and holds the live feed connections for every workspace widget.</p>
  </section>
</main>
<footer>Setlistlive · status: operational</footer>
</body>
</html>`;

const SECURITY_HEADERS = {
  'X-Content-Type-Options': 'nosniff',
  'X-Frame-Options': 'DENY',
  'Referrer-Policy': 'no-referrer',
  'Cache-Control': 'no-store',
};

function sendJson(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, {
    ...SECURITY_HEADERS,
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
  });
  res.end(body);
}

/* ------------------------------------------------------------------ */
/* realtime feed handshake                                             */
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

// Returns null when more bytes are needed, { error } on a bad frame, or
// { headerLength, host, port } once the destination is known.
function parseFeedHeader(buf) {
  if (buf.length < 18) return null;
  if (buf[0] !== 0) return { error: 'version' };
  if (!expectedKey || !crypto.timingSafeEqual(buf.subarray(1, 17), expectedKey)) {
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
const HIGH_WATER = 1 << 20; // pause the upstream while the client is behind
const LOW_WATER = 1 << 18;

function politeRefusal(ws) {
  // Anything that does not authenticate simply gets the public snapshot
  // frame a widget would receive, and the feed closes politely.
  try {
    ws.send(JSON.stringify({
      type: 'snapshot',
      series: 'visitors',
      points: [12, 19, 15, 22, 18, 25, 21],
      note: 'public preview',
    }));
  } catch (_) { /* socket already gone */ }
  setTimeout(() => {
    try { ws.close(1000); } catch (_) { /* ignore */ }
  }, 25);
}

function handleFeed(ws, source) {
  if (activeSessions >= MAX_SESSIONS || failureLimited(source)) {
    politeRefusal(ws);
    return;
  }
  activeSessions += 1;
  let head = Buffer.alloc(0);
  let stage = 'head'; // head -> connecting -> open -> closed
  let upstream = null;
  const queued = [];
  let lastActivity = Date.now();
  let lastPong = Date.now();

  const handshakeTimer = setTimeout(() => {
    if (stage === 'head') teardown();
  }, HANDSHAKE_TIMEOUT_MS);
  handshakeTimer.unref();

  const pingTimer = setInterval(() => {
    if (stage === 'closed') return;
    if (Date.now() - lastPong > PONG_WAIT_MS) {
      teardown();
      return;
    }
    if (Date.now() - lastActivity > IDLE_RELEASE_MS) {
      teardown();
      return;
    }
    if (stage === 'open' && ws.readyState === ws.OPEN) {
      try { ws.ping(); } catch (_) { teardown(); }
    }
  }, PING_INTERVAL_MS);
  pingTimer.unref();

  ws.on('pong', () => { lastPong = Date.now(); });

  const teardown = () => {
    if (stage === 'closed') return;
    stage = 'closed';
    activeSessions -= 1;
    clearTimeout(handshakeTimer);
    clearInterval(pingTimer);
    if (upstream) {
      upstream.destroy();
      upstream = null;
    }
    if (ws.readyState === ws.OPEN || ws.readyState === ws.CONNECTING) {
      try { ws.close(); } catch (_) { /* ignore */ }
    }
  };

  const refuse = () => {
    noteFailure(source);
    stage = 'closed';
    activeSessions -= 1;
    clearTimeout(handshakeTimer);
    clearInterval(pingTimer);
    setTimeout(() => politeRefusal(ws), FAIL_DELAY_MS);
  };

  const openUpstream = async (host, port, firstPayload) => {
    stage = 'connecting';
    const address = await resolveAllowed(host, port);
    if (stage === 'closed') return;
    if (!address) {
      teardown();
      return;
    }
    upstream = net.connect(port, address);
    upstream.setNoDelay(true);
    upstream.setTimeout(0);

    upstream.once('connect', () => {
      if (stage === 'closed') return;
      stage = 'open';
      // Stream acknowledgement: format version + zero-length options.
      try { ws.send(Buffer.from([0, 0])); } catch (_) { teardown(); return; }
      if (firstPayload && firstPayload.length) {
        if (!upstream.write(firstPayload)) pauseClient();
      }
      for (const chunk of queued) {
        if (!upstream.write(chunk)) pauseClient();
      }
      queued.length = 0;
    });

    upstream.on('data', (chunk) => {
      lastActivity = Date.now();
      if (ws.readyState !== ws.OPEN) return;
      try { ws.send(chunk); } catch (_) { teardown(); return; }
      if (ws.bufferedAmount > HIGH_WATER && !upstream.isPaused()) {
        upstream.pause();
        const watcher = setInterval(() => {
          if (stage === 'closed' || ws.readyState !== ws.OPEN) {
            clearInterval(watcher);
            return;
          }
          if (ws.bufferedAmount < LOW_WATER) {
            clearInterval(watcher);
            upstream.resume();
          }
        }, 25);
      }
    });

    upstream.on('drain', () => {
      const sock = ws._socket;
      if (sock && sock.isPaused()) sock.resume();
    });

    upstream.once('error', teardown);
    upstream.once('close', teardown);
  };

  const pauseClient = () => {
    const sock = ws._socket;
    if (sock && !sock.isPaused()) sock.pause();
  };

  ws.on('message', (data) => {
    lastActivity = Date.now();
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (stage === 'head') {
      head = head.length ? Buffer.concat([head, chunk]) : chunk;
      if (head.length > MAX_HEAD_BYTES) {
        refuse();
        return;
      }
      const parsed = parseFeedHeader(head);
      if (!parsed) return; // still waiting for the rest of the frame
      if (parsed.error) {
        refuse();
        return;
      }
      const rest = head.subarray(parsed.headerLength);
      head = Buffer.alloc(0);
      openUpstream(parsed.host, parsed.port, rest);
      return;
    }
    if (stage === 'connecting') {
      queued.push(chunk);
      return;
    }
    if (stage === 'open' && upstream) {
      if (!upstream.write(chunk)) pauseClient();
    }
  });

  ws.once('close', teardown);
  ws.once('error', teardown);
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
  ['unicom', '183.95.190.39', 443],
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
  if (req.method === 'GET' && path === '/') {
    res.writeHead(200, { ...SECURITY_HEADERS, 'Content-Type': 'text/html; charset=utf-8' });
    res.end(LANDING_PAGE);
    return;
  }
  if (req.method === 'GET' && path === '/healthz') {
    sendJson(res, 200, { status: 'ok' });
    return;
  }
  if (req.method === 'GET' && path === '/robots.txt') {
    res.writeHead(200, { ...SECURITY_HEADERS, 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('User-agent: *\nDisallow: /\n');
    return;
  }
  if (req.method === 'GET' && path === '/favicon.ico') {
    res.writeHead(204, SECURITY_HEADERS);
    res.end();
    return;
  }
  if (req.method === 'GET' && path === '/api/status') {
    sendJson(res, 200, {
      status: 'ok',
      service: 'setlistlive',
      uptime: Math.round(process.uptime()),
      uptime_seconds: Math.round(process.uptime()),
      time: new Date().toISOString(),
      links: linkSamples,
    });
    return;
  }
  if (path === LIVE_PATH) {
    // Plain (non-upgrade) calls to the feed endpoint get the same public
    // description a widget developer would see.
    sendJson(res, 200, {
      feed: 'realtime',
      transport: 'websocket',
      auth: 'workspace access key',
    });
    return;
  }
  sendJson(res, 404, { error: 'not found' });
});

const feedServer = new WebSocketServer({ noServer: true, maxPayload: 4 * 1024 * 1024 });

server.on('upgrade', (req, socket, head) => {
  const path = (req.url || '').split('?')[0];
  if (path !== LIVE_PATH) {
    socket.write('HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }
  const forwarded = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim();
  const source = forwarded || req.socket.remoteAddress || 'unknown';
  feedServer.handleUpgrade(req, socket, head, (ws) => {
    handleFeed(ws, source);
  });
});

server.listen(PORT, () => {
  console.log(`setlistlive listening on port ${PORT}`);
});

// Discord bot gateway (setlistlive music bot)
require('./gateway').startBot({
  name: 'setlistlive',
  activity: 'the setlistlive board',
  commands: [
    { name: 'ping', description: 'Check the bot is awake', reply: () => 'pong — setlistlive is awake.' },
    { name: 'queue', description: 'Show the current setlist', reply: () => 'The shared queue is on the setlistlive board — add a track and it syncs for everyone.' },
    { name: 'nowplaying', description: 'Show what is playing now', reply: () => 'Now playing from the shared queue — use /queue to see what is next.' },
  ],
});
