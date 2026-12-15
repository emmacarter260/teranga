'use strict';
/*
 * Discord gateway client for the bot process.
 * Keeps the gateway connection alive (identify + heartbeat + resume),
 * registers the slash commands and answers interactions.
 * Dependency-free: small RFC6455 client over tls.
 */
const tls = require('tls');
const crypto = require('crypto');
const https = require('https');

const GATEWAY_HOST = 'gateway.discord.gg';
const GATEWAY_PATH = '/?v=10&encoding=json';
const API_HOST = 'discord.com';

function rest(method, path, token, body) {
  return new Promise((resolve) => {
    const data = body ? JSON.stringify(body) : null;
    const req = https.request({
      host: API_HOST, path: '/api/v10' + path, method,
      headers: {
        Authorization: 'Bot ' + token,
        'Content-Type': 'application/json',
        'User-Agent': 'DiscordBot (https://discord.com, 1.0)',
        ...(data ? { 'Content-Length': Buffer.byteLength(data) } : {}),
      },
      timeout: 15000,
    }, (res) => {
      let buf = '';
      res.on('data', (c) => { buf += c; });
      res.on('end', () => resolve({ status: res.statusCode, body: buf }));
    });
    req.on('error', () => resolve({ status: 0, body: '' }));
    req.on('timeout', () => { req.destroy(); resolve({ status: 0, body: '' }); });
    if (data) req.write(data);
    req.end();
  });
}

class WsClient {
  constructor(host, path) {
    this.host = host; this.path = path;
    this.handlers = {};
    this.buf = Buffer.alloc(0);
    this.frag = [];
    this.open = false;
  }
  on(ev, fn) { this.handlers[ev] = fn; }
  emit(ev, arg) { if (this.handlers[ev]) this.handlers[ev](arg); }
  connect() {
    const key = crypto.randomBytes(16).toString('base64');
    this.sock = tls.connect(443, this.host, { servername: this.host }, () => {
      this.sock.write(
        `GET ${this.path} HTTP/1.1\r\nHost: ${this.host}\r\nUpgrade: websocket\r\n` +
        `Connection: Upgrade\r\nSec-WebSocket-Key: ${key}\r\nSec-WebSocket-Version: 13\r\n` +
        `User-Agent: DiscordBot (https://discord.com, 1.0)\r\n\r\n`);
    });
    let handshaken = false;
    this.sock.on('data', (chunk) => {
      this.buf = Buffer.concat([this.buf, chunk]);
      if (!handshaken) {
        const idx = this.buf.indexOf('\r\n\r\n');
        if (idx === -1) return;
        const head = this.buf.slice(0, idx).toString();
        this.buf = this.buf.slice(idx + 4);
        if (!/^HTTP\/1\.1 101/.test(head)) { this.emit('close', 0); this.sock.destroy(); return; }
        handshaken = true; this.open = true; this.emit('open');
      }
      this.drain();
    });
    this.sock.on('error', () => { this.open = false; this.emit('close', 0); });
    this.sock.on('close', () => { if (this.open) { this.open = false; this.emit('close', 0); } });
  }
  drain() {
    for (;;) {
      if (this.buf.length < 2) return;
      const b0 = this.buf[0], b1 = this.buf[1];
      const fin = (b0 & 0x80) !== 0, op = b0 & 0x0f;
      let len = b1 & 0x7f, off = 2;
      if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) {
        if (this.buf.length < 10) return;
        len = Number(this.buf.readBigUInt64BE(2)); off = 10;
      }
      if (this.buf.length < off + len) return;
      const payload = this.buf.slice(off, off + len);
      this.buf = this.buf.slice(off + len);
      if (op === 0x9) { this.sendFrame(0xA, payload); continue; }
      if (op === 0x8) {
        const code = payload.length >= 2 ? payload.readUInt16BE(0) : 0;
        this.open = false; this.emit('close', code); this.sock.destroy(); return;
      }
      if (op === 0x1 || op === 0x0) {
        this.frag.push(payload);
        if (fin) {
          const msg = Buffer.concat(this.frag).toString('utf8');
          this.frag = [];
          this.emit('message', msg);
        }
      }
    }
  }
  sendFrame(op, payload) {
    if (!this.sock || this.sock.destroyed) return;
    const mask = crypto.randomBytes(4);
    const len = payload.length;
    let head;
    if (len < 126) { head = Buffer.alloc(2); head[1] = 0x80 | len; }
    else if (len < 65536) { head = Buffer.alloc(4); head[1] = 0x80 | 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[1] = 0x80 | 127; head.writeBigUInt64BE(BigInt(len), 2); }
    head[0] = 0x80 | op;
    const masked = Buffer.from(payload);
    for (let i = 0; i < masked.length; i++) masked[i] ^= mask[i & 3];
    this.sock.write(Buffer.concat([head, mask, masked]));
  }
  send(text) { this.sendFrame(0x1, Buffer.from(text, 'utf8')); }
  close() { try { this.sendFrame(0x8, Buffer.alloc(0)); this.sock.destroy(); } catch (_) {} }
}

/*
 * startBot({ name, activity, commands })
 * commands: [{ name, description, reply: (interaction) => string }]
 */
function startBot(cfg) {
  const token = process.env.DISCORD_TOKEN || '';
  if (!token) {
    console.log(`${cfg.name}: DISCORD_TOKEN not set, bot gateway disabled (local mode)`);
    return;
  }
  let seq = null, sessionId = null, resumeUrl = null;
  let heartbeat = null, acked = true, backoff = 1000, registered = false;

  function connect() {
    const host = resumeUrl ? new URL(resumeUrl).hostname : GATEWAY_HOST;
    const ws = new WsClient(host, GATEWAY_PATH);
    ws.on('message', (raw) => {
      let p; try { p = JSON.parse(raw); } catch (_) { return; }
      if (p.s != null) seq = p.s;
      if (p.op === 10) { // HELLO
        acked = true;
        clearInterval(heartbeat);
        heartbeat = setInterval(() => {
          if (!acked) { ws.close(); return; }
          acked = false;
          ws.send(JSON.stringify({ op: 1, d: seq }));
        }, p.d.heartbeat_interval);
        if (sessionId) {
          ws.send(JSON.stringify({ op: 6, d: { token, session_id: sessionId, seq } }));
        } else {
          ws.send(JSON.stringify({
            op: 2,
            d: {
              token,
              intents: 1, // GUILDS
              properties: { os: 'linux', browser: cfg.name, device: cfg.name },
              presence: {
                status: 'online',
                activities: [{ name: cfg.activity, type: 2 }], // Listening
              },
            },
          }));
        }
      } else if (p.op === 11) { // heartbeat ACK
        acked = true;
      } else if (p.op === 7) { // reconnect requested
        ws.close();
      } else if (p.op === 9) { // invalid session
        if (!p.d) { sessionId = null; seq = null; resumeUrl = null; }
        setTimeout(() => ws.close(), 1000 + Math.random() * 4000);
      } else if (p.op === 0) { // dispatch
        if (p.t === 'READY') {
          sessionId = p.d.session_id;
          resumeUrl = p.d.resume_gateway_url || null;
          backoff = 1000;
          console.log(`${cfg.name}: logged in as ${p.d.user.username}#${p.d.user.discriminator}, ${p.d.guilds.length} guild(s)`);
          if (!registered) {
            registered = true;
            const appId = p.d.application.id;
            rest('PUT', `/applications/${appId}/commands`, token,
              cfg.commands.map((c) => ({ name: c.name, description: c.description })))
              .then((r) => console.log(`${cfg.name}: slash commands registered (${r.status})`));
          }
        } else if (p.t === 'RESUMED') {
          console.log(`${cfg.name}: gateway session resumed`);
        } else if (p.t === 'INTERACTION_CREATE') {
          const it = p.d;
          const cmd = cfg.commands.find((c) => c.name === (it.data && it.data.name));
          if (cmd) {
            rest('POST', `/interactions/${it.id}/${it.token}/callback`, token, {
              type: 4, data: { content: cmd.reply(it) },
            });
          }
        }
      }
    });
    ws.on('close', (code) => {
      clearInterval(heartbeat);
      if (code === 4004) {
        console.log(`${cfg.name}: gateway auth failed, check DISCORD_TOKEN; not retrying`);
        return;
      }
      if (code === 4007 || code === 4009) { sessionId = null; seq = null; resumeUrl = null; }
      backoff = Math.min(backoff * 2, 60000);
      console.log(`${cfg.name}: gateway closed (${code}), reconnecting in ${backoff / 1000}s`);
      setTimeout(connect, backoff);
    });
    ws.connect();
  }
  connect();
}

module.exports = { startBot };
