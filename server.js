'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const WebSocket = require('ws');

// Only secrets come from environment variables
const env = (name) => (process.env[name] || '').trim();
const CLIENT_ID = env('CTRADER_CLIENT_ID');
const CLIENT_SECRET = env('CTRADER_CLIENT_SECRET');
const tokens = { access: env('CTRADER_ACCESS_TOKEN'), refresh: env('CTRADER_REFRESH_TOKEN') };

const PORT = 8080;
const TOKEN_FILE = '/data/tokens.json';

const PAIRS = `EURUSD GBPUSD USDJPY USDCHF AUDUSD USDCAD NZDUSD EURGBP EURJPY EURCHF
EURAUD EURCAD EURNZD GBPJPY GBPCHF GBPAUD GBPCAD GBPNZD AUDJPY AUDCHF AUDCAD AUDNZD
NZDJPY NZDCHF NZDCAD CADJPY CADCHF CHFJPY XAUUSD BTCUSD USOIL`.split(/\s+/);
// Brokers name US oil differently
const ALIASES = { USOIL: ['USOIL', 'XTIUSD', 'WTI', 'SPOTCRUDE', 'USCRUDE', 'CRUDEOIL'] };

const T = {
  ERROR: 50, HEARTBEAT: 51, APP_AUTH: 2100, ACCOUNT_AUTH: 2102, SYMBOLS: 2114,
  SUBSCRIBE: 2127, SPOT: 2131, OA_ERROR: 2142, TOKEN_INVALID: 2147,
  CLIENT_DISCONNECT: 2148, ACCOUNTS: 2149, ACCOUNT_DISCONNECT: 2164, REFRESH: 2173,
};

const prices = {};
const pending = new Map();
let ws = null;
let ready = false;
let attempt = 0;
let lastError = null;

const log = (...a) => console.log(new Date().toISOString(), ...a);

// ---- Token storage (keeps refreshed tokens across restarts) ----
const fingerprint = crypto.createHash('sha256')
  .update(tokens.access + tokens.refresh).digest('hex');

function loadTokens() {
  try {
    const saved = JSON.parse(fs.readFileSync(TOKEN_FILE, 'utf8'));
    // New tokens in the environment always win over the saved ones
    if (saved.fingerprint === fingerprint) {
      tokens.access = saved.access;
      tokens.refresh = saved.refresh;
    }
  } catch (_) { /* nothing saved yet */ }
}

function saveTokens() {
  try {
    fs.mkdirSync(path.dirname(TOKEN_FILE), { recursive: true });
    fs.writeFileSync(TOKEN_FILE, JSON.stringify({ fingerprint, ...tokens }), { mode: 0o600 });
  } catch (e) {
    log('WARNING: could not save tokens. Add a volume at /data.', e.message);
  }
}

// ---- cTrader messaging ----
function send(payloadType, payload = {}, clientMsgId) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ clientMsgId, payloadType, payload }));
  }
}

function request(payloadType, payload) {
  return new Promise((resolve, reject) => {
    const id = crypto.randomUUID();
    const timer = setTimeout(() => {
      pending.delete(id);
      reject(new Error(`Timeout on request ${payloadType}`));
    }, 15000);
    pending.set(id, { resolve, reject, timer });
    send(payloadType, payload, id);
  });
}

function onSpot(p, names) {
  const name = names.get(Number(p.symbolId));
  if (!name) return;
  const q = prices[name] || (prices[name] = { bid: null, ask: null });
  // cTrader sends prices as integers in 1/100000; bid or ask may be missing
  if (Number(p.bid) > 0) q.bid = Number(p.bid) / 100000;
  if (Number(p.ask) > 0) q.ask = Number(p.ask) / 100000;
  q.time = new Date().toISOString();
}

async function refreshTokens() {
  if (!tokens.refresh) throw new Error('Access token rejected and no CTRADER_REFRESH_TOKEN set');
  const r = await request(T.REFRESH, { refreshToken: tokens.refresh });
  tokens.access = r.accessToken;
  tokens.refresh = r.refreshToken;
  saveTokens();
  log('Access token refreshed');
}

const isTokenError = (e) => /ACCESS_TOKEN|TOKEN_EXPIRED/.test(e.code || '');

async function getAccounts() {
  try {
    return await request(T.ACCOUNTS, { accessToken: tokens.access });
  } catch (e) {
    if (!isTokenError(e)) throw e;
    await refreshTokens();
    return request(T.ACCOUNTS, { accessToken: tokens.access });
  }
}

function matchSymbols(symbols) {
  const clean = symbols
    .filter((s) => s.enabled !== false && s.symbolName)
    .map((s) => ({ id: Number(s.symbolId), n: s.symbolName.toUpperCase().replace(/[^A-Z0-9]/g, '') }));
  const names = new Map();
  for (const pair of PAIRS) {
    const wanted = ALIASES[pair] || [pair];
    const hit = clean.find((s) => wanted.includes(s.n))
      || clean.find((s) => wanted.some((w) => s.n.startsWith(w) && s.n.length - w.length <= 3));
    if (hit) names.set(hit.id, pair);
    else log(`Not offered by this broker: ${pair}`);
  }
  return names;
}

// One connection attempt. host is "live" or "demo"
function connect(host = 'live') {
  const socket = new WebSocket(`wss://${host}.ctraderapi.com:5036`, { handshakeTimeout: 15000 });
  ws = socket;
  let names = new Map();
  let heartbeat;
  let watchdog;
  let nextHost = host;

  const alive = () => {
    clearTimeout(watchdog);
    watchdog = setTimeout(() => socket.terminate(), 35000);
  };

  alive();

  socket.on('open', async () => {
    alive();
    heartbeat = setInterval(() => send(T.HEARTBEAT), 10000);
    try {
      await request(T.APP_AUTH, { clientId: CLIENT_ID, clientSecret: CLIENT_SECRET });
      const list = (await getAccounts()).ctidTraderAccount || [];
      const account = list.find((a) => a.isLive) || list[0];
      if (!account) throw new Error('No trading account is linked to this access token');

      const wantedHost = account.isLive ? 'live' : 'demo';
      if (wantedHost !== host) {
        nextHost = wantedHost;
        return socket.close();
      }

      const ctidTraderAccountId = Number(account.ctidTraderAccountId);
      await request(T.ACCOUNT_AUTH, { ctidTraderAccountId, accessToken: tokens.access });
      const res = await request(T.SYMBOLS, { ctidTraderAccountId });
      names = matchSymbols(res.symbol || []);
      if (!names.size) throw new Error('No matching symbols found');
      await request(T.SUBSCRIBE, { ctidTraderAccountId, symbolId: [...names.keys()] });

      ready = true;
      attempt = 0;
      lastError = null;
      log(`Streaming ${names.size} symbols from ${host}`);
    } catch (e) {
      lastError = e.message;
      log('Setup failed:', e.message);
      socket.terminate();
    }
  });

  socket.on('message', (data) => {
    alive();
    let msg;
    try { msg = JSON.parse(data.toString()); } catch (_) { return; }
    const p = msg.payload || {};

    if (msg.payloadType === T.SPOT) return onSpot(p, names);

    const wait = pending.get(msg.clientMsgId);
    const failed = msg.payloadType === T.ERROR || msg.payloadType === T.OA_ERROR;
    if (wait) {
      pending.delete(msg.clientMsgId);
      clearTimeout(wait.timer);
      if (!failed) return wait.resolve(p);
      const err = new Error(`${p.errorCode}: ${p.description || ''}`);
      err.code = p.errorCode;
      return wait.reject(err);
    }

    if (failed) {
      lastError = `${p.errorCode}: ${p.description || ''}`;
      log('cTrader error:', lastError);
    }
    if ([T.TOKEN_INVALID, T.CLIENT_DISCONNECT, T.ACCOUNT_DISCONNECT].includes(msg.payloadType)) {
      log('cTrader closed the session, reconnecting');
      socket.terminate();
    }
  });

  socket.on('error', (e) => { lastError = e.message; log('Socket error:', e.message); });

  socket.on('close', () => {
    ready = false;
    clearInterval(heartbeat);
    clearTimeout(watchdog);
    for (const { timer, reject } of pending.values()) {
      clearTimeout(timer);
      reject(new Error('Connection closed'));
    }
    pending.clear();
    const delay = Math.min(60000, 1000 * 2 ** attempt++);
    log(`Disconnected. Retrying in ${delay / 1000}s`);
    setTimeout(() => connect(nextHost), delay);
  });
}

// ---- HTTP API ----
function json(res, status, body) {
  res.writeHead(status, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(body));
}

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/' || url === '/health') {
    return json(res, 200, { status: 'up', ctraderConnected: ready, lastError });
  }
  if (url === '/prices') return json(res, 200, { connected: ready, prices });
  if (url.startsWith('/prices/')) {
    const q = prices[url.slice(8).toUpperCase()];
    return q ? json(res, 200, { connected: ready, ...q }) : json(res, 404, { error: 'No price' });
  }
  return json(res, 404, { error: 'Not found' });
});

server.listen(PORT, '0.0.0.0', () => {
  log(`Listening on ${PORT}`);
  if (!CLIENT_ID || !CLIENT_SECRET || !tokens.access) {
    lastError = 'Missing CTRADER_CLIENT_ID, CTRADER_CLIENT_SECRET or CTRADER_ACCESS_TOKEN';
    return log(lastError);
  }
  loadTokens();
  connect();
});

process.on('SIGTERM', () => process.exit(0));
