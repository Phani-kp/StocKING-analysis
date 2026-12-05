// Live stock dashboard server.
// Streams trade prices from Yahoo Finance's public price stream and pushes a snapshot to the browser every second.
// Run: node server.mjs   then open http://localhost:8787
// Needs Node 22+ (built-in fetch and WebSocket). No npm packages.

import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';

const PORT = Number(process.env.PORT || 8787);
// Optional: set LOCK_TICKERS=1 to stop the ticker list being changed from the page.
const LOCKED = /^(1|true|yes)$/i.test(process.env.LOCK_TICKERS || '');
const DIR = path.dirname(fileURLToPath(import.meta.url));
const WATCH_FILE = path.join(DIR, 'watchlist.json');
const UA = { 'User-Agent': 'Mozilla/5.0' };

const DEFAULT_WATCH = {
  benchmarks: ['SPY', 'QQQ', 'IWM', '^VIX'],
  faang: ['META', 'AAPL', 'AMZN', 'NFLX', 'GOOGL'],
  nasdaq: ['MSFT', 'NVDA', 'TSLA', 'AVGO', 'AMD', 'PLTR', 'INTC', 'QCOM', 'CSCO', 'ADBE', 'MRVL'],
  under200: ['ANET', 'ABNB', 'CRM', 'TGT', 'DASH', 'BA', 'DUOL', 'FSLR', 'SHOP', 'DIS', 'VST', 'WMT', 'ELF', 'SBUX', 'UAL', 'LULU', 'CRDO'],
  under100: ['RBLX', 'NCLH', 'CELH', 'KR', 'TTD', 'CMG', 'RIOT', 'U', 'PINS', 'IONQ', 'CRWV', 'COIN', 'HOOD', 'UBER', 'PYPL', 'SOFI', 'NU', 'F', 'SNAP'],
  added: [],
};

let groups = DEFAULT_WATCH;
try {
  const saved = JSON.parse(fs.readFileSync(WATCH_FILE, 'utf8'));
  if (saved.faang) groups = saved;
  else { // older list: keep anything the user added, inside the new groups
    const known = new Set(Object.values(DEFAULT_WATCH).flat());
    const extra = Object.values(saved).flat().filter((s) => !known.has(s));
    groups = { ...DEFAULT_WATCH, added: extra };
  }
} catch {}
try { fs.writeFileSync(WATCH_FILE, JSON.stringify(groups, null, 2)); } catch {}
const saveGroups = () => { try { fs.writeFileSync(WATCH_FILE, JSON.stringify(groups, null, 2)); } catch {} };
const allSymbols = () => [...new Set(Object.values(groups).flat())];

// ---- state per symbol ----
const state = new Map(); // sym -> {...}
const tape = []; // recent trades across all symbols
let ticksThisSecond = 0, ticksPerSec = 0, totalTicks = 0;
let marketHours = null; // 0 pre, 1 regular, 2 post, 3 extended
let streamStatus = 'connecting';
let lastStreamMsg = 0;

function blank(sym) {
  return { sym, name: sym, price: null, prevClose: null, change: null, pct: null, volume: null, dayHigh: null, dayLow: null,
    time: null, ticks: 0, lastSize: null, dir: 0, bars: [], secs: [], exchange: '', session: null };
}

// ---- history from chart endpoint (1-minute bars, today incl. pre/post) ----
async function loadHistory(sym) {
  const s = state.get(sym) || blank(sym);
  state.set(sym, s);
  try {
    const r = await fetch(`https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(sym)}?range=1d&interval=1m&includePrePost=true`, { headers: UA });
    if (!r.ok) throw new Error('HTTP ' + r.status);
    const x = (await r.json()).chart.result[0];
    const m = x.meta, q = x.indicators.quote[0];
    s.name = m.shortName || m.longName || sym;
    s.prevClose = m.chartPreviousClose ?? m.previousClose ?? s.prevClose;
    s.exchange = m.fullExchangeName || '';
    s.regStart = m.currentTradingPeriod?.regular?.start * 1000;
    s.regEnd = m.currentTradingPeriod?.regular?.end * 1000;
    s.bars = (x.timestamp || []).map((t, i) => ({ t: t * 1000, c: q.close[i] })).filter((b) => b.c != null);
    if (s.price == null) {
      s.price = m.regularMarketPrice; s.volume = m.regularMarketVolume; s.dayHigh = m.regularMarketDayHigh; s.dayLow = m.regularMarketDayLow;
      s.time = m.regularMarketTime * 1000;
    }
    s.open = s.bars.find((b) => b.t >= s.regStart)?.c ?? null;
    recompute(s);
  } catch (e) { console.warn('history', sym, e.message); }
  await loadDaily(sym);
}
// 3 months of daily data: average volume, 52-week range, and the close 4 weeks ago (for the 4-week leaders)
async function loadDaily(sym) {
  const s = state.get(sym); if (!s) return;
  try {
    const r = await fetch(`https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(sym)}?range=3mo&interval=1d`, { headers: UA });
    const x = (await r.json()).chart.result[0];
    const v = (x.indicators.quote[0].volume || []).filter(Boolean).slice(0, -1); // exclude today
    s.avgVol = v.length ? Math.round(v.reduce((a, b) => a + b, 0) / v.length) : null;
    s.hi52 = x.meta.fiftyTwoWeekHigh; s.lo52 = x.meta.fiftyTwoWeekLow;
    // daily closes before today; the base is the last close at least 28 days ago
    const today = new Date().toLocaleDateString('en-CA', { timeZone: 'America/New_York' });
    const days = (x.timestamp || []).map((t, i) => ({ t: t * 1000, c: x.indicators.quote[0].close[i] }))
      .filter((b) => b.c != null && new Date(b.t).toLocaleDateString('en-CA', { timeZone: 'America/New_York' }) !== today);
    const cutoff = Date.now() - 28 * 86400e3;
    const i = days.findLastIndex((b) => b.t <= cutoff);
    if (i >= 0) { s.base4w = days[i].c; s.base4wTime = days[i].t; s.daily4w = days.slice(i).map((b) => b.c); }
  } catch {}
}
// refresh the daily numbers every hour so the 4-week base rolls forward
setInterval(async () => { for (const sym of allSymbols()) await loadDaily(sym); }, 3600e3);
function recompute(s) {
  if (s.price != null && s.prevClose) { s.change = s.price - s.prevClose; s.pct = (s.change / s.prevClose) * 100; }
}

// ---- minimal protobuf decoder for the price stream ----
function decode(b64) {
  const b = Buffer.from(b64, 'base64'); let i = 0; const o = {};
  const varint = () => { let r = 0n, sh = 0n; for (;;) { const x = b[i++]; r |= BigInt(x & 0x7f) << sh; sh += 7n; if (!(x & 0x80)) break; } return r; };
  while (i < b.length) {
    const key = Number(varint()), f = key >> 3, w = key & 7;
    if (w === 0) { const r = varint(); o[f] = { raw: Number(r), zz: Number((r >> 1n) ^ -(r & 1n)) }; }
    else if (w === 5) { o[f] = b.readFloatLE(i); i += 4; }
    else if (w === 1) { o[f] = b.readDoubleLE(i); i += 8; }
    else if (w === 2) { const l = Number(varint()); o[f] = b.subarray(i, i + l).toString(); i += l; }
    else break;
  }
  return o;
}

function onTick(d) {
  const sym = d[1]; if (!sym) return;
  const s = state.get(sym); if (!s) return;
  const price = d[2];
  if (typeof price !== 'number' || !isFinite(price)) return;
  const prev = s.price;
  s.price = +price.toFixed(4);
  s.dir = prev == null ? 0 : Math.sign(s.price - prev);
  s.time = d[3]?.zz || Date.now();
  if (d[9]) s.volume = d[9].zz;
  if (typeof d[10] === 'number') s.dayHigh = d[10];
  if (typeof d[11] === 'number') s.dayLow = d[11];
  if (d[22]) s.lastSize = d[22].zz;
  if (d[7]) { marketHours = d[7].raw; s.session = d[7].raw; }
  if (typeof d[12] === 'number' && s.prevClose == null) s.prevClose = s.price - d[12];
  recompute(s);
  s.ticks++; ticksThisSecond++; totalTicks++;
  // fold into the 1-minute bars
  const minute = Math.floor(s.time / 60000) * 60000;
  const last = s.bars[s.bars.length - 1];
  if (last && last.t === minute) last.c = s.price; else if (!last || minute > last.t) s.bars.push({ t: minute, c: s.price });
  tape.unshift({ sym, price: s.price, dir: s.dir, size: s.lastSize, time: s.time });
  if (tape.length > 60) tape.length = 60;
}

// ---- websocket with reconnect ----
let ws = null, backoff = 1000;
function connect() {
  streamStatus = 'connecting';
  try { ws = new WebSocket('wss://streamer.finance.yahoo.com/?version=2'); } catch (e) { return retry(); }
  ws.onopen = () => { streamStatus = 'live'; backoff = 1000; subscribe(); };
  ws.onmessage = (e) => {
    lastStreamMsg = Date.now();
    try { const m = JSON.parse(e.data); if (m.type === 'pricing' && m.message) onTick(decode(m.message)); } catch {}
  };
  ws.onerror = () => {};
  ws.onclose = () => { streamStatus = 'reconnecting'; retry(); };
}
function retry() { setTimeout(connect, backoff); backoff = Math.min(backoff * 2, 30000); }
function subscribe() { if (ws && ws.readyState === 1) ws.send(JSON.stringify({ subscribe: allSymbols() })); }
setInterval(subscribe, 60000); // refresh the subscription now and then

// Fallback: if the stream is quiet for 20s (closed market or a drop), refresh quotes from the chart endpoint
setInterval(() => {
  if (Date.now() - lastStreamMsg > 20000) for (const sym of allSymbols()) refreshQuote(sym);
}, 15000);
async function refreshQuote(sym) {
  try {
    const r = await fetch(`https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(sym)}?range=1d&interval=1m&includePrePost=true`, { headers: UA });
    if (!r.ok) return;
    const x = (await r.json()).chart.result[0]; const m = x.meta; const s = state.get(sym); if (!s) return;
    const q = x.indicators.quote[0];
    const bars = (x.timestamp || []).map((t, i) => ({ t: t * 1000, c: q.close[i] })).filter((b) => b.c != null);
    if (bars.length) s.bars = bars;
    const lastBar = bars[bars.length - 1];
    const newPrice = lastBar && lastBar.t > (m.regularMarketTime * 1000) ? lastBar.c : m.regularMarketPrice;
    s.dir = s.price == null ? 0 : Math.sign(newPrice - s.price);
    s.price = newPrice; s.volume = m.regularMarketVolume; s.dayHigh = m.regularMarketDayHigh; s.dayLow = m.regularMarketDayLow;
    s.time = Math.max(s.time || 0, lastBar ? lastBar.t : 0, m.regularMarketTime * 1000);
    recompute(s);
  } catch {}
}

// ---- every second: sample prices and push to browsers ----
const clients = new Set();
setInterval(() => {
  ticksPerSec = ticksThisSecond; ticksThisSecond = 0;
  const now = Date.now();
  for (const s of state.values()) {
    if (s.price == null) continue;
    s.secs.push({ t: now, p: s.price });
    if (s.secs.length > 900) s.secs.shift(); // keep the last 15 minutes of 1-second samples
  }
  if (!clients.size) return;
  const payload = JSON.stringify(snapshot(false));
  for (const res of clients) res.write(`data: ${payload}\n\n`);
}, 1000);

function snapshot(full) {
  const syms = {};
  for (const s of state.values()) {
    syms[s.sym] = { sym: s.sym, name: s.name, price: s.price, prevClose: s.prevClose, change: s.change, pct: s.pct, volume: s.volume,
      dayHigh: s.dayHigh, dayLow: s.dayLow, time: s.time, ticks: s.ticks, lastSize: s.lastSize, dir: s.dir, exchange: s.exchange,
      avgVol: s.avgVol ?? null, hi52: s.hi52 ?? null, lo52: s.lo52 ?? null, open: s.open ?? null, regStart: s.regStart, regEnd: s.regEnd,
      base4w: s.base4w ?? null, base4wTime: s.base4wTime ?? null, daily4w: s.daily4w ?? null,
      lastSec: s.secs.length ? s.secs[s.secs.length - 1] : null, lastBar: s.bars.length ? s.bars[s.bars.length - 1] : null,
      ...(full ? { bars: s.bars, secs: s.secs } : {}) };
  }
  return { now: Date.now(), locked: LOCKED, groups, syms, tape: tape.slice(0, 25), ticksPerSec, totalTicks, streamStatus, marketHours, lastStreamMsg, full };
}

// ---- small helpers: cache and JSON ----
const cache = new Map();
async function cached(key, ms, fn) {
  const hit = cache.get(key);
  if (hit && Date.now() - hit.at < ms) return hit.val;
  try { const val = await fn(); cache.set(key, { at: Date.now(), val }); return val; }
  catch { return hit ? hit.val : []; }
}
function sendJSON(res, v) { res.writeHead(200, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(v)); }

// ---- http ----
// Optional password for a personal website. Set SITE_PASSWORD and the browser asks for it
// (any user name works). Leave it unset on your own computer.
const SITE_PASSWORD = process.env.SITE_PASSWORD || '';
function authorized(req) {
  if (!SITE_PASSWORD) return true;
  const m = /^Basic (.+)$/i.exec(req.headers.authorization || '');
  if (!m) return false;
  const pass = Buffer.from(m[1], 'base64').toString().split(':').slice(1).join(':');
  const a = Buffer.from(pass), b = Buffer.from(SITE_PASSWORD);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/health') { res.writeHead(200); return res.end('ok'); }
  if (!authorized(req)) {
    res.writeHead(401, { 'WWW-Authenticate': 'Basic realm="Live Tape", charset="UTF-8"' });
    return res.end('Password required');
  }
  if (url.pathname === '/stream') {
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
    res.write(`data: ${JSON.stringify(snapshot(true))}\n\n`);
    clients.add(res); req.on('close', () => clients.delete(res));
    return;
  }
  if (url.pathname === '/api/symbol' && (req.method === 'POST' || req.method === 'DELETE')) {
    if (LOCKED) { res.writeHead(403); return res.end('Ticker list is locked on this site'); }
    const sym = String(url.searchParams.get('sym') || '').toUpperCase().trim();
    if (!/^[\^A-Z0-9.\-=]{1,12}$/.test(sym)) { res.writeHead(400); return res.end('Bad symbol'); }
    if (req.method === 'POST') {
      if (!allSymbols().includes(sym)) { groups.added = [...(groups.added || []), sym]; saveGroups(); state.set(sym, blank(sym)); await loadHistory(sym); subscribe(); }
      if (state.get(sym)?.price == null) { // unknown ticker: undo
        for (const k of Object.keys(groups)) groups[k] = groups[k].filter((x) => x !== sym); state.delete(sym); saveGroups();
        res.writeHead(404); return res.end('No data for ' + sym);
      }
    } else {
      for (const k of Object.keys(groups)) groups[k] = groups[k].filter((x) => x !== sym);
      state.delete(sym); saveGroups();
      if (ws && ws.readyState === 1) ws.send(JSON.stringify({ unsubscribe: [sym] }));
    }
    // send everyone a full snapshot so new charts get their history
    const payload = JSON.stringify(snapshot(true));
    for (const c of clients) c.write(`data: ${payload}\n\n`);
    res.writeHead(200); return res.end('ok');
  }
  if (url.pathname === '/api/search') {
    // search the whole market by ticker or company name
    const q = String(url.searchParams.get('q') || '').trim().slice(0, 40);
    if (!q) return sendJSON(res, []);
    return sendJSON(res, await cached('search:' + q.toLowerCase(), 300000, async () => {
      const r = await fetch(`https://query1.finance.yahoo.com/v1/finance/search?q=${encodeURIComponent(q)}&quotesCount=10&newsCount=0`, { headers: UA });
      const j = await r.json();
      return (j.quotes || []).filter((x) => x.symbol && ['EQUITY', 'ETF', 'INDEX', 'MUTUALFUND', 'CRYPTOCURRENCY'].includes(x.quoteType))
        .map((x) => ({ sym: x.symbol, name: x.longname || x.shortname || x.symbol, exch: x.exchDisp || x.exchange || '', type: x.typeDisp || x.quoteType }));
    }));
  }
  if (url.pathname === '/api/news') {
    const sym = String(url.searchParams.get('sym') || '').toUpperCase();
    return sendJSON(res, await cached('news:' + sym, 180000, async () => {
      const r = await fetch(`https://query1.finance.yahoo.com/v1/finance/search?q=${encodeURIComponent(sym)}&newsCount=8&quotesCount=0`, { headers: UA });
      const j = await r.json();
      return (j.news || []).filter((n) => /^https:\/\//.test(n.link || '')).map((n) => ({ title: n.title, publisher: n.publisher, time: n.providerPublishTime * 1000, link: n.link }));
    }));
  }
  if (url.pathname === '/api/chart') {
    const sym = String(url.searchParams.get('sym') || '').toUpperCase();
    const ranges = { '5d': '15m', '1mo': '1h', '6mo': '1d', '1y': '1d' };
    const range = url.searchParams.get('range');
    if (!ranges[range]) { res.writeHead(400); return res.end('Bad range'); }
    return sendJSON(res, await cached(`chart:${sym}:${range}`, 60000, async () => {
      const r = await fetch(`https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(sym)}?range=${range}&interval=${ranges[range]}`, { headers: UA });
      const x = (await r.json()).chart.result[0]; const q = x.indicators.quote[0];
      return (x.timestamp || []).map((t, i) => ({ t: t * 1000, c: q.close[i] })).filter((b) => b.c != null);
    }));
  }
  if (url.pathname === '/' || url.pathname === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    return fs.createReadStream(path.join(DIR, 'public', 'index.html')).pipe(res);
  }
  res.writeHead(404); res.end();
});

for (const sym of allSymbols()) state.set(sym, blank(sym));
// start streaming right away, then load history a few tickers at a time so Yahoo isn't flooded
connect();
{
  const queue = allSymbols().slice(); const workers = Array.from({ length: 6 }, async () => { while (queue.length) await loadHistory(queue.shift()); });
  await Promise.all(workers);
}
server.listen(PORT, () => console.log(`Live dashboard on http://localhost:${PORT}`));
