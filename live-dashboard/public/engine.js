// Browser-only engine, used when the page is hosted without server.mjs (for example on Netlify).
// It does in the browser what server.mjs does on a server: connects to Yahoo's live price stream,
// keeps the latest prices, and hands the page a snapshot every second in the same shape as /stream.
// History, charts, search and news come from the Netlify Function in netlify/functions/api.mjs.
// Your ticker list is saved in this browser (localStorage).

const DEFAULT_WATCH = {
  benchmarks: ['SPY', 'QQQ', 'IWM', '^VIX'],
  faang: ['META', 'AAPL', 'AMZN', 'NFLX', 'GOOGL'],
  nasdaq: ['MSFT', 'NVDA', 'TSLA', 'AVGO', 'AMD', 'PLTR', 'INTC', 'QCOM', 'CSCO', 'ADBE', 'MRVL'],
  under200: ['ANET', 'ABNB', 'CRM', 'TGT', 'DASH', 'BA', 'DUOL', 'FSLR', 'SHOP', 'DIS', 'VST', 'WMT', 'ELF', 'SBUX', 'UAL', 'LULU', 'CRDO'],
  under100: ['RBLX', 'NCLH', 'CELH', 'KR', 'TTD', 'CMG', 'RIOT', 'U', 'PINS', 'IONQ', 'CRWV', 'COIN', 'HOOD', 'UBER', 'PYPL', 'SOFI', 'NU', 'F', 'SNAP'],
  added: [],
};
const GROUPS_KEY = 'lt:groups';
const BATCH = 12; // symbols per /api/history call

export function startBrowserEngine(onSnap) {
  let groups;
  try { groups = JSON.parse(localStorage.getItem(GROUPS_KEY)); } catch {}
  if (!groups || !groups.faang) groups = structuredClone(DEFAULT_WATCH);
  const saveGroups = () => { try { localStorage.setItem(GROUPS_KEY, JSON.stringify(groups)); } catch {} };
  const allSymbols = () => [...new Set(Object.values(groups).flat())];

  const state = new Map(), tape = [];
  let ticksThisSecond = 0, ticksPerSec = 0, totalTicks = 0, marketHours = null, streamStatus = 'connecting', lastStreamMsg = 0;
  const blank = (sym) => ({ sym, name: sym, price: null, prevClose: null, change: null, pct: null, volume: null, dayHigh: null, dayLow: null,
    time: null, ticks: 0, lastSize: null, dir: 0, bars: [], secs: [], exchange: '', session: null });
  const recompute = (s) => { if (s.price != null && s.prevClose) { s.change = s.price - s.prevClose; s.pct = (s.change / s.prevClose) * 100; } };

  // ---- history (first load) and quote refresh (when the stream is quiet) ----
  async function fetchHistory(syms, withDaily) {
    const out = {};
    for (let i = 0; i < syms.length; i += BATCH) {
      try {
        const r = await fetch('/api/history?syms=' + encodeURIComponent(syms.slice(i, i + BATCH).join(',')) + (withDaily ? '' : '&daily=0'));
        if (r.ok) Object.assign(out, await r.json());
      } catch {}
    }
    return out;
  }
  function applyHistory(sym, h) {
    const s = state.get(sym); if (!s || !h) return;
    s.name = h.name; s.prevClose = h.prevClose ?? s.prevClose; s.exchange = h.exchange; s.regStart = h.regStart; s.regEnd = h.regEnd;
    s.bars = h.bars; s.open = h.open;
    if (s.price == null) Object.assign(s, h.quote);
    for (const k of ['avgVol', 'hi52', 'lo52', 'base4w', 'base4wTime', 'daily4w']) if (h[k] !== undefined) s[k] = h[k];
    recompute(s);
  }
  function applyQuote(sym, h) {
    const s = state.get(sym); if (!s || !h) return;
    const m = h.quote, bars = h.bars, lastBar = bars[bars.length - 1];
    if (bars.length) s.bars = bars;
    const newPrice = lastBar && lastBar.t > m.time ? lastBar.c : m.price;
    s.dir = s.price == null ? 0 : Math.sign(newPrice - s.price);
    s.price = newPrice; s.volume = m.volume; s.dayHigh = m.dayHigh; s.dayLow = m.dayLow;
    s.time = Math.max(s.time || 0, lastBar ? lastBar.t : 0, m.time);
    recompute(s);
  }
  async function loadAll(syms) {
    // a few batches at once, sending the page a full snapshot as each one lands
    const chunks = []; for (let i = 0; i < syms.length; i += BATCH) chunks.push(syms.slice(i, i + BATCH));
    let next = 0;
    await Promise.all(Array.from({ length: 3 }, async () => {
      while (next < chunks.length) {
        const chunk = chunks[next++];
        const got = await fetchHistory(chunk, true);
        for (const sym of chunk) applyHistory(sym, got[sym]);
        emit(true);
      }
    }));
  }

  // ---- minimal protobuf decoder for the price stream ----
  const utf8 = new TextDecoder();
  function decode(b64) {
    const bin = atob(b64), b = new Uint8Array(bin.length);
    for (let k = 0; k < bin.length; k++) b[k] = bin.charCodeAt(k);
    const dv = new DataView(b.buffer); let i = 0; const o = {};
    const varint = () => { let r = 0n, sh = 0n; for (;;) { const x = b[i++]; r |= BigInt(x & 0x7f) << sh; sh += 7n; if (!(x & 0x80) || i >= b.length) break; } return r; };
    while (i < b.length) {
      const key = Number(varint()), f = key >> 3, w = key & 7;
      if (w === 0) { const r = varint(); o[f] = { raw: Number(r), zz: Number((r >> 1n) ^ -(r & 1n)) }; }
      else if (w === 5) { o[f] = dv.getFloat32(i, true); i += 4; }
      else if (w === 1) { o[f] = dv.getFloat64(i, true); i += 8; }
      else if (w === 2) { const l = Number(varint()); o[f] = utf8.decode(b.subarray(i, i + l)); i += l; }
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
    const minute = Math.floor(s.time / 60000) * 60000;
    const last = s.bars[s.bars.length - 1];
    if (last && last.t === minute) last.c = s.price; else if (!last || minute > last.t) s.bars.push({ t: minute, c: s.price });
    tape.unshift({ sym, price: s.price, dir: s.dir, size: s.lastSize, time: s.time });
    if (tape.length > 60) tape.length = 60;
  }

  // ---- live price stream, straight from the browser, with reconnect ----
  let ws = null, backoff = 1000;
  function connect() {
    streamStatus = 'connecting';
    try { ws = new WebSocket('wss://streamer.finance.yahoo.com/?version=2'); } catch { return retry(); }
    ws.onopen = () => { streamStatus = 'live'; backoff = 1000; subscribe(); };
    ws.onmessage = (e) => {
      lastStreamMsg = Date.now();
      try { const m = JSON.parse(e.data); if (m.type === 'pricing' && m.message) onTick(decode(m.message)); } catch {}
    };
    ws.onclose = () => { streamStatus = 'reconnecting'; retry(); };
  }
  function retry() { setTimeout(connect, backoff); backoff = Math.min(backoff * 2, 30000); }
  function subscribe() { if (ws && ws.readyState === 1) ws.send(JSON.stringify({ subscribe: allSymbols() })); }
  setInterval(subscribe, 60000);

  // stream quiet (market closed or a drop): refresh quotes once a minute, only while the tab is visible
  let lastRefresh = 0;
  setInterval(async () => {
    if (Date.now() - lastStreamMsg < 20000 || Date.now() - lastRefresh < 60000 || document.visibilityState !== 'visible') return;
    lastRefresh = Date.now();
    const got = await fetchHistory(allSymbols(), false);
    for (const [sym, h] of Object.entries(got)) applyQuote(sym, h);
  }, 5000);
  // roll the daily numbers forward every hour
  setInterval(async () => { const got = await fetchHistory(allSymbols(), true); for (const [sym, h] of Object.entries(got)) applyHistory(sym, h); }, 3600e3);

  // ---- every second: sample prices and hand the page a snapshot ----
  function snapshot(full) {
    const syms = {};
    for (const s of state.values()) {
      const lb = s.bars[s.bars.length - 1];
      syms[s.sym] = { sym: s.sym, name: s.name, price: s.price, prevClose: s.prevClose, change: s.change, pct: s.pct, volume: s.volume,
        dayHigh: s.dayHigh, dayLow: s.dayLow, time: s.time, ticks: s.ticks, lastSize: s.lastSize, dir: s.dir, exchange: s.exchange,
        avgVol: s.avgVol ?? null, hi52: s.hi52 ?? null, lo52: s.lo52 ?? null, open: s.open ?? null, regStart: s.regStart, regEnd: s.regEnd,
        base4w: s.base4w ?? null, base4wTime: s.base4wTime ?? null, daily4w: s.daily4w ?? null,
        lastSec: s.secs.length ? { ...s.secs[s.secs.length - 1] } : null, lastBar: lb ? { ...lb } : null,
        // copies, so the page's own history arrays never share storage with ours
        ...(full ? { bars: s.bars.map((b) => ({ ...b })), secs: s.secs.slice() } : {}) };
    }
    return { now: Date.now(), locked: false, groups: structuredClone(groups), syms, tape: tape.slice(0, 25), ticksPerSec, totalTicks, streamStatus, marketHours, lastStreamMsg, full };
  }
  const emit = (full) => onSnap(snapshot(full));
  setInterval(() => {
    ticksPerSec = ticksThisSecond; ticksThisSecond = 0;
    const now = Date.now();
    for (const s of state.values()) {
      if (s.price == null) continue;
      s.secs.push({ t: now, p: s.price });
      if (s.secs.length > 900) s.secs.shift();
    }
    emit(false);
  }, 1000);

  // ---- start ----
  for (const sym of allSymbols()) state.set(sym, blank(sym));
  saveGroups();
  connect();
  emit(true);
  loadAll(allSymbols());

  return {
    async addSymbol(sym) {
      if (allSymbols().includes(sym)) return true;
      state.set(sym, blank(sym));
      applyHistory(sym, (await fetchHistory([sym], true))[sym]);
      if (state.get(sym).price == null) { state.delete(sym); return false; } // unknown ticker
      groups.added = [...(groups.added || []), sym]; saveGroups(); subscribe();
      emit(true); return true;
    },
    async removeSymbol(sym) {
      for (const k of Object.keys(groups)) groups[k] = groups[k].filter((x) => x !== sym);
      state.delete(sym); saveGroups();
      if (ws && ws.readyState === 1) ws.send(JSON.stringify({ unsubscribe: [sym] }));
      emit(true); return true;
    },
  };
}
