// Netlify Function: the Yahoo Finance calls a browser can't make itself (Yahoo's REST endpoints send no CORS headers).
// Live prices don't come through here: on Netlify the browser connects to Yahoo's price stream directly (see public/engine.js).
// Routes: /api/history  /api/chart  /api/search  /api/news

const UA = { 'User-Agent': 'Mozilla/5.0' };
const SYM = /^[\^A-Z0-9.\-=]{1,12}$/;
const Y = 'https://query1.finance.yahoo.com';

// cacheSecs > 0 lets Netlify's CDN answer repeat requests without running the function again
function json(v, cacheSecs = 0, status = 200) {
  const h = { 'Content-Type': 'application/json', 'Cache-Control': 'no-cache' };
  if (cacheSecs) h['Netlify-CDN-Cache-Control'] = `public, s-maxage=${cacheSecs}, stale-while-revalidate=${cacheSecs * 2}`;
  return new Response(JSON.stringify(v), { status, headers: h });
}
async function yahoo(url) {
  const r = await fetch(url, { headers: UA });
  if (!r.ok) throw new Error('HTTP ' + r.status);
  return r.json();
}
async function pool(items, n, fn) {
  const out = new Array(items.length); let i = 0;
  await Promise.all(Array.from({ length: Math.min(n, items.length) }, async () => { while (i < items.length) { const k = i++; out[k] = await fn(items[k]); } }));
  return out;
}

// today's 1-minute bars (incl. pre/post) plus the quote fields
async function intraday(sym) {
  const x = (await yahoo(`${Y}/v8/finance/chart/${encodeURIComponent(sym)}?range=1d&interval=1m&includePrePost=true`)).chart.result[0];
  const m = x.meta, q = x.indicators.quote[0];
  const bars = (x.timestamp || []).map((t, i) => ({ t: t * 1000, c: q.close[i] })).filter((b) => b.c != null);
  const regStart = m.currentTradingPeriod?.regular?.start * 1000, regEnd = m.currentTradingPeriod?.regular?.end * 1000;
  return {
    name: m.shortName || m.longName || sym, prevClose: m.chartPreviousClose ?? m.previousClose ?? null, exchange: m.fullExchangeName || '',
    regStart, regEnd, bars, open: bars.find((b) => b.t >= regStart)?.c ?? null,
    quote: { price: m.regularMarketPrice, volume: m.regularMarketVolume, dayHigh: m.regularMarketDayHigh, dayLow: m.regularMarketDayLow, time: m.regularMarketTime * 1000 },
  };
}
// 3 months of daily data: average volume, 52-week range, and the close 4 weeks ago
async function daily(sym) {
  const x = (await yahoo(`${Y}/v8/finance/chart/${encodeURIComponent(sym)}?range=3mo&interval=1d`)).chart.result[0];
  const q = x.indicators.quote[0];
  const v = (q.volume || []).filter(Boolean).slice(0, -1); // exclude today
  const etDay = (t) => new Date(t).toLocaleDateString('en-CA', { timeZone: 'America/New_York' });
  const today = etDay(Date.now());
  const days = (x.timestamp || []).map((t, i) => ({ t: t * 1000, c: q.close[i] })).filter((b) => b.c != null && etDay(b.t) !== today);
  const i = days.findLastIndex((b) => b.t <= Date.now() - 28 * 86400e3);
  return {
    avgVol: v.length ? Math.round(v.reduce((a, b) => a + b, 0) / v.length) : null, hi52: x.meta.fiftyTwoWeekHigh ?? null, lo52: x.meta.fiftyTwoWeekLow ?? null,
    ...(i >= 0 ? { base4w: days[i].c, base4wTime: days[i].t, daily4w: days.slice(i).map((b) => b.c) } : {}),
  };
}

export default async (req) => {
  const url = new URL(req.url);
  const route = url.pathname.replace(/^\/(\.netlify\/functions\/)?api\/?/, '');
  try {
    if (route === 'history') {
      // ?syms=A,B,C (up to 20)  &daily=0 to skip the daily numbers (quick quote refresh)
      const syms = [...new Set(String(url.searchParams.get('syms') || '').toUpperCase().split(','))].filter((s) => SYM.test(s)).slice(0, 20);
      const withDaily = url.searchParams.get('daily') !== '0';
      const rows = await pool(syms, 8, async (sym) => {
        try {
          const [a, b] = await Promise.all([intraday(sym), withDaily ? daily(sym).catch(() => ({})) : {}]);
          return [sym, { ...a, ...b }];
        } catch { return [sym, null]; }
      });
      return json(Object.fromEntries(rows), withDaily ? 0 : 10);
    }
    if (route === 'chart') {
      const sym = String(url.searchParams.get('sym') || '').toUpperCase();
      const ranges = { '5d': '15m', '1mo': '1h', '6mo': '1d', '1y': '1d' };
      const range = url.searchParams.get('range');
      if (!SYM.test(sym) || !ranges[range]) return json({ error: 'Bad request' }, 0, 400);
      const x = (await yahoo(`${Y}/v8/finance/chart/${encodeURIComponent(sym)}?range=${range}&interval=${ranges[range]}`)).chart.result[0];
      const q = x.indicators.quote[0];
      return json((x.timestamp || []).map((t, i) => ({ t: t * 1000, c: q.close[i] })).filter((b) => b.c != null), 60);
    }
    if (route === 'search') {
      const q = String(url.searchParams.get('q') || '').trim().slice(0, 40);
      if (!q) return json([]);
      const j = await yahoo(`${Y}/v1/finance/search?q=${encodeURIComponent(q)}&quotesCount=10&newsCount=0`);
      return json((j.quotes || []).filter((x) => x.symbol && ['EQUITY', 'ETF', 'INDEX', 'MUTUALFUND', 'CRYPTOCURRENCY'].includes(x.quoteType))
        .map((x) => ({ sym: x.symbol, name: x.longname || x.shortname || x.symbol, exch: x.exchDisp || x.exchange || '', type: x.typeDisp || x.quoteType })), 300);
    }
    if (route === 'news') {
      const sym = String(url.searchParams.get('sym') || '').toUpperCase();
      if (!SYM.test(sym)) return json([]);
      const j = await yahoo(`${Y}/v1/finance/search?q=${encodeURIComponent(sym)}&newsCount=8&quotesCount=0`);
      return json((j.news || []).filter((n) => /^https:\/\//.test(n.link || '')).map((n) => ({ title: n.title, publisher: n.publisher, time: n.providerPublishTime * 1000, link: n.link })), 180);
    }
    return json({ error: 'Not found' }, 0, 404);
  } catch (e) {
    return json({ error: e.message }, 0, 502);
  }
};

export const config = { path: '/api/*' };
