'use strict';
// Which symbols to stream: exactly the pairs in the dashboard database.

const clean = (s) => String(s).toUpperCase().replace(/[^A-Z0-9]/g, '');

// Brokers name US oil differently
const ALIASES = [['USOIL', 'XTIUSD', 'WTI', 'SPOTCRUDE', 'USCRUDE', 'CRUDEOIL']];

async function fetchPairs(dashboardUrl, apiKey) {
  const res = await fetch(`${dashboardUrl.replace(/\/+$/, '')}/api/ea/pairs`, {
    headers: { 'x-api-key': apiKey },
    signal: AbortSignal.timeout(10000),
  });
  if (!res.ok) throw new Error(`Dashboard returned ${res.status}`);
  const [header, ...lines] = (await res.text()).split('\n');
  if (header !== 'MSSD1') throw new Error('Unexpected pair list from dashboard');
  return [...new Set(lines.map((l) => clean(l.split('|')[1] || '')).filter(Boolean))].sort();
}

/** Same name, or the same name with a broker suffix of up to 3 characters on either side. */
const same = (a, b) => (a.startsWith(b) || b.startsWith(a)) && Math.abs(a.length - b.length) <= 3;

/** Maps each database name to the broker's symbol id. */
function matchSymbols(wanted, symbols) {
  const offered = symbols
    .filter((s) => s.enabled !== false && s.symbolName)
    .map((s) => ({ id: Number(s.symbolId), n: clean(s.symbolName) }));
  const ids = new Map();
  for (const name of wanted) {
    const group = ALIASES.find((g) => g.some((a) => same(name, a))) || [name];
    const hit = offered.find((s) => group.includes(s.n))
      || offered.find((s) => group.some((a) => same(s.n, a)));
    if (hit) ids.set(name, hit.id);
  }
  return ids;
}

module.exports = { fetchPairs, matchSymbols };
