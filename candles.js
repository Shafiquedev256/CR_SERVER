'use strict';
// Historical candles from cTrader trendbars.

const DAY = 86400000;
// cTrader period code and a history window inside its per-request limit
const TIMEFRAMES = {
  M5: { period: 5, window: 21 * DAY },
  M15: { period: 7, window: 56 * DAY },
  M30: { period: 8, window: 112 * DAY },
  H1: { period: 9, window: 210 * DAY },
  H4: { period: 10, window: 360 * DAY },
  D1: { period: 12, window: 360 * DAY },
};

/** [openTimeSeconds, open, high, low, close]; cTrader sends offsets from the low in 1/100000. */
function toCandle(bar) {
  const low = Number(bar.low);
  const at = (delta) => (low + Number(delta || 0)) / 100000;
  return [Number(bar.utcTimestampInMinutes) * 60, at(bar.deltaOpen), at(bar.deltaHigh), at(0), at(bar.deltaClose)];
}

module.exports = { TIMEFRAMES, toCandle };
