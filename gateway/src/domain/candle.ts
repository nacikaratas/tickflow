export const INTERVALS = ['1m', '1h', '1d'] as const;
export type Interval = (typeof INTERVALS)[number];

export const INTERVAL_SECONDS: Record<Interval, number> = { '1m': 60, '1h': 3_600, '1d': 86_400 };

export function isInterval(value: string): value is Interval {
  return (INTERVALS as readonly string[]).includes(value);
}

/** One OHLCV bar. `time` is the bucket start in unix seconds (UTC), the unit charting libraries expect. */
export interface Candle {
  time: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  trades: number;
}

/** Start of the bucket containing `epochMs`, aligned to UTC like TimescaleDB's time_bucket. */
export function bucketStart(epochMs: number, interval: Interval): number {
  const size = INTERVAL_SECONDS[interval];
  return Math.floor(epochMs / 1000 / size) * size;
}

export interface TradeLike {
  epochMs: number;
  price: number;
  quantity: number;
}

/** Pure reference implementation of the aggregation: trades -> candles. Used to verify the SQL. */
export function aggregateTrades(trades: TradeLike[], interval: Interval): Candle[] {
  const sorted = [...trades].sort((a, b) => a.epochMs - b.epochMs);
  const byBucket = new Map<number, Candle>();
  for (const t of sorted) {
    const key = bucketStart(t.epochMs, interval);
    const bar = byBucket.get(key);
    if (!bar) {
      byBucket.set(key, {
        time: key,
        open: t.price,
        high: t.price,
        low: t.price,
        close: t.price,
        volume: t.quantity,
        trades: 1,
      });
    } else {
      bar.high = Math.max(bar.high, t.price);
      bar.low = Math.min(bar.low, t.price);
      bar.close = t.price;
      bar.volume += t.quantity;
      bar.trades += 1;
    }
  }
  return [...byBucket.values()].sort((a, b) => a.time - b.time);
}

const SYMBOL_PATTERN = /^[A-Z0-9]{5,12}$/;
export function isSymbolFormat(value: string): boolean {
  return SYMBOL_PATTERN.test(value);
}
