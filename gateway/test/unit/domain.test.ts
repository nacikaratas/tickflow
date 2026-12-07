import { aggregateTrades, bucketStart, isInterval, isSymbolFormat } from '../../src/domain/candle';
import { decideSend } from '../../src/domain/backpressure';
import { SubscriptionLimitError } from '../../src/domain/errors';
import { SubscriptionRegistry } from '../../src/domain/subscriptions';

describe('candle math', () => {
  it('aligns buckets to UTC like time_bucket', () => {
    const t = Date.UTC(2030, 0, 1, 12, 34, 56, 789);
    expect(bucketStart(t, '1m')).toBe(Date.UTC(2030, 0, 1, 12, 34) / 1000);
    expect(bucketStart(t, '1h')).toBe(Date.UTC(2030, 0, 1, 12) / 1000);
    expect(bucketStart(t, '1d')).toBe(Date.UTC(2030, 0, 1) / 1000);
  });

  it('aggregates trades into OHLCV regardless of input order', () => {
    const base = Date.UTC(2030, 0, 1, 0, 0, 0);
    const candles = aggregateTrades(
      [
        { epochMs: base + 30_000, price: 12, quantity: 2 },
        { epochMs: base + 10_000, price: 10, quantity: 1 },
        { epochMs: base + 50_000, price: 9, quantity: 3 },
        { epochMs: base + 70_000, price: 20, quantity: 1 },
      ],
      '1m',
    );
    expect(candles).toEqual([
      { time: base / 1000, open: 10, high: 12, low: 9, close: 9, volume: 6, trades: 3 },
      { time: base / 1000 + 60, open: 20, high: 20, low: 20, close: 20, volume: 1, trades: 1 },
    ]);
  });

  it('returns no candles for no trades', () => {
    expect(aggregateTrades([], '1h')).toEqual([]);
  });

  it('validates intervals and symbol formats', () => {
    expect(isInterval('1h')).toBe(true);
    expect(isInterval('5m')).toBe(false);
    expect(isSymbolFormat('BTCUSDT')).toBe(true);
    expect(isSymbolFormat('btcusdt')).toBe(false);
    expect(isSymbolFormat("BTC'; DROP TABLE ticks;--")).toBe(false);
  });
});

describe('decideSend', () => {
  it('sends, skips and closes by socket buffer depth', () => {
    expect(decideSend(0, 100, 1000)).toBe('send');
    expect(decideSend(100, 100, 1000)).toBe('send');
    expect(decideSend(101, 100, 1000)).toBe('skip');
    expect(decideSend(1001, 100, 1000)).toBe('close');
  });
});

describe('SubscriptionRegistry', () => {
  it('shares one entry per (symbol, interval) between clients', () => {
    const r = new SubscriptionRegistry(5);
    r.subscribeCandles('a', 'BTCUSDT', '1m');
    r.subscribeCandles('b', 'BTCUSDT', '1m');
    r.subscribeCandles('b', 'ETHUSDT', '1h');
    const watched = r.watched(['BTCUSDT']);
    expect(watched).toHaveLength(1);
    expect(watched[0]?.clients.sort()).toEqual(['a', 'b']);
    expect(r.watched(['SOLUSDT'])).toEqual([]);
  });

  it('drops an entry when its last client leaves', () => {
    const r = new SubscriptionRegistry(5);
    r.subscribeCandles('a', 'BTCUSDT', '1m');
    r.unsubscribeCandles('a', 'BTCUSDT', '1m');
    expect(r.watched(['BTCUSDT'])).toEqual([]);
  });

  it('removeClient clears candles and quotes and is idempotent', () => {
    const r = new SubscriptionRegistry(5);
    r.subscribeCandles('a', 'BTCUSDT', '1m');
    r.subscribeCandles('b', 'BTCUSDT', '1m');
    r.subscribeQuotes('a');
    r.removeClient('a');
    r.removeClient('a');
    expect(r.watched(['BTCUSDT'])[0]?.clients).toEqual(['b']);
    expect(r.quoteClients()).toEqual([]);
    expect(r.clientCount()).toBe(1);
  });

  it('enforces a per-client subscription cap but allows re-subscribing', () => {
    const r = new SubscriptionRegistry(2);
    r.subscribeCandles('a', 'BTCUSDT', '1m');
    r.subscribeCandles('a', 'BTCUSDT', '1h');
    r.subscribeCandles('a', 'BTCUSDT', '1m'); // same key again: not a new subscription
    expect(() => r.subscribeCandles('a', 'ETHUSDT', '1m')).toThrow(SubscriptionLimitError);
  });
});
