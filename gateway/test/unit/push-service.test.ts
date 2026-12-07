import { ClientConnection, MarketRepository } from '../../src/application/ports';
import { PushService, Timers } from '../../src/application/push-service';
import { Candle } from '../../src/domain/candle';
import { SubscriptionRegistry } from '../../src/domain/subscriptions';

const candle = (close: number): Candle => ({
  time: 1_900_000_000,
  open: 1,
  high: close,
  low: 1,
  close,
  volume: 1,
  trades: 1,
});

class FakeClient implements ClientConnection {
  frames: { event: string; data: Record<string, unknown> }[] = [];
  closedWith: string | null = null;
  constructor(
    readonly id: string,
    public buffered = 0,
  ) {}
  send(message: string): void {
    this.frames.push(JSON.parse(message));
  }
  bufferedBytes(): number {
    return this.buffered;
  }
  close(reason: string): void {
    this.closedWith = reason;
  }
}

class FakeTimers implements Timers {
  active = false;
  private fn: (() => void) | undefined;
  setInterval(fn: () => void): unknown {
    this.fn = fn;
    this.active = true;
    return 1;
  }
  clearInterval(): void {
    this.active = false;
  }
}

function fixture(overrides: Partial<{ close: number; fail: boolean }> = {}) {
  const reads: string[] = [];
  const repo = {
    latestCandle: async (symbol: string, interval: string) => {
      reads.push(`${symbol}:${interval}`);
      if (overrides.fail) throw new Error('db down');
      return candle(overrides.close ?? 5);
    },
  } as unknown as MarketRepository;
  const registry = new SubscriptionRegistry(10);
  const timers = new FakeTimers();
  const push = new PushService(
    registry,
    repo,
    { intervalMs: 250, skipAboveBytes: 100, closeAboveBytes: 1000 },
    timers,
  );
  const connect = (id: string, buffered = 0) => {
    const c = new FakeClient(id, buffered);
    push.addClient(c);
    return c;
  };
  return { push, registry, reads, connect, timers };
}

const batch = (symbol: string, p: number, n = 1) => ({ [symbol]: { p, n, t: 1 } });

describe('PushService', () => {
  it('coalesces many batches into one read and one frame per subscriber', async () => {
    const { push, registry, reads, connect } = fixture();
    const a = connect('a');
    const b = connect('b');
    registry.subscribeCandles('a', 'BTCUSDT', '1m');
    registry.subscribeCandles('b', 'BTCUSDT', '1m');
    for (let i = 0; i < 100; i++) push.onBatch(batch('BTCUSDT', 100 + i));
    await push.flush();
    expect(reads).toEqual(['BTCUSDT:1m']); // 100 batches, 2 clients -> ONE database read
    expect(a.frames).toHaveLength(1);
    expect(b.frames).toHaveLength(1);
    expect(a.frames[0]?.event).toBe('candle');
    expect(push.stats.batchesSeen).toBe(100);
    expect(push.stats.flushes).toBe(1);
  });

  it('only reads streams whose symbol changed', async () => {
    const { push, registry, reads, connect } = fixture();
    connect('a');
    registry.subscribeCandles('a', 'BTCUSDT', '1m');
    registry.subscribeCandles('a', 'ETHUSDT', '1m');
    push.onBatch(batch('ETHUSDT', 5));
    await push.flush();
    expect(reads).toEqual(['ETHUSDT:1m']);
  });

  it('does nothing when nothing is dirty', async () => {
    const { push, reads } = fixture();
    await push.flush();
    expect(reads).toEqual([]);
    expect(push.stats.flushes).toBe(0);
  });

  it('pushes the last known price to quote subscribers without touching the database', async () => {
    const { push, registry, reads, connect } = fixture();
    const q = connect('q');
    registry.subscribeQuotes('q');
    push.onBatch(batch('BTCUSDT', 100));
    push.onBatch(batch('BTCUSDT', 101));
    push.onBatch(batch('ETHUSDT', 7));
    await push.flush();
    expect(reads).toEqual([]);
    expect(q.frames[0]?.data).toEqual({
      prices: { BTCUSDT: { price: 101, ts: 1 }, ETHUSDT: { price: 7, ts: 1 } },
    });
  });

  it('skips a slow client (conflation) while healthy clients keep receiving', async () => {
    const { push, registry, connect } = fixture();
    const slow = connect('slow', 500);
    const fast = connect('fast', 0);
    registry.subscribeCandles('slow', 'BTCUSDT', '1m');
    registry.subscribeCandles('fast', 'BTCUSDT', '1m');
    push.onBatch(batch('BTCUSDT', 1));
    await push.flush();
    expect(slow.frames).toHaveLength(0);
    expect(fast.frames).toHaveLength(1);
    expect(push.stats.framesSkipped).toBe(1);
    slow.buffered = 0; // it caught up: the next frame carries the newest state
    push.onBatch(batch('BTCUSDT', 2));
    await push.flush();
    expect(slow.frames).toHaveLength(1);
  });

  it('disconnects a client that is hopelessly behind and forgets its subscriptions', async () => {
    const { push, registry, connect } = fixture();
    const stuck = connect('stuck', 5000);
    registry.subscribeCandles('stuck', 'BTCUSDT', '1m');
    push.onBatch(batch('BTCUSDT', 1));
    await push.flush();
    expect(stuck.closedWith).toMatch(/too slow/);
    expect(registry.watched(['BTCUSDT'])).toEqual([]);
    expect(push.stats.clientsClosed).toBe(1);
  });

  it('keeps the dirty marks when the database read fails, so the next flush retries', async () => {
    const f = fixture({ fail: true });
    f.connect('a');
    f.registry.subscribeCandles('a', 'BTCUSDT', '1m');
    f.push.onBatch(batch('BTCUSDT', 1));
    await expect(f.push.flush()).rejects.toThrow('db down');
    await expect(f.push.flush()).rejects.toThrow('db down'); // still dirty -> tried again
    expect(f.reads).toHaveLength(2);
  });

  it('start() schedules flushes and stop() cancels them', () => {
    const { push, timers } = fixture();
    push.start();
    push.start(); // idempotent
    expect(timers.active).toBe(true);
    push.stop();
    expect(timers.active).toBe(false);
  });

  it('ignores frames for clients that already left', async () => {
    const { push, registry, connect } = fixture();
    const gone = connect('gone');
    registry.subscribeCandles('gone', 'BTCUSDT', '1m');
    push.removeClient('gone');
    registry.subscribeCandles('gone', 'BTCUSDT', '1m'); // stale registry entry
    push.onBatch(batch('BTCUSDT', 1));
    await push.flush();
    expect(gone.frames).toHaveLength(0);
  });
});
