import { Candle, Interval } from '../domain/candle';
import { decideSend } from '../domain/backpressure';
import { SubscriptionRegistry } from '../domain/subscriptions';
import { BatchSummary, ClientConnection, MarketRepository } from './ports';

export interface PushConfig {
  intervalMs: number;
  skipAboveBytes: number;
  closeAboveBytes: number;
}

export interface PushStats {
  batchesSeen: number;
  flushes: number;
  framesSent: number;
  framesSkipped: number;
  clientsClosed: number;
  candleQueries: number;
}

export interface Timers {
  setInterval(fn: () => void, ms: number): unknown;
  clearInterval(handle: unknown): void;
}

const realTimers: Timers = {
  setInterval: (fn, ms) => setInterval(fn, ms),
  clearInterval: (h) => clearInterval(h as NodeJS.Timeout),
};

/**
 * Turns a firehose of "a batch was written" signals into a calm stream of frames.
 *
 *  1. Coalescing: signals only mark symbols dirty. Every `intervalMs` the dirty set is flushed, so
 *     1,000 batches per second cost at most 1000/intervalMs flushes.
 *  2. Sharing: each watched (symbol, interval) is read from the database once per flush, however
 *     many clients subscribe to it.
 *  3. Backpressure: a client with a deep socket queue skips the frame; one that is far behind is
 *     closed. Memory stays bounded no matter how slow a reader is.
 */
export class PushService {
  readonly stats: PushStats = {
    batchesSeen: 0,
    flushes: 0,
    framesSent: 0,
    framesSkipped: 0,
    clientsClosed: 0,
    candleQueries: 0,
  };
  private readonly clients = new Map<string, ClientConnection>();
  private readonly dirty = new Set<string>();
  private readonly lastPrice = new Map<string, { p: number; t: number }>();
  private timer: unknown = null;
  private flushing = false;

  constructor(
    private readonly registry: SubscriptionRegistry,
    private readonly repo: MarketRepository,
    private readonly config: PushConfig,
    private readonly timers: Timers = realTimers,
  ) {}

  start(): void {
    if (this.timer) return;
    this.timer = this.timers.setInterval(() => void this.flush(), this.config.intervalMs);
  }

  stop(): void {
    if (this.timer) this.timers.clearInterval(this.timer);
    this.timer = null;
  }

  addClient(client: ClientConnection): void {
    this.clients.set(client.id, client);
  }

  removeClient(id: string): void {
    this.clients.delete(id);
    this.registry.removeClient(id);
  }

  onBatch(summary: BatchSummary): void {
    this.stats.batchesSeen += 1;
    for (const [symbol, s] of Object.entries(summary)) {
      this.dirty.add(symbol);
      this.lastPrice.set(symbol, { p: s.p, t: s.t });
    }
  }

  /** Sends one round of frames for everything that changed since the last flush. */
  async flush(): Promise<void> {
    if (this.flushing || this.dirty.size === 0) return;
    this.flushing = true;
    const symbols = [...this.dirty];
    this.dirty.clear();
    this.stats.flushes += 1;
    try {
      await this.pushCandles(symbols);
      this.pushQuotes(symbols);
    } catch (error) {
      // A failed read must not lose the signal: mark again so the next flush retries.
      for (const s of symbols) this.dirty.add(s);
      throw error;
    } finally {
      this.flushing = false;
    }
  }

  private async pushCandles(symbols: string[]): Promise<void> {
    const watched = this.registry.watched(symbols);
    const reads = watched.map(async ({ key, clients }) => {
      this.stats.candleQueries += 1;
      const candle = await this.repo.latestCandle(key.symbol, key.interval);
      return { key, clients, candle };
    });
    for (const { key, clients, candle } of await Promise.all(reads)) {
      if (!candle) continue;
      this.fanOut(clients, this.candleFrame(key.symbol, key.interval, candle));
    }
  }

  private pushQuotes(symbols: string[]): void {
    const subscribers = this.registry.quoteClients();
    if (subscribers.length === 0) return;
    const prices: Record<string, { price: number; ts: number }> = {};
    for (const s of symbols) {
      const last = this.lastPrice.get(s);
      if (last) prices[s] = { price: last.p, ts: last.t };
    }
    this.fanOut(subscribers, JSON.stringify({ event: 'quotes', data: { prices } }));
  }

  private candleFrame(symbol: string, interval: Interval, candle: Candle): string {
    return JSON.stringify({ event: 'candle', data: { symbol, interval, candle } });
  }

  private fanOut(clientIds: string[], frame: string): void {
    for (const id of clientIds) {
      const client = this.clients.get(id);
      if (!client) continue;
      const decision = decideSend(
        client.bufferedBytes(),
        this.config.skipAboveBytes,
        this.config.closeAboveBytes,
      );
      if (decision === 'send') {
        client.send(frame);
        this.stats.framesSent += 1;
      } else if (decision === 'skip') {
        this.stats.framesSkipped += 1;
      } else {
        this.stats.clientsClosed += 1;
        client.close('too slow: socket buffer exceeded');
        this.removeClient(id);
      }
    }
  }
}
