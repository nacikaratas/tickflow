import { Interval } from './candle';
import { SubscriptionLimitError } from './errors';

export interface CandleKey {
  symbol: string;
  interval: Interval;
}

const keyOf = (symbol: string, interval: Interval) => `${symbol}:${interval}`;

/**
 * Who listens to what. Pure data structure (no sockets): the push service asks it which candle
 * streams are currently watched and by whom, so one database read serves every subscriber of a key.
 */
export class SubscriptionRegistry {
  private readonly candles = new Map<string, { key: CandleKey; clients: Set<string> }>();
  private readonly quotes = new Set<string>();
  private readonly perClient = new Map<string, Set<string>>();

  constructor(private readonly maxPerClient: number) {}

  subscribeCandles(client: string, symbol: string, interval: Interval): void {
    const key = keyOf(symbol, interval);
    const mine = this.perClient.get(client) ?? new Set<string>();
    if (!mine.has(key) && mine.size >= this.maxPerClient) {
      throw new SubscriptionLimitError(this.maxPerClient);
    }
    mine.add(key);
    this.perClient.set(client, mine);
    const entry = this.candles.get(key) ?? { key: { symbol, interval }, clients: new Set() };
    entry.clients.add(client);
    this.candles.set(key, entry);
  }

  unsubscribeCandles(client: string, symbol: string, interval: Interval): void {
    const key = keyOf(symbol, interval);
    this.perClient.get(client)?.delete(key);
    const entry = this.candles.get(key);
    if (!entry) return;
    entry.clients.delete(client);
    if (entry.clients.size === 0) this.candles.delete(key);
  }

  subscribeQuotes(client: string): void {
    this.quotes.add(client);
  }

  unsubscribeQuotes(client: string): void {
    this.quotes.delete(client);
  }

  removeClient(client: string): void {
    this.quotes.delete(client);
    for (const key of this.perClient.get(client) ?? []) {
      const entry = this.candles.get(key);
      entry?.clients.delete(client);
      if (entry && entry.clients.size === 0) this.candles.delete(key);
    }
    this.perClient.delete(client);
  }

  /** Candle streams of the given symbols that someone is watching, with their subscribers. */
  watched(symbols: Iterable<string>): { key: CandleKey; clients: string[] }[] {
    const wanted = new Set(symbols);
    const out: { key: CandleKey; clients: string[] }[] = [];
    for (const entry of this.candles.values()) {
      if (wanted.has(entry.key.symbol)) out.push({ key: entry.key, clients: [...entry.clients] });
    }
    return out;
  }

  quoteClients(): string[] {
    return [...this.quotes];
  }

  clientCount(): number {
    return new Set([...this.perClient.keys(), ...this.quotes]).size;
  }
}
