import { Candle, Interval, isSymbolFormat } from '../domain/candle';
import { DomainError, UnknownSymbolError } from '../domain/errors';
import { DbStats, MarketRepository, QuotesView, SymbolInfo } from './ports';

export interface Clock {
  now(): number;
}

export class MarketService {
  private symbols: { at: number; list: SymbolInfo[] } | null = null;

  constructor(
    private readonly repo: MarketRepository,
    private readonly clock: Clock,
    private readonly symbolCacheMs: number,
  ) {}

  async listSymbols(): Promise<SymbolInfo[]> {
    const now = this.clock.now();
    if (!this.symbols || now - this.symbols.at > this.symbolCacheMs) {
      this.symbols = { at: now, list: await this.repo.listSymbols() };
    }
    return this.symbols.list;
  }

  /** Symbols are validated against the table (the ingest path has no FK), format first. */
  async assertSymbol(symbol: string): Promise<void> {
    if (!isSymbolFormat(symbol)) {
      throw new DomainError('VALIDATION', `Malformed symbol ${symbol}`);
    }
    if (!(await this.listSymbols()).some((s) => s.symbol === symbol)) {
      throw new UnknownSymbolError(symbol);
    }
  }

  async candles(
    symbol: string,
    interval: Interval,
    limit: number,
    beforeSec?: number,
  ): Promise<Candle[]> {
    await this.assertSymbol(symbol);
    return this.repo.candles(symbol, interval, limit, beforeSec);
  }

  quotes(): Promise<QuotesView> {
    return this.repo.quotes();
  }

  stats(): Promise<DbStats> {
    return this.repo.stats();
  }

  ping(): Promise<void> {
    return this.repo.ping();
  }
}
