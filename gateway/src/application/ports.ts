import { Candle, Interval } from '../domain/candle';

export interface SymbolInfo {
  symbol: string;
  baseAsset: string;
  quoteAsset: string;
}

export interface Quote {
  symbol: string;
  price: number;
  open24h: number;
  high24h: number;
  low24h: number;
  volume24h: number;
  change24hPct: number;
  /** Price converted with the latest TCMB USD/TRY selling rate (USDT treated as USD). */
  priceTry: number | null;
}

export interface QuotesView {
  usdTry: number | null;
  fxDate: string | null;
  quotes: Quote[];
}

export interface IngestorStatus {
  name: string;
  source: string;
  received: number;
  written: number;
  duplicates: number;
  dropped: number;
  queueDepth: number;
  ticksPerSec: number;
  updatedAt: string;
}

export interface DbStats {
  tickChunks: number;
  compressedChunks: number;
  tickBytesBeforeCompression: number | null;
  tickBytesAfterCompression: number | null;
  tickTableBytes: number;
  newestTickAt: string | null;
  ingestors: IngestorStatus[];
}

export interface MarketRepository {
  listSymbols(): Promise<SymbolInfo[]>;
  /** Ascending by time; the newest `limit` bars strictly before `beforeSec` when given. */
  candles(symbol: string, interval: Interval, limit: number, beforeSec?: number): Promise<Candle[]>;
  latestCandle(symbol: string, interval: Interval): Promise<Candle | null>;
  quotes(): Promise<QuotesView>;
  stats(): Promise<DbStats>;
  ping(): Promise<void>;
}

/** What the database tells us after every ingest batch: last price and tick count per symbol. */
export type BatchSummary = Record<string, { p: number; n: number; t: number }>;

export interface TickSource {
  onBatch(handler: (summary: BatchSummary) => void): void;
  start(): Promise<void>;
  stop(): Promise<void>;
}

/** A connected client as the push service sees it (the WebSocket is hidden behind this). */
export interface ClientConnection {
  readonly id: string;
  send(message: string): void;
  bufferedBytes(): number;
  close(reason: string): void;
}
