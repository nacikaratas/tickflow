export const API_URL = process.env.NEXT_PUBLIC_API_URL ?? 'http://localhost:3000';
export const WS_URL = API_URL.replace(/^http/, 'ws') + '/ws';

export type Interval = '1m' | '1h' | '1d';
export const INTERVALS: Interval[] = ['1m', '1h', '1d'];

export interface Candle { time: number; open: number; high: number; low: number; close: number; volume: number; trades: number }
export interface SymbolInfo { symbol: string; baseAsset: string; quoteAsset: string }
export interface Quote { symbol: string; price: number; open24h: number; high24h: number; low24h: number; volume24h: number; change24hPct: number; priceTry: number | null }
export interface QuotesView { usdTry: number | null; fxDate: string | null; quotes: Quote[] }
export interface IngestorStatus { name: string; source: string; received: number; written: number; duplicates: number; dropped: number; queueDepth: number; ticksPerSec: number; updatedAt: string }
export interface Stats {
  database: {
    tickChunks: number; compressedChunks: number;
    tickBytesBeforeCompression: number | null; tickBytesAfterCompression: number | null;
    tickTableBytes: number; newestTickAt: string | null; ingestors: IngestorStatus[];
  };
  push: { batchesSeen: number; flushes: number; framesSent: number; framesSkipped: number; clientsClosed: number; candleQueries: number };
}

export async function get<T>(path: string): Promise<T> {
  const res = await fetch(`${API_URL}${path}`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`${path}: ${res.status}`);
  return (await res.json()) as T;
}

export const fmt = (v: number, digits = 2): string =>
  v.toLocaleString('en', { minimumFractionDigits: digits, maximumFractionDigits: digits });
/** Price precision follows magnitude: BTC 2 decimals, XRP 4. */
export const priceDigits = (p: number): number => (p >= 1000 ? 2 : p >= 10 ? 3 : 4);
export const bytes = (n: number | null): string => {
  if (n === null) return '-';
  const u = ['B', 'kB', 'MB', 'GB'];
  let i = 0;
  let v = n;
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
  return `${v.toFixed(i ? 1 : 0)} ${u[i]}`;
};
