import { Kysely, sql } from 'kysely';
import { Candle, INTERVALS, Interval } from '../../domain/candle';
import {
  DbStats,
  IngestorStatus,
  MarketRepository,
  Quote,
  QuotesView,
  SymbolInfo,
} from '../../application/ports';
import { Database } from './schema';

/** Table names come from a closed set, never from user input. */
const VIEW: Record<Interval, string> = {
  '1m': 'candles_1m',
  '1h': 'candles_1h',
  '1d': 'candles_1d',
};
if (Object.keys(VIEW).length !== INTERVALS.length) throw new Error('every interval needs a view');

interface CandleRow {
  time: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  trades: number;
}

const toCandle = (r: CandleRow): Candle => ({
  time: Number(r.time),
  open: r.open,
  high: r.high,
  low: r.low,
  close: r.close,
  volume: r.volume,
  trades: Number(r.trades),
});

export class PgMarketRepository implements MarketRepository {
  constructor(private readonly db: Kysely<Database>) {}

  async ping(): Promise<void> {
    await sql`SELECT 1`.execute(this.db);
  }

  async listSymbols(): Promise<SymbolInfo[]> {
    const rows = await this.db
      .selectFrom('symbols')
      .select(['symbol', 'base_asset', 'quote_asset'])
      .where('enabled', '=', true)
      .orderBy('symbol')
      .execute();
    return rows.map((r) => ({
      symbol: r.symbol,
      baseAsset: r.base_asset,
      quoteAsset: r.quote_asset,
    }));
  }

  async candles(
    symbol: string,
    interval: Interval,
    limit: number,
    beforeSec?: number,
  ): Promise<Candle[]> {
    const view = sql.table(VIEW[interval]);
    const before = beforeSec === undefined ? sql`` : sql`AND bucket < to_timestamp(${beforeSec})`;
    // Newest N descending (index scan on (symbol, bucket DESC), stops after N rows), then flip.
    const { rows } = await sql<CandleRow>`
      SELECT extract(epoch FROM bucket)::bigint AS time, open, high, low, close, volume, trades
        FROM ${view}
       WHERE symbol = ${symbol} ${before}
       ORDER BY bucket DESC
       LIMIT ${limit}`.execute(this.db);
    return rows.map(toCandle).reverse();
  }

  async latestCandle(symbol: string, interval: Interval): Promise<Candle | null> {
    const [candle] = await this.candles(symbol, interval, 1);
    return candle ?? null;
  }

  async quotes(): Promise<QuotesView> {
    const fx = await sql<{ rate_date: string; forex_selling: string }>`
      SELECT to_char(rate_date, 'YYYY-MM-DD') AS rate_date, forex_selling FROM fx_rates
       WHERE currency = 'USD' AND forex_selling IS NOT NULL
       ORDER BY rate_date DESC LIMIT 1`.execute(this.db);
    const usdTry = fx.rows[0] ? Number(fx.rows[0].forex_selling) : null;
    const fxDate = fx.rows[0]?.rate_date ?? null; // text: a JS Date would shift the day by the server's UTC offset

    const { rows } = await sql<{
      symbol: string;
      quote_asset: string;
      price: number;
      open24: number;
      high24: number;
      low24: number;
      vol24: number;
    }>`
      SELECT c.symbol, s.quote_asset,
             last(c.close, c.bucket) AS price, first(c.open, c.bucket) AS open24,
             max(c.high) AS high24, min(c.low) AS low24, sum(c.volume) AS vol24
        FROM candles_1m c JOIN symbols s USING (symbol)
       WHERE c.bucket >= now() - INTERVAL '24 hours' AND s.enabled
       GROUP BY c.symbol, s.quote_asset
       ORDER BY c.symbol`.execute(this.db);

    const quotes: Quote[] = rows.map((r) => ({
      symbol: r.symbol,
      price: r.price,
      open24h: r.open24,
      high24h: r.high24,
      low24h: r.low24,
      volume24h: r.vol24,
      change24hPct: r.open24 > 0 ? ((r.price - r.open24) / r.open24) * 100 : 0,
      priceTry:
        usdTry !== null && (r.quote_asset === 'USDT' || r.quote_asset === 'USD')
          ? r.price * usdTry
          : null,
    }));
    return { usdTry, fxDate, quotes };
  }

  async stats(): Promise<DbStats> {
    const chunks = await sql<{ total: number; compressed: number }>`
      SELECT count(*) AS total, count(*) FILTER (WHERE is_compressed) AS compressed
        FROM timescaledb_information.chunks WHERE hypertable_name = 'ticks'`.execute(this.db);
    const comp = await sql<{ before: number | null; after: number | null }>`
      SELECT sum(before_compression_total_bytes)::bigint AS before,
             sum(after_compression_total_bytes)::bigint AS after
        FROM chunk_compression_stats('ticks')`.execute(this.db);
    const size = await sql<{ bytes: number }>`
      SELECT hypertable_size('ticks')::bigint AS bytes`.execute(this.db);
    const newest = await sql<{ t: Date | null }>`SELECT max(time) AS t FROM ticks
       WHERE time > now() - INTERVAL '1 day'`.execute(this.db);
    const status = await sql<{
      name: string;
      source: string;
      received: number;
      written: number;
      duplicates: number;
      dropped: number;
      queue_depth: number;
      ticks_per_sec: number;
      updated_at: Date;
    }>`SELECT * FROM ingestor_status ORDER BY name`.execute(this.db);

    const ingestors: IngestorStatus[] = status.rows.map((r) => ({
      name: r.name,
      source: r.source,
      received: r.received,
      written: r.written,
      duplicates: r.duplicates,
      dropped: r.dropped,
      queueDepth: r.queue_depth,
      ticksPerSec: r.ticks_per_sec,
      updatedAt: r.updated_at.toISOString(),
    }));
    return {
      tickChunks: Number(chunks.rows[0]?.total ?? 0),
      compressedChunks: Number(chunks.rows[0]?.compressed ?? 0),
      tickBytesBeforeCompression: comp.rows[0]?.before ?? null,
      tickBytesAfterCompression: comp.rows[0]?.after ?? null,
      tickTableBytes: size.rows[0]?.bytes ?? 0,
      newestTickAt: newest.rows[0]?.t ? newest.rows[0].t.toISOString() : null,
      ingestors,
    };
  }
}
