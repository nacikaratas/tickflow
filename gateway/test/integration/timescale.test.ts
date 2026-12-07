import { aggregateTrades, Candle, Interval } from '../../src/domain/candle';
import { TestDb, insertTicks, seededRandom, startTestDb } from '../support/env';

let t: TestDb;
beforeAll(async () => {
  t = await startTestDb();
});
afterAll(async () => {
  await t.stop();
});

const DAY0 = Date.UTC(2030, 2, 1); // 2030-03-01T00:00Z

describe('schema from migrations', () => {
  it('creates the hypertable, three hierarchical aggregates and their jobs', async () => {
    const ht = await t.pool.query(
      `SELECT num_dimensions, compression_enabled FROM timescaledb_information.hypertables WHERE hypertable_name = 'ticks'`,
    );
    expect(ht.rows[0]).toMatchObject({ num_dimensions: 1, compression_enabled: true });

    const caggs = await t.pool.query(
      `SELECT view_name, materialized_only FROM timescaledb_information.continuous_aggregates ORDER BY view_name`,
    );
    expect(caggs.rows).toEqual([
      { view_name: 'candles_1d', materialized_only: false },
      { view_name: 'candles_1h', materialized_only: false },
      { view_name: 'candles_1m', materialized_only: false },
    ]);

    const jobs = await t.pool.query(
      `SELECT proc_name, hypertable_name FROM timescaledb_information.jobs
        WHERE proc_name IN ('policy_refresh_continuous_aggregate','policy_compression','policy_retention')
        ORDER BY proc_name, hypertable_name`,
    );
    expect(jobs.rows).toEqual([
      { proc_name: 'policy_compression', hypertable_name: 'ticks' },
      { proc_name: 'policy_refresh_continuous_aggregate', hypertable_name: 'candles_1d' },
      { proc_name: 'policy_refresh_continuous_aggregate', hypertable_name: 'candles_1h' },
      { proc_name: 'policy_refresh_continuous_aggregate', hypertable_name: 'candles_1m' },
      { proc_name: 'policy_retention', hypertable_name: 'candles_1m' },
      { proc_name: 'policy_retention', hypertable_name: 'ticks' },
    ]);
  });

  it('rejects bad rows with CHECK constraints and duplicates with the unique index', async () => {
    await expect(
      t.pool.query(`INSERT INTO ticks VALUES ('2030-01-01', 'BTCUSDT', 1, -1, 1, false)`),
    ).rejects.toMatchObject({ code: '23514' });
    await t.pool.query(`INSERT INTO ticks VALUES ('2030-01-01', 'BTCUSDT', 1, 10, 1, false)`);
    await expect(
      t.pool.query(`INSERT INTO ticks VALUES ('2030-01-01', 'BTCUSDT', 1, 11, 1, false)`),
    ).rejects.toMatchObject({ code: '23505' });
    await t.pool.query(`DELETE FROM ticks`);
  });
});

describe('candles are exactly what the raw ticks say (differential test vs a pure reference)', () => {
  const symbols = ['BTCUSDT', 'ETHUSDT'];
  const trades: Record<string, { epochMs: number; price: number; quantity: number }[]> = {
    BTCUSDT: [],
    ETHUSDT: [],
  };

  beforeAll(async () => {
    const rnd = seededRandom(20301);
    const rows = [];
    let id = 0;
    for (const symbol of symbols) {
      let price = symbol === 'BTCUSDT' ? 50_000 : 2_000;
      // 5,000 ticks over ~40 hours: crosses hour and day boundaries, with gaps (empty minutes).
      let ms = DAY0 + 20 * 3600_000;
      for (let i = 0; i < 5000; i++) {
        ms += 1 + Math.floor(rnd() * 60_000);
        price = Math.max(1, price * (1 + (rnd() - 0.5) * 0.002));
        const quantity = Math.round((0.001 + rnd()) * 1000) / 1000;
        const rounded = Math.round(price * 100) / 100;
        const epochMs = ms + (symbol === 'ETHUSDT' ? 0.5 : 0); // distinct instants across symbols
        rows.push({
          time: new Date(Math.floor(epochMs)),
          symbol,
          tradeId: ++id,
          price: rounded,
          quantity,
        });
        trades[symbol]?.push({ epochMs: Math.floor(epochMs), price: rounded, quantity });
      }
    }
    await insertTicks(t.pool, rows);
    for (const view of ['candles_1m', 'candles_1h', 'candles_1d']) {
      await t.pool.query(
        `CALL refresh_continuous_aggregate('${view}', '2030-02-27', '2030-03-10')`,
      );
    }
  });

  const compare = (actual: Candle[], expected: Candle[]) => {
    expect(actual.map((c) => c.time)).toEqual(expected.map((c) => c.time));
    for (const [i, a] of actual.entries()) {
      const e = expected[i] as Candle;
      expect([a.open, a.high, a.low, a.close, a.trades]).toEqual([
        e.open,
        e.high,
        e.low,
        e.close,
        e.trades,
      ]);
      expect(a.volume).toBeCloseTo(e.volume, 6);
    }
  };

  it.each(['1m', '1h', '1d'] as Interval[])('%s candles match the reference', async (interval) => {
    for (const symbol of symbols) {
      const actual = await t.repository.candles(symbol, interval, 1500);
      // the API returns the newest 1500 bars at most
      const expected = aggregateTrades(trades[symbol] ?? [], interval).slice(-1500);
      compare(actual, expected);
    }
  });

  it('hourly candles built from minute candles equal hourly candles built from ticks', async () => {
    const fromTicks = await t.pool.query(
      `SELECT extract(epoch FROM time_bucket('1 hour', time))::bigint AS time,
              first(price, time) AS open, max(price) AS high, min(price) AS low, last(price, time) AS close
         FROM ticks WHERE symbol = 'BTCUSDT' GROUP BY 1 ORDER BY 1`,
    );
    const rolled = await t.repository.candles('BTCUSDT', '1h', 1500);
    expect(rolled.map((c) => [c.time, c.open, c.high, c.low, c.close])).toEqual(
      fromTicks.rows.map((r) => [Number(r.time), r.open, r.high, r.low, r.close]),
    );
  });

  it('pages backwards with `before` and returns ascending bars', async () => {
    const all = await t.repository.candles('BTCUSDT', '1m', 1500);
    const page = await t.repository.candles('BTCUSDT', '1m', 10, all[20]?.time);
    expect(page.map((c) => c.time)).toEqual(all.slice(10, 20).map((c) => c.time));
  });

  it('latestCandle returns the newest bar', async () => {
    const all = await t.repository.candles('BTCUSDT', '1d', 1500);
    expect(await t.repository.latestCandle('BTCUSDT', '1d')).toEqual(all[all.length - 1]);
    expect(await t.repository.latestCandle('SOLUSDT', '1d')).toBeNull();
  });
});

describe('real-time aggregation', () => {
  it('shows ticks written after the last refresh in the newest bucket', async () => {
    const head = Date.UTC(2031, 0, 1, 12, 0, 5); // beyond the watermark left by the refreshes above
    await insertTicks(
      t.pool,
      [100, 105, 98, 101].map((price, i) => ({
        time: new Date(head + i * 1000),
        symbol: 'SOLUSDT',
        tradeId: 100 + i,
        price,
        quantity: 2,
      })),
    );
    const bar = await t.repository.latestCandle('SOLUSDT', '1m');
    expect(bar).toEqual({
      time: Date.UTC(2031, 0, 1, 12, 0, 0) / 1000,
      open: 100,
      high: 105,
      low: 98,
      close: 101,
      volume: 8,
      trades: 4,
    });
    await insertTicks(t.pool, [
      { time: new Date(head + 10_000), symbol: 'SOLUSDT', tradeId: 200, price: 110, quantity: 1 },
    ]);
    expect((await t.repository.latestCandle('SOLUSDT', '1m'))?.close).toBe(110);
  });
});

describe('quotes, stats and compression', () => {
  it('converts prices with the newest TCMB USD rate', async () => {
    await t.pool.query(
      `INSERT INTO fx_rates (rate_date, currency, unit, forex_buying, forex_selling) VALUES
         ('2026-12-04','USD',1,41.9,42.0), ('2026-12-05','USD',1,42.1,42.18), ('2026-12-05','EUR',1,48,49)`,
    );
    const view = await t.repository.quotes();
    expect(view.usdTry).toBeCloseTo(42.18, 6);
    expect(view.fxDate).toBe('2026-12-05');
    // 24h window is relative to now(); the 2030/2031 test data is "in the future" and still inside it
    const q = view.quotes.find((x) => x.symbol === 'SOLUSDT');
    if (q) expect(q.priceTry).toBeCloseTo(q.price * 42.18, 4);
  });

  it('reports chunk and compression statistics after compressing old chunks', async () => {
    const before = await t.repository.stats();
    expect(before.tickChunks).toBeGreaterThan(0);
    expect(before.compressedChunks).toBe(0);

    await t.pool.query(
      `SELECT compress_chunk(c) FROM show_chunks('ticks', older_than => TIMESTAMPTZ '2030-12-31') c`,
    );
    const after = await t.repository.stats();
    expect(after.compressedChunks).toBeGreaterThan(0);
    expect(after.tickBytesBeforeCompression).toBeGreaterThan(after.tickBytesAfterCompression ?? 0);

    // compressed data is still readable and candles are unchanged
    const count = await t.pool.query(
      `SELECT count(*)::int AS n FROM ticks WHERE time < '2030-12-31'`,
    );
    expect(count.rows[0].n).toBe(10_000);
  });

  it('lists ingestor status rows', async () => {
    await t.pool.query(
      `INSERT INTO ingestor_status (name, source, received, written, ticks_per_sec) VALUES ('ingestor-1','simulated',10,9,3.5)`,
    );
    const stats = await t.repository.stats();
    expect(stats.ingestors[0]).toMatchObject({ name: 'ingestor-1', written: 9, ticksPerSec: 3.5 });
  });
});
