import { AddressInfo } from 'node:net';
import { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { WebSocket } from 'ws';
import { createApp } from '../../src/create-app';
import { TestDb, insertTicks, startTestDb } from '../support/env';

let t: TestDb;
let app: INestApplication;
let base: string;

beforeAll(async () => {
  t = await startTestDb({ PUSH_INTERVAL_MS: '50', WS_MAX_SUBSCRIPTIONS: '3' });
  app = await createApp({ config: t.config, db: t.db, services: t, logger: false });
  await app.listen(0, '127.0.0.1');
  base = `127.0.0.1:${(app.getHttpServer().address() as AddressInfo).port}`;
});
afterAll(async () => {
  await app.close();
  await t.stop();
});

const nowTick = (symbol: string, id: number, price: number, offsetMs = 0) => ({
  time: new Date(Date.now() + offsetMs),
  symbol,
  tradeId: id,
  price,
  quantity: 1,
});

/** What the Python ingestor does after each committed batch. */
const notify = (summary: Record<string, { p: number; n: number; t: number }>) =>
  t.pool.query(`SELECT pg_notify('tick_batch', $1)`, [JSON.stringify(summary)]);

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Frame = any; // JSON frames are asserted field by field in the tests

class Client {
  readonly frames: { event: string; data: Frame }[] = [];
  private constructor(readonly ws: WebSocket) {
    ws.on('message', (raw) => this.frames.push(JSON.parse(raw.toString())));
  }
  static async connect(): Promise<Client> {
    const ws = new WebSocket(`ws://${base}/ws`);
    await new Promise<void>((resolve, reject) => {
      ws.once('open', () => resolve());
      ws.once('error', reject);
    });
    return new Client(ws);
  }
  send(event: string, data: unknown): void {
    this.ws.send(JSON.stringify({ event, data }));
  }
  async waitFor(event: string, timeoutMs = 5000, predicate: (d: Frame) => boolean = () => true) {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const hit = this.frames.find((f) => f.event === event && predicate(f.data));
      if (hit) return hit.data;
      if (Date.now() > deadline) {
        throw new Error(
          `no "${event}" frame within ${timeoutMs} ms; got ${JSON.stringify(this.frames)}`,
        );
      }
      await new Promise((r) => setTimeout(r, 20));
    }
  }
  close(): void {
    this.ws.close();
  }
}

describe('REST', () => {
  it('health checks the database', async () => {
    await request(app.getHttpServer()).get('/health').expect(200, { status: 'ok' });
  });

  it('lists the seeded symbols', async () => {
    const res = await request(app.getHttpServer()).get('/v1/symbols').expect(200);
    expect(res.body.map((s: { symbol: string }) => s.symbol)).toEqual([
      'BNBUSDT',
      'BTCUSDT',
      'ETHUSDT',
      'SOLUSDT',
      'XRPUSDT',
    ]);
  });

  it('serves candles, defaulting interval and limit', async () => {
    await insertTicks(t.pool, [nowTick('XRPUSDT', 1, 2.1), nowTick('XRPUSDT', 2, 2.4, 5)]);
    const res = await request(app.getHttpServer()).get('/v1/candles?symbol=xrpusdt').expect(200);
    expect(res.body.symbol).toBe('XRPUSDT');
    expect(res.body.interval).toBe('1m');
    const last = res.body.candles[res.body.candles.length - 1];
    expect(last).toMatchObject({ open: 2.1, high: 2.4, low: 2.1, close: 2.4, trades: 2 });
  });

  it.each([
    ['/v1/candles', 400],
    ['/v1/candles?symbol=BTCUSDT&interval=5m', 400],
    ['/v1/candles?symbol=BTCUSDT&limit=0', 400],
    ['/v1/candles?symbol=BTCUSDT&limit=99999', 400],
    ["/v1/candles?symbol=BTC'%3BDROP", 400],
    ['/v1/candles?symbol=DOGEUSDT', 404],
  ])('rejects %s with %i and a uniform error body', async (url, status) => {
    const res = await request(app.getHttpServer()).get(url).expect(status);
    expect(res.body.error.code).toEqual(expect.any(String));
  });

  it('exposes quotes, stats and Swagger', async () => {
    await request(app.getHttpServer()).get('/v1/quotes').expect(200);
    const stats = await request(app.getHttpServer()).get('/v1/stats').expect(200);
    expect(stats.body.database.tickChunks).toBeGreaterThan(0);
    expect(stats.body.push).toHaveProperty('framesSent');
    await request(app.getHttpServer()).get('/docs').expect(200);
  });
});

describe('WebSocket /ws', () => {
  it('pushes the live candle when the ingestor notifies', async () => {
    const c = await Client.connect();
    c.send('subscribe', { channel: 'candles', symbol: 'btcusdt', interval: '1m' });
    expect(await c.waitFor('subscribed')).toMatchObject({ symbol: 'BTCUSDT', interval: '1m' });

    await insertTicks(t.pool, [nowTick('BTCUSDT', 1, 97_000), nowTick('BTCUSDT', 2, 97_050, 5)]);
    await notify({ BTCUSDT: { p: 97_050, n: 2, t: Date.now() } });

    const data = await c.waitFor('candle');
    expect(data).toMatchObject({ symbol: 'BTCUSDT', interval: '1m' });
    expect(data.candle).toMatchObject({ open: 97_000, high: 97_050, close: 97_050, trades: 2 });

    // the bar keeps updating as more ticks land
    await insertTicks(t.pool, [nowTick('BTCUSDT', 3, 96_900, 10)]);
    await notify({ BTCUSDT: { p: 96_900, n: 1, t: Date.now() } });
    await c.waitFor('candle', 5000, (d) => d.candle.close === 96_900 && d.candle.low === 96_900);
    c.close();
  });

  it('serves several subscribers and only for the symbols they asked for', async () => {
    const a = await Client.connect();
    const b = await Client.connect();
    a.send('subscribe', { channel: 'candles', symbol: 'ETHUSDT', interval: '1m' });
    b.send('subscribe', { channel: 'candles', symbol: 'SOLUSDT', interval: '1m' });
    await a.waitFor('subscribed');
    await b.waitFor('subscribed');
    await insertTicks(t.pool, [nowTick('ETHUSDT', 1, 3400)]);
    await notify({ ETHUSDT: { p: 3400, n: 1, t: Date.now() } });
    await a.waitFor('candle');
    await new Promise((r) => setTimeout(r, 300));
    expect(b.frames.filter((f) => f.event === 'candle')).toHaveLength(0);
    a.close();
    b.close();
  });

  it('streams quotes without a database read', async () => {
    const c = await Client.connect();
    c.send('subscribe', { channel: 'quotes' });
    await c.waitFor('subscribed');
    await notify({ BNBUSDT: { p: 700.5, n: 3, t: 123 } });
    const data = await c.waitFor('quotes');
    expect(data.prices.BNBUSDT).toEqual({ price: 700.5, ts: 123 });
    c.close();
  });

  it('stops pushing after unsubscribe', async () => {
    const c = await Client.connect();
    c.send('subscribe', { channel: 'candles', symbol: 'XRPUSDT', interval: '1h' });
    await c.waitFor('subscribed');
    c.send('unsubscribe', { channel: 'candles', symbol: 'XRPUSDT', interval: '1h' });
    await c.waitFor('unsubscribed');
    await notify({ XRPUSDT: { p: 2.5, n: 1, t: 1 } });
    await new Promise((r) => setTimeout(r, 300));
    expect(c.frames.filter((f) => f.event === 'candle')).toHaveLength(0);
    c.close();
  });

  it('answers bad commands with an error event instead of dropping the connection', async () => {
    const c = await Client.connect();
    c.send('subscribe', { channel: 'candles', symbol: 'DOGEUSDT', interval: '1m' });
    expect((await c.waitFor('error')).code).toBe('NOT_FOUND');
    c.send('subscribe', { channel: 'candles', symbol: 'BTCUSDT', interval: '5m' });
    await c.waitFor('error', 5000, (d) => d.code === 'VALIDATION');
    c.send('subscribe', { channel: 'nope' });
    await c.waitFor('error', 5000, (d) => d.code === 'VALIDATION');
    expect(c.ws.readyState).toBe(WebSocket.OPEN);
    c.close();
  });

  it('caps subscriptions per client', async () => {
    const c = await Client.connect();
    for (const sym of ['BTCUSDT', 'ETHUSDT', 'SOLUSDT']) {
      c.send('subscribe', { channel: 'candles', symbol: sym, interval: '1m' });
    }
    await c.waitFor('subscribed', 5000, (d) => d.symbol === 'SOLUSDT');
    c.send('subscribe', { channel: 'candles', symbol: 'BNBUSDT', interval: '1m' });
    expect((await c.waitFor('error', 5000, (d) => d.code === 'LIMIT_EXCEEDED')).message).toMatch(
      /at most 3/,
    );
    c.close();
  });

  it('forgets a client that disconnects', async () => {
    const c = await Client.connect();
    c.send('subscribe', { channel: 'candles', symbol: 'BNBUSDT', interval: '1d' });
    await c.waitFor('subscribed');
    expect(t.registry.watched(['BNBUSDT'])).toHaveLength(1);
    c.close();
    const deadline = Date.now() + 3000;
    while (t.registry.watched(['BNBUSDT']).length > 0 && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 20));
    }
    expect(t.registry.watched(['BNBUSDT'])).toEqual([]);
  });
});
