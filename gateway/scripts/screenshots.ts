/**
 * Produces docs/screenshots/* and docs/explain-queries.txt from a running, backfilled stack
 * (docker compose up -d; docker compose --profile seed run --rm backfill): captures the Next.js
 * dashboard, Swagger and SQL / benchmark / fan-out evidence cards with Playwright.
 */
import fs from 'node:fs';
import path from 'node:path';
import { chromium, Page } from 'playwright';
import { Client } from 'pg';
import { WebSocket } from 'ws';

const API = process.env.API_URL ?? 'http://localhost:3000';
const WEB = process.env.WEB_URL ?? 'http://localhost:3001';
const DB = process.env.DATABASE_URL ?? 'postgres://tickflow:tickflow@localhost:5432/tickflow';
const ROOT = path.resolve(__dirname, '../..');
const OUT = path.join(ROOT, 'docs/screenshots');
const FRAMES = process.env.FRAMES_DIR ?? path.join(ROOT, '.frames');
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const esc = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;');

function card(title: string, subtitle: string, body: string, width = 1180): string {
  return `<html><body style="margin:0;background:#0b0f14;font-family:ui-monospace,Consolas,monospace;color:#c9d1d9">
  <div style="padding:20px 26px;width:${width}px">
    <div style="font:600 18px system-ui;color:#58a6ff">${esc(title)}</div>
    <div style="font:13px system-ui;color:#8b949e;margin:4px 0 14px">${esc(subtitle)}</div>
    <pre style="margin:0;font-size:13px;line-height:1.5;white-space:pre-wrap">${body}</pre></div></body></html>`;
}

async function renderCard(page: Page, file: string, html: string): Promise<void> {
  await page.setContent(html);
  await page.screenshot({ path: path.join(OUT, file), fullPage: true });
  console.log('wrote', file);
}

async function plan(c: Client, sql: string): Promise<string> {
  const rows = (await c.query(`EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING ON)\n${sql}`)).rows;
  return rows.map((r) => r['QUERY PLAN'] as string).join('\n');
}
const ms = (p: string) => /Execution Time: ([\d.]+) ms/.exec(p)?.[1] ?? '?';

async function stats() {
  const res = await fetch(`${API}/v1/stats`);
  return ((await res.json()) as { push: Record<string, number> }).push;
}

/** 100 WebSocket clients on the same candle stream for 10 s: how many database reads does that cost? */
async function fanOutExperiment(): Promise<string> {
  const before = await stats();
  const clients: WebSocket[] = [];
  const received: number[] = [];
  const url = API.replace(/^http/, 'ws') + '/ws';
  for (let i = 0; i < 100; i++) {
    const ws = new WebSocket(url);
    received.push(0);
    ws.on('message', (m) => {
      if (JSON.parse(m.toString()).event === 'candle') received[i] = (received[i] ?? 0) + 1;
    });
    await new Promise<void>((resolve, reject) => {
      ws.once('open', () => resolve());
      ws.once('error', reject);
    });
    ws.send(
      JSON.stringify({
        event: 'subscribe',
        data: { channel: 'candles', symbol: 'BTCUSDT', interval: '1m' },
      }),
    );
    clients.push(ws);
  }
  await sleep(10_000);
  const after = await stats();
  clients.forEach((c) => c.close());
  const d = (k: string) => (after[k] ?? 0) - (before[k] ?? 0);
  const perClient = received.reduce((a, b) => a + b, 0) / received.length;
  return (
    `  100 WebSocket clients, all subscribed to BTCUSDT 1m, for 10 seconds\n\n` +
    `  ingest batches announced by NOTIFY   ${String(d('batchesSeen')).padStart(6)}\n` +
    `  coalesced flushes (every 250 ms)     ${String(d('flushes')).padStart(6)}\n` +
    `  candle reads from TimescaleDB        ${String(d('candleQueries')).padStart(6)}   <- one per flush, not per client\n` +
    `  frames delivered                     ${String(d('framesSent')).padStart(6)}   (${perClient.toFixed(1)} per client)\n` +
    `  frames skipped (slow client)         ${String(d('framesSkipped')).padStart(6)}\n` +
    `  clients disconnected as too slow     ${String(d('clientsClosed')).padStart(6)}`
  );
}

async function main(): Promise<void> {
  fs.mkdirSync(OUT, { recursive: true });
  fs.mkdirSync(FRAMES, { recursive: true });
  const browser = await chromium.launch();
  const page = await browser.newPage({ viewport: { width: 1560, height: 1020 } });

  // ---- 1. live dashboard
  await page.goto(WEB);
  await page.waitForSelector('#chart canvas');
  await page.waitForSelector('.pill.live');
  await page.waitForSelector('text=compression ratio');
  await sleep(4000);
  await page.screenshot({ path: path.join(OUT, '01-live-dashboard.png') });
  console.log('wrote 01-live-dashboard.png');

  // ---- frames for the GIF: the chart while ticks stream in (1m candles)
  const chartBox = await page.locator('section').first().boundingBox();
  if (chartBox) {
    for (let i = 0; i < 24; i++) {
      await page.screenshot({
        path: path.join(FRAMES, `f${String(i).padStart(2, '0')}.png`),
        clip: { x: chartBox.x, y: chartBox.y, width: chartBox.width, height: 480 },
      });
      await sleep(400);
    }
  }

  // ---- 2. another symbol and timeframe
  await page.click('button.ticker:has-text("ETHUSDT")');
  await page.click('.seg button:has-text("1h")');
  await sleep(2500);
  await page.screenshot({ path: path.join(OUT, '02-eth-hourly.png') });
  console.log('wrote 02-eth-hourly.png');

  // ---- 3. Swagger
  await page.goto(`${API}/docs`);
  await page.waitForSelector('.swagger-ui .opblock-tag');
  await page.screenshot({ path: path.join(OUT, '03-swagger-ui.png') });
  console.log('wrote 03-swagger-ui.png');

  const cards = await browser.newPage({ viewport: { width: 1240, height: 120 } });

  // ---- 4. the database objects the pipeline is made of
  const pg = new Client({ connectionString: DB });
  await pg.connect();
  const caggs = (
    await pg.query(`SELECT view_name, materialized_only AS realtime_off,
                           split_part(view_definition, 'FROM', 2) AS source
                      FROM timescaledb_information.continuous_aggregates ORDER BY view_name`)
  ).rows;
  const jobs = (
    await pg.query(`SELECT proc_name, hypertable_name, schedule_interval::text AS every, config::text
                      FROM timescaledb_information.jobs WHERE proc_name LIKE 'policy_%' AND hypertable_name IS NOT NULL
                     ORDER BY job_id`)
  ).rows;
  const chunks = (
    await pg.query(`SELECT c.chunk_name, c.range_start::date AS from_day, c.is_compressed,
                           pg_size_pretty(before_compression_total_bytes) AS before,
                           pg_size_pretty(after_compression_total_bytes) AS after
                      FROM timescaledb_information.chunks c
                      LEFT JOIN chunk_compression_stats('ticks') s
                        ON s.chunk_name = c.chunk_name
                     WHERE c.hypertable_name = 'ticks' ORDER BY c.range_start`)
  ).rows;
  const pad = (v: unknown, n: number) => String(v ?? '').padEnd(n);
  const lines: string[] = [
    '-- continuous aggregates (hierarchical: 1m <- ticks, 1h <- 1m, 1d <- 1h)',
  ];
  for (const r of caggs) {
    lines.push(
      `  ${pad(r.view_name, 11)} real-time head: ${r.realtime_off ? 'off' : 'on '}  built FROM${String(r.source).split('\n')[0]}`,
    );
  }
  lines.push('', '-- background jobs (policies)');
  for (const r of jobs) {
    lines.push(
      `  ${pad(r.proc_name, 38)} ${pad(r.hypertable_name, 11)} every ${pad(r.every, 9)} ${r.config}`,
    );
  }
  lines.push('', '-- ticks chunks (1 day each)');
  for (const r of chunks) {
    lines.push(
      `  ${pad(r.chunk_name, 18)} ${new Date(r.from_day).toISOString().slice(0, 10)}  compressed=${pad(r.is_compressed, 5)} ${r.is_compressed ? `${r.before} -> ${r.after}` : ''}`,
    );
  }
  await renderCard(
    cards,
    '04-database-objects.png',
    card(
      'What TimescaleDB is doing for us',
      'Hierarchical continuous aggregates, refresh / compression / retention jobs and compressed chunks, read live from the catalog.',
      esc(lines.join('\n')),
    ),
  );

  // ---- 5. EXPLAIN: the chart query on the aggregate vs aggregating raw ticks
  const apiSql = `SELECT extract(epoch FROM bucket)::bigint AS time, open, high, low, close, volume, trades
                    FROM candles_1m WHERE symbol = 'BTCUSDT' ORDER BY bucket DESC LIMIT 300`;
  const hourly = `SELECT * FROM candles_1h WHERE symbol = 'BTCUSDT' ORDER BY bucket DESC LIMIT 72`;
  const rawHourly = `SELECT time_bucket('1 hour', time) AS bucket, first(price, time), max(price), min(price), last(price, time), sum(quantity)
                       FROM ticks WHERE symbol = 'BTCUSDT' AND time >= now() - INTERVAL '72 hours' GROUP BY 1 ORDER BY 1`;
  await pg.query('ANALYZE');
  const p1 = await plan(pg, apiSql);
  const p2 = await plan(pg, hourly);
  const p3 = await plan(pg, rawHourly);
  fs.writeFileSync(
    path.join(ROOT, 'docs/explain-queries.txt'),
    `-- 1. GET /v1/candles?symbol=BTCUSDT&interval=1m&limit=300 (real-time continuous aggregate)\n${apiSql}\n${p1}\n\n` +
      `-- 2. GET /v1/candles?symbol=BTCUSDT&interval=1h&limit=72 (hierarchical aggregate)\n${hourly}\n${p2}\n\n` +
      `-- 3. the same 72 hourly bars computed from raw ticks (what the aggregate saves us)\n${rawHourly}\n${p3}\n`,
  );
  await renderCard(
    cards,
    '05-explain-candles.png',
    card(
      'The chart query: aggregate vs raw ticks',
      `72 hourly bars: candles_1h ${ms(p2)} ms, from raw ticks ${ms(p3)} ms. 300 one-minute bars: ${ms(p1)} ms.`,
      `<span style="color:#79c0ff">-- 1m, newest 300 bars</span>\n${esc(p1)}\n\n<span style="color:#79c0ff">-- 1h, newest 72 bars</span>\n${esc(p2)}\n\n<span style="color:#79c0ff">-- same 72 bars from raw ticks</span>\n${esc(p3)}`,
    ),
  );
  await pg.end();

  // ---- 6. benchmark numbers (docs/benchmarks.txt is produced by `python -m tickflow_ingestor bench`)
  const bench = path.join(ROOT, 'docs/benchmarks.txt');
  if (fs.existsSync(bench)) {
    await renderCard(
      cards,
      '06-benchmarks.png',
      card(
        'Write paths, compression and aggregate reads',
        'Measured on a laptop with TimescaleDB in Docker: python -m tickflow_ingestor bench',
        esc(fs.readFileSync(bench, 'utf8')),
      ),
    );
  }

  // ---- 7. WebSocket fan-out
  console.log('running 10 s fan-out experiment...');
  await renderCard(
    cards,
    '07-websocket-fanout.png',
    card(
      'One database read serves every subscriber',
      'Signals are coalesced per 250 ms; each watched (symbol, interval) is read once per flush.',
      esc(await fanOutExperiment()),
    ),
  );

  await browser.close();
}

main().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
