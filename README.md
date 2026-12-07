# tickflow

[![CI](https://github.com/nacikaratas/tickflow/actions/workflows/ci.yml/badge.svg)](https://github.com/nacikaratas/tickflow/actions/workflows/ci.yml)
![TypeScript strict](https://img.shields.io/badge/TypeScript-strict-3178c6)
![Python mypy strict](https://img.shields.io/badge/Python-mypy%20strict-3776ab)
![TimescaleDB](https://img.shields.io/badge/TimescaleDB-PostgreSQL%2016-fdb515)
![License MIT](https://img.shields.io/badge/license-MIT-green)

**A real-time market-data pipeline: an asyncio ingestor streams Binance trades and TCMB exchange rates into
TimescaleDB, hierarchical continuous aggregates turn them into 1m / 1h / 1d candles, and a NestJS gateway
pushes the live candle to browsers over WebSocket, with backpressure at both ends.**

Part of the *Ledgerline* series (day 6 of 15): the market-data layer of a fictional mid-size company's
finance and ERP backend. Python (asyncio) ingestor, TimescaleDB, NestJS REST + WebSocket gateway, Next.js
live candlestick dashboard.

![Live candles](docs/screenshots/live.gif)

![Dashboard](docs/screenshots/01-live-dashboard.png)

| Another symbol, hourly candles | What TimescaleDB is doing for us |
|---|---|
| ![ETH 1h](docs/screenshots/02-eth-hourly.png) | ![Catalog](docs/screenshots/04-database-objects.png) |

| Chart query: aggregate vs raw ticks | 100 WebSocket clients, 44 database reads |
|---|---|
| ![EXPLAIN](docs/screenshots/05-explain-candles.png) | ![Fan-out](docs/screenshots/07-websocket-fanout.png) |

More: [write-path and compression benchmark](docs/screenshots/06-benchmarks.png), [Swagger UI](docs/screenshots/03-swagger-ui.png).

## Features

- **Two sources, one pipeline.** Binance public trade WebSocket (reconnect with exponential backoff and
  full jitter, malformed frames ignored) and a deterministic GBM **simulator** (default, works offline,
  resumes from the last stored price). Plus the **TCMB** daily rate XML (parsed with `defusedxml`,
  idempotent upsert into a hypertable).
- **Backpressure you can see.** A bounded buffer with an explicit overflow policy
  (`drop_oldest` or `block`), every drop counted and shown in the dashboard
  ([ADR 0003](docs/adr/0003-backpressure-and-notify-coalescing.md)).
- **Fast, idempotent writes.** `COPY` into a staging table, then an anti-join `INSERT`: **66k rows/s** per
  connection, 2.2x faster than `ON CONFLICT DO NOTHING`, replays are harmless
  ([ADR 0002](docs/adr/0002-write-path-copy-staging-and-anti-join.md)).
- **TimescaleDB does the heavy lifting.** Hypertable (1-day chunks), columnar compression (**12x**),
  retention, and **hierarchical continuous aggregates** `ticks -> 1m -> 1h -> 1d` with a real-time head
  ([ADR 0001](docs/adr/0001-timescaledb-over-plain-postgres.md)).
- **Live fan-out without a database read per client.** `NOTIFY` per committed batch, coalesced every 250 ms,
  one candle read per watched stream, per-client skip / disconnect on a slow socket.
- **TRY conversion.** `/v1/quotes` prices crypto in Turkish lira with the newest TCMB USD/TRY selling rate.
- **Next.js dashboard**: candlestick + volume (lightweight-charts), live tickers with flash, storage /
  ingestor / fan-out panels.
- Central error handling, zod-validated input and config, OpenAPI, typed errors on the WebSocket.

## Architecture

```mermaid
flowchart LR
    BIN[Binance trade WS] --> SRC
    SIM[GBM simulator] --> SRC
    subgraph Ingestor [Python asyncio ingestor]
      SRC[source] -->|put| BUF[(bounded TickBuffer<br/>drop_oldest / block)]
      BUF -->|drain batch or 250 ms| WR[writer<br/>COPY + anti-join]
      TCMB[TCMB poller] --> WR
      ST[status loop]
    end
    WR -->|COPY, NOTIFY tick_batch| DB[(TimescaleDB<br/>ticks hypertable<br/>candles_1m, 1h, 1d)]
    ST --> DB
    DB -->|LISTEN| GW
    subgraph Gateway [NestJS gateway]
      GW[PgTickListener] --> PS[PushService<br/>coalesce + skip + close]
      REG[SubscriptionRegistry] --- PS
      REST[REST controllers] --> MS[MarketService]
    end
    MS -->|SQL| DB
    PS -->|candle frames| WS[/WebSocket /ws/]
    WS --> UI[Next.js dashboard]
    REST --> UI
```

Gateway layers: `domain` (candle math, subscription registry, backpressure decision, no framework) ->
`application` (use cases and ports) -> `infrastructure` (Kysely / `pg`) -> `interface` (REST + WebSocket).

## Tech stack

Python 3.11 (asyncio, asyncpg, websockets, httpx, pydantic-settings) - TimescaleDB 2 on PostgreSQL 16 -
NestJS 11 (REST + `ws` gateway), Kysely, node-pg-migrate - Next.js 15, lightweight-charts - Docker
Compose - GitHub Actions - pytest, Jest, Testcontainers, Playwright.

## Quick start

```bash
docker compose up -d --build          # TimescaleDB, migrations, ingestor (simulated), gateway, dashboard
docker compose --profile seed run --rm backfill    # optional: 72 h of history (648k ticks, via COPY)
```

* Dashboard: <http://localhost:3001> - Swagger: <http://localhost:3000/docs> - WebSocket: `ws://localhost:3000/ws`
* Real market data instead of the simulator: `TICKFLOW_SOURCE=binance docker compose up -d ingestor`
  (public stream, no key). The TCMB poller runs in both modes.
* The simulator starts near the live Binance prices of 2026-12-07; its prices are **synthetic**
  and the dashboard labels the source.

Local development: `cd gateway && npm ci && npm run dev` (needs `DATABASE_URL`), `cd ingestor &&
pip install -r requirements-dev.txt && python -m tickflow_ingestor run`, `cd web && npm ci && npm run dev`.

## API examples

```bash
curl 'http://localhost:3000/v1/candles?symbol=BTCUSDT&interval=1h&limit=3'
# {"symbol":"BTCUSDT","interval":"1h","candles":[{"time":1796634000,"open":47027.89,"high":47207.0,"low":46822.43,"close":46824.69,"volume":387.41,"trades":1800}, ...]}

curl 'http://localhost:3000/v1/quotes'
# {"usdTry":50.8999,"fxDate":"2026-12-04","quotes":[{"symbol":"BTCUSDT","price":46729.74,"change24hPct":-0.04,"priceTry":2378539.15, ...}]}

curl 'http://localhost:3000/v1/stats'   # chunks, compression ratio, ingestor throughput, push counters
curl 'http://localhost:3000/v1/candles?symbol=DOGEUSDT'   # 404 {"error":{"code":"NOT_FOUND",...}}
```

WebSocket (`@nestjs/platform-ws` envelope `{event, data}`):

```js
const ws = new WebSocket('ws://localhost:3000/ws');
ws.onopen = () => {
  ws.send(JSON.stringify({ event: 'subscribe', data: { channel: 'candles', symbol: 'BTCUSDT', interval: '1m' } }));
  ws.send(JSON.stringify({ event: 'subscribe', data: { channel: 'quotes' } }));
};
ws.onmessage = (m) => console.log(JSON.parse(m.data));
// {"event":"candle","data":{"symbol":"BTCUSDT","interval":"1m","candle":{"time":1796642160,"open":...,"close":...,"trades":913}}}
// {"event":"quotes","data":{"prices":{"BTCUSDT":{"price":97083.7,"ts":1796642161234}}}}
// bad commands answer {"event":"error","data":{"code":"NOT_FOUND"|"VALIDATION"|"LIMIT_EXCEEDED","message":...}}
```

## Tests

84 tests, all real: **51 in the gateway** (22 unit with 98% line coverage of domain + application, 29
integration on a real TimescaleDB started by Testcontainers) and **33 in the ingestor** (22 unit, 11
integration on Testcontainers).

```bash
cd gateway  && npm run test:cov && npx jest test/integration --runInBand
cd ingestor && pytest -q          # needs Docker for the integration tests
```

What the integration tests prove:

- Continuous aggregates (1m, 1h, 1d, built on each other) equal a **pure TypeScript reference** computed
  from the raw ticks, on 10,000 random ticks crossing hour and day boundaries; the Python suite does the
  same per minute against its own reference.
- The newest bar includes ticks written *after* the last refresh (real-time aggregation).
- Replayed trades are deduplicated; a CHECK violation rolls the whole batch back; a poison batch is
  counted and does not stop the writer; `NOTIFY` carries the per-symbol summary.
- Compression keeps data readable and the stats endpoint reports the ratio.
- WebSocket end to end: `INSERT` + `NOTIFY` -> frame at the subscriber; unsubscribe, per-client
  subscription cap, malformed commands, cleanup on disconnect.
- Unit level: 100 batches and 2 clients -> **one** database read; a slow client skips frames while a fast
  one keeps receiving; a hopeless client is closed and forgotten; a failed read retries on the next flush.

## Project structure

```
migrations/             SQL: hypertable, continuous aggregates, policies, fx + status (shared by both services)
ingestor/               Python: buffer, writer (COPY), binance, simulator, tcmb, status, backfill, bench
gateway/src/domain/         candle math, subscription registry, backpressure decision
gateway/src/application/    MarketService, PushService, ports
gateway/src/infrastructure/ Kysely repository, LISTEN/NOTIFY listener, migrations
gateway/src/interface/      REST controllers, WebSocket gateway
web/                    Next.js dashboard
docs/                   ADRs, database design, benchmarks, EXPLAIN output, screenshots
```

## Engineering decisions

- [ADR 0001: TimescaleDB over plain PostgreSQL partitions](docs/adr/0001-timescaledb-over-plain-postgres.md)
- [ADR 0002: COPY into staging + anti-join INSERT, measured against alternatives](docs/adr/0002-write-path-copy-staging-and-anti-join.md)
- [ADR 0003: bounded buffer and coalesced NOTIFY fan-out](docs/adr/0003-backpressure-and-notify-coalescing.md)
- [Database design, EXPLAIN and honest notes](docs/database.md)

## Live demo (free tier)

No hosted demo is run for this repo; the screenshots and the GIF are produced from `docker compose`. To
deploy: **Neon** does not ship TimescaleDB, so use **Timescale Cloud** (free trial) or a free VM
(Oracle Cloud Always Free, Fly.io) running `timescale/timescaledb`. 1) Create the database and set
`DATABASE_URL`. 2) Run the `migrate` image once (`node docker-entrypoint.js migrate`). 3) Deploy `gateway`
(Render / Koyeb, port 3000) and the `ingestor` as a worker. 4) Deploy `web` on Vercel with
`NEXT_PUBLIC_API_URL` pointing to the gateway, and set the gateway's `CORS_ORIGIN` to the Vercel URL.

## Roadmap

- Multi-venue ingestion and a second ingestor instance (needs the retry path of ADR 0002 under load).
- Sub-minute candles (5s) and a `(symbol, time)` friendly live head for hundreds of symbols.
- Order-book depth (`@depth`) into a second hypertable; VWAP and spread aggregates.
- Authenticated WebSocket channels and per-tenant symbol entitlements (see day 2, `tenant-forge`).
- Prometheus metrics endpoint instead of the `ingestor_status` table.

## License

MIT

## 🇹🇷 Türkçe Özet

**tickflow**, gerçek zamanlı piyasa verisi hattıdır: Python asyncio ile yazılmış bir ingestor Binance
işlemlerini (ve TCMB kurlarını) TimescaleDB'ye akıtır; hiyerarşik *continuous aggregate*'ler bunları 1dk /
1s / 1g mumlara çevirir; NestJS gateway canlı mumu WebSocket ile tarayıcıya iter. Her iki uçta da geri basınç
(backpressure) yönetilir.

- **Yazma yolu:** `COPY` + staging + anti-join ile saniyede ~66 bin satır, tekrar gelen işlemler (reconnect)
  zararsız. `ON CONFLICT`'e göre 2,2 kat hızlı (ölçüldü, ADR 0002).
- **Depolama:** hypertable, sütunlu sıkıştırma (150 MB → 12 MB, 12x), saklama (retention) politikaları.
- **Canlı dağıtım:** 100 istemci aynı grafiği izlerken veritabanına 10 sn'de yalnızca 44 okuma yapılır;
  yavaş istemci kare atlar, çok yavaşsa bağlantısı kesilir.
- **TRY dönüşümü:** TCMB USD/TRY satış kuruyla.
- **Çalıştırma:** `docker compose up -d --build`, panel `http://localhost:3001`. Simülatör modu internetsiz
  çalışır (fiyatlar sentetiktir); `TICKFLOW_SOURCE=binance` ile gerçek akış.
- **Testler:** 84 test (51 gateway + 33 ingestor), gerçek TimescaleDB ile Testcontainers.
