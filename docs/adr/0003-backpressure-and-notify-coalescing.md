# ADR 0003: Bounded buffer with explicit overflow policy; coalesced NOTIFY fan-out

**Status:** accepted

## Context
Two places where a fast producer meets a slower consumer:

1. exchange WebSocket -> database writer (bursty input, batching output);
2. ingested batch -> browsers (every browser wants the live candle, but a database read per batch per
   client would not scale).

## Decision
**Ingest side.** A `TickBuffer` of fixed capacity sits between sources and writer, with an explicit
policy:

* `drop_oldest` (default): `put` never waits; the oldest tick is discarded and **counted**
  (`ingestor_status.dropped`, shown in the dashboard). Right for live data: memory is bounded and the
  system stays current.
* `block`: `put` waits for room. For a WebSocket source this stops reading the socket, TCP flow control
  pushes back on the exchange, nothing is lost but latency grows.

The writer flushes when `batch_max` ticks are ready *or* `flush_interval` elapsed, retries a failed
batch with backoff, and counts it as dropped only after the retries are exhausted. On `SIGTERM` it
drains the buffer before exiting.

**Gateway side.** The ingestor `NOTIFY`s once per committed batch with `{symbol: {last price, count}}`
(far below the 8000-byte payload limit). The gateway:

1. only marks symbols *dirty* on a signal (O(1), no I/O);
2. every `PUSH_INTERVAL_MS` (250) flushes: **one** `candles` read per watched `(symbol, interval)` however
   many clients watch it;
3. checks each client's socket `bufferedAmount`: above `WS_SKIP_ABOVE_BYTES` the frame is skipped
   (latest-wins conflation, the next frame has the newer state), above `WS_CLOSE_ABOVE_BYTES` the client
   is disconnected with close code 1013.

Measured: 100 clients on one stream for 10 s cost 523 ingest batches -> 44 flushes -> **44 database
reads** -> 4,203 delivered frames (`docs/screenshots/07-websocket-fanout.png`).

## Consequences
* (+) Load on the database is independent of the number of viewers; a stuck browser cannot grow server
  memory; every loss is a counter someone can alert on.
* (-) Live candles lag up to one push interval (250 ms) behind the database.
* (-) `LISTEN/NOTIFY` is not durable: a gateway restart misses signals. That is acceptable because the
  frames carry *state* (the current candle), not events; the next batch repairs everything.
