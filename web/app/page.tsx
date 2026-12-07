'use client';

import { useEffect, useMemo, useRef, useState } from 'react';
import type { IChartApi, ISeriesApi, UTCTimestamp } from 'lightweight-charts';
import {
  bytes, Candle, fmt, get, INTERVALS, Interval, priceDigits, Quote, QuotesView, Stats, SymbolInfo, WS_URL,
} from '../lib/api';

type Conn = 'connecting' | 'live' | 'down';

function useMarketSocket(
  symbol: string,
  interval: Interval,
  onCandle: (symbol: string, interval: Interval, c: Candle) => void,
  onPrices: (p: Record<string, { price: number; ts: number }>) => void,
): Conn {
  const [conn, setConn] = useState<Conn>('connecting');
  const handlers = useRef({ onCandle, onPrices });
  handlers.current = { onCandle, onPrices };
  const sub = useRef({ symbol, interval });
  const wsRef = useRef<WebSocket | null>(null);

  useEffect(() => {
    let closed = false;
    let retry: ReturnType<typeof setTimeout>;
    let attempt = 0;
    const connect = () => {
      const ws = new WebSocket(WS_URL);
      wsRef.current = ws;
      ws.onopen = () => {
        attempt = 0;
        setConn('live');
        ws.send(JSON.stringify({ event: 'subscribe', data: { channel: 'quotes' } }));
        ws.send(JSON.stringify({ event: 'subscribe', data: { channel: 'candles', ...sub.current } }));
      };
      ws.onmessage = (m) => {
        const frame = JSON.parse(m.data as string) as { event: string; data: any };
        if (frame.event === 'candle') handlers.current.onCandle(frame.data.symbol, frame.data.interval, frame.data.candle);
        else if (frame.event === 'quotes') handlers.current.onPrices(frame.data.prices);
      };
      ws.onclose = () => {
        if (closed) return;
        setConn('down');
        retry = setTimeout(connect, Math.min(500 * 2 ** attempt++, 10_000));
      };
    };
    connect();
    return () => { closed = true; clearTimeout(retry); wsRef.current?.close(); };
  }, []);

  // switch the candle subscription when the user picks another symbol / interval
  useEffect(() => {
    const prev = sub.current;
    sub.current = { symbol, interval };
    const ws = wsRef.current;
    if (ws?.readyState === WebSocket.OPEN && (prev.symbol !== symbol || prev.interval !== interval)) {
      ws.send(JSON.stringify({ event: 'unsubscribe', data: { channel: 'candles', ...prev } }));
      ws.send(JSON.stringify({ event: 'subscribe', data: { channel: 'candles', ...sub.current } }));
    }
  }, [symbol, interval]);

  return conn;
}

function CandleChart({ symbol, interval, live }: { symbol: string; interval: Interval; live: Candle | null }) {
  const host = useRef<HTMLDivElement>(null);
  const chart = useRef<IChartApi | null>(null);
  const candles = useRef<ISeriesApi<'Candlestick'> | null>(null);
  const volume = useRef<ISeriesApi<'Histogram'> | null>(null);
  const [last, setLast] = useState<Candle | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let disposed = false;
    (async () => {
      const lw = await import('lightweight-charts');
      if (disposed || !host.current) return;
      const c = lw.createChart(host.current, {
        autoSize: true,
        layout: { background: { type: lw.ColorType.Solid, color: '#131920' }, textColor: '#8b949e' },
        grid: { vertLines: { color: '#1b232c' }, horzLines: { color: '#1b232c' } },
        rightPriceScale: { borderColor: '#26303b' },
        timeScale: { borderColor: '#26303b', timeVisible: true, secondsVisible: false },
        crosshair: { mode: lw.CrosshairMode.Normal },
      });
      candles.current = c.addSeries(lw.CandlestickSeries, {
        upColor: '#26a69a', downColor: '#ef5350', borderVisible: false,
        wickUpColor: '#26a69a', wickDownColor: '#ef5350',
      });
      volume.current = c.addSeries(lw.HistogramSeries, { priceFormat: { type: 'volume' }, priceScaleId: 'vol' });
      c.priceScale('vol').applyOptions({ scaleMargins: { top: 0.82, bottom: 0 } });
      chart.current = c;
    })();
    return () => { disposed = true; chart.current?.remove(); chart.current = null; };
  }, []);

  useEffect(() => {
    let cancelled = false;
    setError(null);
    const load = async () => {
      for (let i = 0; i < 50 && !candles.current; i++) await new Promise((r) => setTimeout(r, 40));
      try {
        const res = await get<{ candles: Candle[] }>(`/v1/candles?symbol=${symbol}&interval=${interval}&limit=300`);
        if (cancelled || !candles.current || !volume.current) return;
        candles.current.setData(res.candles.map((c) => ({ ...c, time: c.time as UTCTimestamp })));
        volume.current.setData(res.candles.map((c) => ({
          time: c.time as UTCTimestamp, value: c.volume,
          color: c.close >= c.open ? '#26a69a66' : '#ef535066',
        })));
        setLast(res.candles[res.candles.length - 1] ?? null);
        chart.current?.timeScale().fitContent();
      } catch (e) {
        if (!cancelled) setError(String(e));
      }
    };
    void load();
    return () => { cancelled = true; };
  }, [symbol, interval]);

  useEffect(() => {
    if (!live || !candles.current || !volume.current) return;
    candles.current.update({ ...live, time: live.time as UTCTimestamp });
    volume.current.update({
      time: live.time as UTCTimestamp, value: live.volume,
      color: live.close >= live.open ? '#26a69a66' : '#ef535066',
    });
    setLast(live);
  }, [live]);

  const d = priceDigits(last?.close ?? 100);
  return (
    <>
      {error && <div className="banner">Could not load candles: {error}</div>}
      <div className="ohlc" aria-label="latest candle">
        {last ? `O ${fmt(last.open, d)}  H ${fmt(last.high, d)}  L ${fmt(last.low, d)}  C ${fmt(last.close, d)}  ·  vol ${fmt(last.volume, 3)}  ·  ${last.trades} trades` : ' '}
      </div>
      <div id="chart" ref={host} />
    </>
  );
}

function TickerCard({ q, price, on, onClick }: { q: Quote | undefined; price: number | undefined; on: boolean; onClick: () => void }) {
  const prev = useRef<number | undefined>(undefined);
  const [flash, setFlash] = useState('');
  useEffect(() => {
    if (price !== undefined && prev.current !== undefined && price !== prev.current) {
      setFlash(price > prev.current ? 'flash-up' : 'flash-dn');
      const t = setTimeout(() => setFlash(''), 450);
      prev.current = price;
      return () => clearTimeout(t);
    }
    prev.current = price;
  }, [price]);
  const shown = price ?? q?.price;
  const d = priceDigits(shown ?? 100);
  const rate = q && q.priceTry !== null && shown !== undefined ? (q.priceTry / q.price) * shown : null;
  return (
    <button className={`ticker ${on ? 'on' : ''}`} onClick={onClick} aria-pressed={on}>
      <div className="sym">
        <span>{q?.symbol ?? '…'}</span>
        {q && <span className={q.change24hPct >= 0 ? 'up' : 'dn'}>{q.change24hPct >= 0 ? '+' : ''}{fmt(q.change24hPct)}%</span>}
      </div>
      <div className={`px ${flash}`}>{shown !== undefined ? fmt(shown, d) : '-'}</div>
      <div className="try">{rate !== null ? `₺ ${fmt(rate, 2)}` : 'TRY rate n/a'}</div>
    </button>
  );
}

export default function Home() {
  const [symbols, setSymbols] = useState<SymbolInfo[]>([]);
  const [symbol, setSymbol] = useState('BTCUSDT');
  const [interval, setIntervalValue] = useState<Interval>('1m');
  const [quotes, setQuotes] = useState<QuotesView | null>(null);
  const [prices, setPrices] = useState<Record<string, number>>({});
  const [live, setLive] = useState<Candle | null>(null);
  const [stats, setStats] = useState<Stats | null>(null);

  const conn = useMarketSocket(
    symbol,
    interval,
    (s, i, c) => { if (s === symbol && i === interval) setLive(c); },
    (p) => setPrices((old) => ({ ...old, ...Object.fromEntries(Object.entries(p).map(([k, v]) => [k, v.price])) })),
  );

  useEffect(() => { void get<SymbolInfo[]>('/v1/symbols').then(setSymbols).catch(() => undefined); }, []);
  useEffect(() => {
    const load = () => {
      void get<QuotesView>('/v1/quotes').then(setQuotes).catch(() => undefined);
      void get<Stats>('/v1/stats').then(setStats).catch(() => undefined);
    };
    load();
    const t = setInterval(load, 4000);
    return () => clearInterval(t);
  }, []);
  useEffect(() => setLive(null), [symbol, interval]);

  const bySymbol = useMemo(() => new Map(quotes?.quotes.map((q) => [q.symbol, q])), [quotes]);
  const db = stats?.database;
  const ratio = db && db.tickBytesBeforeCompression && db.tickBytesAfterCompression
    ? db.tickBytesBeforeCompression / db.tickBytesAfterCompression : null;
  const ing = db?.ingestors[0];

  return (
    <main>
      <header>
        <h1>tickflow</h1>
        <span className="sub">real-time market data on TimescaleDB</span>
        <span className={`pill ${conn === 'live' ? 'live' : conn === 'down' ? 'down' : 'wait'}`}>
          <span className="dot" />{conn === 'live' ? 'live' : conn === 'down' ? 'reconnecting' : 'connecting'}
        </span>
        {quotes?.usdTry && <span className="pill">USD/TRY {fmt(quotes.usdTry, 4)} · TCMB {quotes.fxDate}</span>}
        {ing && <span className="pill">{ing.source} · {fmt(ing.ticksPerSec, 0)} ticks/s</span>}
      </header>

      <div className="tickers">
        {(symbols.length ? symbols.map((s) => s.symbol) : ['BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'BNBUSDT', 'XRPUSDT']).map((s) => (
          <TickerCard key={s} q={bySymbol.get(s)} price={prices[s]} on={s === symbol} onClick={() => setSymbol(s)} />
        ))}
      </div>

      <div className="layout">
        <section>
          <div className="toolbar">
            <span className="title">{symbol}</span>
            <span className="muted">candles from continuous aggregates · newest bar is real-time</span>
            <div className="seg" role="group" aria-label="interval">
              {INTERVALS.map((i) => (
                <button key={i} className={i === interval ? 'on' : ''} onClick={() => setIntervalValue(i)}>{i}</button>
              ))}
            </div>
          </div>
          <CandleChart symbol={symbol} interval={interval} live={live} />
        </section>

        <div className="side">
          <section>
            <h2>Storage (ticks hypertable)</h2>
            <div className="kv">
              <span>chunks</span><span>{db?.tickChunks ?? '-'}</span>
              <span>compressed chunks</span><span>{db?.compressedChunks ?? '-'}</span>
              <span>before compression</span><span>{bytes(db?.tickBytesBeforeCompression ?? null)}</span>
              <span>after compression</span><span>{bytes(db?.tickBytesAfterCompression ?? null)}</span>
              <span>compression ratio</span><span className="up">{ratio ? `${ratio.toFixed(1)}×` : '-'}</span>
              <span>total on disk</span><span>{bytes(db?.tickTableBytes ?? null)}</span>
            </div>
            {ratio && <div className="bar small" style={{ width: `${Math.max(100 / ratio, 3)}%` }} title="compressed size relative to raw" />}
          </section>
          <section>
            <h2>Ingestor</h2>
            <div className="kv">
              <span>source</span><span>{ing?.source ?? '-'}</span>
              <span>throughput</span><span>{ing ? `${fmt(ing.ticksPerSec, 0)} ticks/s` : '-'}</span>
              <span>written</span><span>{ing ? ing.written.toLocaleString('en') : '-'}</span>
              <span>duplicates skipped</span><span>{ing ? ing.duplicates.toLocaleString('en') : '-'}</span>
              <span>dropped (backpressure)</span><span className={ing && ing.dropped > 0 ? 'dn' : ''}>{ing ? ing.dropped.toLocaleString('en') : '-'}</span>
              <span>queue depth</span><span>{ing?.queueDepth ?? '-'}</span>
            </div>
          </section>
          <section>
            <h2>WebSocket fan-out</h2>
            <div className="kv">
              <span>ingest batches seen</span><span>{stats?.push.batchesSeen.toLocaleString('en') ?? '-'}</span>
              <span>coalesced flushes</span><span>{stats?.push.flushes.toLocaleString('en') ?? '-'}</span>
              <span>candle reads</span><span>{stats?.push.candleQueries.toLocaleString('en') ?? '-'}</span>
              <span>frames sent</span><span>{stats?.push.framesSent.toLocaleString('en') ?? '-'}</span>
              <span>frames skipped (slow client)</span><span>{stats?.push.framesSkipped ?? '-'}</span>
            </div>
          </section>
        </div>
      </div>
    </main>
  );
}
