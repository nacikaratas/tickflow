import { MarketService } from '../../src/application/market-service';
import { MarketRepository } from '../../src/application/ports';
import { loadConfig } from '../../src/config';
import { DomainError } from '../../src/domain/errors';

describe('config', () => {
  it('applies defaults and coerces numbers', () => {
    const c = loadConfig({ DATABASE_URL: 'postgres://u:p@h/db', PUSH_INTERVAL_MS: '100' });
    expect(c.PUSH_INTERVAL_MS).toBe(100);
    expect(c.WS_SKIP_ABOVE_BYTES).toBeLessThan(c.WS_CLOSE_ABOVE_BYTES);
  });

  it('fails fast with every problem listed', () => {
    expect(() => loadConfig({ DATABASE_URL: 'nope', PUSH_INTERVAL_MS: '1' })).toThrow(
      /DATABASE_URL.*PUSH_INTERVAL_MS/,
    );
  });
});

describe('MarketService', () => {
  const build = (now: { v: number }) => {
    let listCalls = 0;
    const repo = {
      listSymbols: async () => {
        listCalls += 1;
        return [{ symbol: 'BTCUSDT', baseAsset: 'BTC', quoteAsset: 'USDT' }];
      },
      candles: async () => [],
    } as unknown as MarketRepository;
    return { service: new MarketService(repo, { now: () => now.v }, 1000), calls: () => listCalls };
  };

  it('caches the symbol list for the configured time', async () => {
    const now = { v: 0 };
    const { service, calls } = build(now);
    await service.assertSymbol('BTCUSDT');
    await service.assertSymbol('BTCUSDT');
    expect(calls()).toBe(1);
    now.v = 5000;
    await service.assertSymbol('BTCUSDT');
    expect(calls()).toBe(2);
  });

  it('rejects malformed and unknown symbols with distinct codes', async () => {
    const { service } = build({ v: 0 });
    await expect(service.candles('btc', '1m', 10)).rejects.toMatchObject({ code: 'VALIDATION' });
    await expect(service.candles('DOGEUSDT', '1m', 10)).rejects.toMatchObject({
      code: 'NOT_FOUND',
    });
    await expect(service.candles('BTCUSDT', '1m', 10)).resolves.toEqual([]);
    expect(new DomainError('VALIDATION', 'x')).toBeInstanceOf(Error);
  });
});
