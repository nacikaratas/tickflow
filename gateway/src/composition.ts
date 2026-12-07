import { Kysely } from 'kysely';
import { MarketService } from './application/market-service';
import { MarketRepository, TickSource } from './application/ports';
import { PushService } from './application/push-service';
import { AppConfig } from './config';
import { SubscriptionRegistry } from './domain/subscriptions';
import { PgMarketRepository } from './infrastructure/db/pg-market-repository';
import { PgTickListener } from './infrastructure/db/pg-tick-listener';
import { Database } from './infrastructure/db/schema';

export interface Services {
  repository: MarketRepository;
  market: MarketService;
  registry: SubscriptionRegistry;
  push: PushService;
  ticks: TickSource;
}

/** The composition root: the only place where ports are wired to their adapters. */
export function buildServices(
  db: Kysely<Database>,
  config: AppConfig,
  overrides: { ticks?: TickSource; repository?: MarketRepository } = {},
): Services {
  const repository = overrides.repository ?? new PgMarketRepository(db);
  const market = new MarketService(repository, { now: () => Date.now() }, config.SYMBOL_CACHE_MS);
  const registry = new SubscriptionRegistry(config.WS_MAX_SUBSCRIPTIONS);
  const push = new PushService(registry, repository, {
    intervalMs: config.PUSH_INTERVAL_MS,
    skipAboveBytes: config.WS_SKIP_ABOVE_BYTES,
    closeAboveBytes: config.WS_CLOSE_ABOVE_BYTES,
  });
  const ticks = overrides.ticks ?? new PgTickListener(config.DATABASE_URL);
  return { repository, market, registry, push, ticks };
}
