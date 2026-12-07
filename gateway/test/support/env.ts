import 'reflect-metadata';
import { PostgreSqlContainer, StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { Kysely } from 'kysely';
import { Pool } from 'pg';
import { Services, buildServices } from '../../src/composition';
import { AppConfig, loadConfig } from '../../src/config';
import { createDatabase, createPool } from '../../src/infrastructure/db/database';
import { migrateUp } from '../../src/infrastructure/db/migrate';
import { Database } from '../../src/infrastructure/db/schema';

// The Ryuk reaper sidecar cannot publish its port on some Docker Desktop setups. Containers are
// stopped explicitly in `stop()`, so the reaper is optional.
process.env.TESTCONTAINERS_RYUK_DISABLED ??= 'true';

export const TIMESCALE_IMAGE = 'timescale/timescaledb:latest-pg16';

export interface TestDb extends Services {
  container: StartedPostgreSqlContainer;
  url: string;
  pool: Pool;
  db: Kysely<Database>;
  config: AppConfig;
  stop(): Promise<void>;
}

/** Real TimescaleDB in Docker; schema built from the project's own SQL migrations. */
export async function startTestDb(env: Record<string, string> = {}): Promise<TestDb> {
  const container = await new PostgreSqlContainer(TIMESCALE_IMAGE).start();
  const url = container.getConnectionUri();
  await migrateUp(url);
  const config = loadConfig({ DATABASE_URL: url, PORT: '0', ...env });
  const pool = createPool(url, 10);
  const db = createDatabase(pool);
  return {
    ...buildServices(db, config),
    container,
    url,
    pool,
    db,
    config,
    async stop() {
      await db.destroy();
      await container.stop();
    },
  };
}

/** Deterministic PRNG (mulberry32) so randomized tests are reproducible. */
export function seededRandom(seed: number): () => number {
  let a = seed;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export interface TickRow {
  time: Date;
  symbol: string;
  tradeId: number;
  price: number;
  quantity: number;
}

/** Multi-row INSERT of ticks (unique microsecond-free timestamps are the caller's job). */
export async function insertTicks(pool: Pool, ticks: TickRow[]): Promise<void> {
  const chunk = 2000;
  for (let i = 0; i < ticks.length; i += chunk) {
    const part = ticks.slice(i, i + chunk);
    await pool.query(
      `INSERT INTO ticks (time, symbol, trade_id, price, quantity, is_buyer_maker)
       SELECT * FROM unnest($1::timestamptz[], $2::text[], $3::bigint[], $4::float8[], $5::float8[], $6::bool[])`,
      [
        part.map((t) => t.time),
        part.map((t) => t.symbol),
        part.map((t) => t.tradeId),
        part.map((t) => t.price),
        part.map((t) => t.quantity),
        part.map(() => false),
      ],
    );
  }
}
