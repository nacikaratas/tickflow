import fs from 'node:fs';
import path from 'node:path';
import { runner } from 'node-pg-migrate';

/** `../migrations` in the repo, `./migrations` in the Docker image. */
function migrationsDir(): string {
  const candidates = [
    process.env.MIGRATIONS_DIR,
    path.resolve(__dirname, '../../../migrations'),
    path.resolve(__dirname, '../../../../migrations'),
  ].filter((p): p is string => Boolean(p));
  const found = candidates.find((p) => fs.existsSync(p));
  if (!found) throw new Error(`migrations directory not found, tried: ${candidates.join(', ')}`);
  return found;
}

/** Applies all pending SQL migrations (each file inside one transaction). */
export async function migrateUp(databaseUrl: string, log: (msg: string) => void = () => undefined) {
  return runner({
    databaseUrl,
    dir: migrationsDir(),
    direction: 'up',
    migrationsTable: 'pgmigrations',
    log,
    logger: { debug: () => undefined, info: log, warn: log, error: log },
  });
}
