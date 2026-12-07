import 'reflect-metadata';
import { Logger } from '@nestjs/common';
import { buildServices } from './composition';
import { loadConfig } from './config';
import { createApp } from './create-app';
import { createDatabase, createPool } from './infrastructure/db/database';

async function bootstrap(): Promise<void> {
  const config = loadConfig();
  const logger = new Logger('tickflow');
  const pool = createPool(config.DATABASE_URL, config.DB_POOL_SIZE);
  const db = createDatabase(pool);
  const app = await createApp({ config, db, services: buildServices(db, config) });
  app.enableShutdownHooks();
  await app.listen(config.PORT, '0.0.0.0');
  logger.log(`gateway on :${config.PORT} (REST /v1/*, Swagger /docs, WebSocket /ws)`);
}

bootstrap().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
