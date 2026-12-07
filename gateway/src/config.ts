import { z } from 'zod';

const schema = z.object({
  DATABASE_URL: z.string().url(),
  PORT: z.coerce.number().int().min(0).max(65535).default(3000),
  CORS_ORIGIN: z.string().default('http://localhost:3001'),
  DB_POOL_SIZE: z.coerce.number().int().min(1).max(100).default(10),
  /** How often dirty symbols are pushed to subscribers. Many ticks inside one window become one frame. */
  PUSH_INTERVAL_MS: z.coerce.number().int().min(10).max(5_000).default(250),
  /** A client whose socket buffer is above this skips frames (conflation: latest wins). */
  WS_SKIP_ABOVE_BYTES: z.coerce
    .number()
    .int()
    .min(1)
    .default(256 * 1024),
  /** A client whose socket buffer is above this is disconnected. */
  WS_CLOSE_ABOVE_BYTES: z.coerce
    .number()
    .int()
    .min(1)
    .default(4 * 1024 * 1024),
  WS_MAX_SUBSCRIPTIONS: z.coerce.number().int().min(1).max(200).default(20),
  /** Symbol list is cached this long so validating a request does not hit the database. */
  SYMBOL_CACHE_MS: z.coerce.number().int().min(0).default(30_000),
});

export type AppConfig = z.infer<typeof schema>;

/** Validates the environment once at start-up so the app fails fast on bad configuration. */
export function loadConfig(env: NodeJS.ProcessEnv = process.env): AppConfig {
  const parsed = schema.safeParse(env);
  if (!parsed.success) {
    const problems = parsed.error.issues.map((i) => `${i.path.join('.')}: ${i.message}`).join('; ');
    throw new Error(`Invalid configuration: ${problems}`);
  }
  return parsed.data;
}
