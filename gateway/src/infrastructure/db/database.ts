import { Kysely, PostgresDialect } from 'kysely';
import { Pool, types } from 'pg';
import { Database } from './schema';

// int8 (20) -> number: tick counts and byte sizes stay far below 2^53.
types.setTypeParser(20, (value) => Number(value));
// float8 is already parsed as number by pg; numeric (1700) stays a string on purpose (rates).

export function createPool(databaseUrl: string, poolSize = 10): Pool {
  return new Pool({ connectionString: databaseUrl, max: poolSize });
}

export function createDatabase(pool: Pool): Kysely<Database> {
  return new Kysely<Database>({ dialect: new PostgresDialect({ pool }) });
}
