import { z } from 'zod';
import { INTERVALS } from '../../domain/candle';

export const candlesQuerySchema = z.object({
  symbol: z
    .string()
    .transform((s) => s.toUpperCase())
    .pipe(z.string().regex(/^[A-Z0-9]{5,12}$/, 'malformed symbol')),
  interval: z.enum(INTERVALS).default('1m'),
  limit: z.coerce.number().int().min(1).max(1500).default(300),
  /** Unix seconds: only bars strictly before this bucket (for paging back in time). */
  before: z.coerce.number().int().min(0).optional(),
});
export type CandlesQuery = z.infer<typeof candlesQuerySchema>;
