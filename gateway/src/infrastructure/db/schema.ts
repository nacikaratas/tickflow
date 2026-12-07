// Kysely is used for the connection and typing of plain tables; the time-series queries are written
// as SQL on purpose (first/last/time_bucket are the point of this project).
export interface Database {
  symbols: { symbol: string; base_asset: string; quote_asset: string; enabled: boolean };
  fx_rates: { rate_date: Date; currency: string; unit: number; forex_selling: string | null };
}
