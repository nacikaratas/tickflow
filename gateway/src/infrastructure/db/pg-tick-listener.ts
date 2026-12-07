import { Logger } from '@nestjs/common';
import { Client } from 'pg';
import { BatchSummary, TickSource } from '../../application/ports';

const CHANNEL = 'tick_batch';
const RECONNECT_BASE_MS = 500;
const RECONNECT_MAX_MS = 15_000;

/** LISTEN on the channel the ingestor NOTIFYs after each committed batch. Reconnects on failure. */
export class PgTickListener implements TickSource {
  private readonly log = new Logger('PgTickListener');
  private handlers: ((summary: BatchSummary) => void)[] = [];
  private client: Client | null = null;
  private stopped = false;
  private retryTimer: NodeJS.Timeout | null = null;
  private attempt = 0;

  constructor(private readonly databaseUrl: string) {}

  onBatch(handler: (summary: BatchSummary) => void): void {
    this.handlers.push(handler);
  }

  async start(): Promise<void> {
    this.stopped = false;
    await this.connect();
  }

  async stop(): Promise<void> {
    this.stopped = true;
    if (this.retryTimer) clearTimeout(this.retryTimer);
    const client = this.client;
    this.client = null;
    await client?.end().catch(() => undefined);
  }

  private async connect(): Promise<void> {
    const client = new Client({ connectionString: this.databaseUrl });
    client.on('notification', (msg) => {
      if (msg.channel !== CHANNEL || !msg.payload) return;
      try {
        const summary = JSON.parse(msg.payload) as BatchSummary;
        for (const h of this.handlers) h(summary);
      } catch (error) {
        this.log.warn(`ignoring malformed notification: ${String(error)}`);
      }
    });
    client.on('error', (error) => {
      this.log.warn(`listener connection error: ${error.message}`);
      void this.reconnect(client);
    });
    client.on('end', () => void this.reconnect(client));
    try {
      await client.connect();
      await client.query(`LISTEN ${CHANNEL}`);
      this.client = client;
      this.attempt = 0;
      this.log.log(`listening on "${CHANNEL}"`);
    } catch (error) {
      await client.end().catch(() => undefined);
      if (this.stopped) return;
      this.log.warn(`listener connect failed: ${String(error)}`);
      this.scheduleRetry();
    }
  }

  private async reconnect(failed: Client): Promise<void> {
    if (this.stopped || this.client !== failed) return;
    this.client = null;
    await failed.end().catch(() => undefined);
    this.scheduleRetry();
  }

  private scheduleRetry(): void {
    if (this.stopped || this.retryTimer) return;
    this.attempt += 1;
    const delay = Math.min(RECONNECT_BASE_MS * 2 ** this.attempt, RECONNECT_MAX_MS);
    this.log.warn(`reconnecting in ${delay} ms`);
    this.retryTimer = setTimeout(() => {
      this.retryTimer = null;
      void this.connect().catch(() => undefined);
    }, delay);
  }
}
