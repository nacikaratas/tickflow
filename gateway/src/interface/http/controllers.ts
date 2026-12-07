import { Controller, Get, Inject, Query, ServiceUnavailableException } from '@nestjs/common';
import { ApiOperation, ApiQuery, ApiTags } from '@nestjs/swagger';
import { MarketService } from '../../application/market-service';
import { PushService } from '../../application/push-service';
import { MARKET, PUSH } from '../../tokens';
import { CandlesQuery, candlesQuerySchema } from './schemas';
import { ZodPipe } from './zod.pipe';

@ApiTags('tickflow')
@Controller()
export class MarketController {
  constructor(
    @Inject(MARKET) private readonly market: MarketService,
    @Inject(PUSH) private readonly push: PushService,
  ) {}

  @Get('health')
  @ApiOperation({ summary: 'Liveness + database reachability' })
  async health() {
    try {
      await this.market.ping();
    } catch {
      throw new ServiceUnavailableException({ code: 'DB_DOWN', message: 'database unreachable' });
    }
    return { status: 'ok' };
  }

  @Get('v1/symbols')
  @ApiOperation({ summary: 'Tradable symbols' })
  symbols() {
    return this.market.listSymbols();
  }

  @Get('v1/candles')
  @ApiOperation({
    summary: 'OHLCV candles from the continuous aggregates (the newest bar is real-time)',
  })
  @ApiQuery({ name: 'symbol', example: 'BTCUSDT' })
  @ApiQuery({ name: 'interval', enum: ['1m', '1h', '1d'], required: false })
  @ApiQuery({ name: 'limit', required: false, example: 300 })
  @ApiQuery({ name: 'before', required: false, description: 'unix seconds, for paging back' })
  async candles(@Query(new ZodPipe(candlesQuerySchema)) q: CandlesQuery) {
    const candles = await this.market.candles(q.symbol, q.interval, q.limit, q.before);
    return { symbol: q.symbol, interval: q.interval, candles };
  }

  @Get('v1/quotes')
  @ApiOperation({ summary: 'Last price, 24h change and TRY conversion with the latest TCMB rate' })
  quotes() {
    return this.market.quotes();
  }

  @Get('v1/stats')
  @ApiOperation({
    summary: 'Storage (chunks, compression ratio), ingestor throughput and WebSocket push counters',
  })
  async stats() {
    return { database: await this.market.stats(), push: this.push.stats };
  }
}
