import { randomUUID } from 'node:crypto';
import { Inject, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
  OnGatewayConnection,
  OnGatewayDisconnect,
  SubscribeMessage,
  WebSocketGateway,
} from '@nestjs/websockets';
import { WebSocket } from 'ws';
import { z } from 'zod';
import { MarketService } from '../../application/market-service';
import { ClientConnection, TickSource } from '../../application/ports';
import { PushService } from '../../application/push-service';
import { INTERVALS } from '../../domain/candle';
import { DomainError } from '../../domain/errors';
import { SubscriptionRegistry } from '../../domain/subscriptions';
import { MARKET, PUSH, REGISTRY, TICK_SOURCE } from '../../tokens';

const subscribeSchema = z.discriminatedUnion('channel', [
  z.object({
    channel: z.literal('candles'),
    symbol: z.string().transform((s) => s.toUpperCase()),
    interval: z.enum(INTERVALS),
  }),
  z.object({ channel: z.literal('quotes') }),
]);

type Reply = { event: string; data: unknown };
const error = (code: string, message: string): Reply => ({
  event: 'error',
  data: { code, message },
});

class SocketClient implements ClientConnection {
  readonly id = randomUUID();
  constructor(private readonly socket: WebSocket) {}
  send(message: string): void {
    if (this.socket.readyState === WebSocket.OPEN) this.socket.send(message);
  }
  bufferedBytes(): number {
    return this.socket.bufferedAmount;
  }
  close(reason: string): void {
    this.socket.close(1013, reason.slice(0, 120)); // 1013 = try again later
  }
}

/** The WebSocket edge: parses commands, owns the connection lifecycle, delegates everything else. */
@WebSocketGateway({ path: '/ws' })
export class MarketGateway
  implements OnGatewayConnection, OnGatewayDisconnect, OnModuleInit, OnModuleDestroy
{
  private readonly log = new Logger('MarketGateway');
  private readonly clients = new WeakMap<WebSocket, SocketClient>();

  constructor(
    @Inject(MARKET) private readonly market: MarketService,
    @Inject(PUSH) private readonly push: PushService,
    @Inject(REGISTRY) private readonly registry: SubscriptionRegistry,
    @Inject(TICK_SOURCE) private readonly ticks: TickSource,
  ) {}

  async onModuleInit(): Promise<void> {
    this.ticks.onBatch((summary) => this.push.onBatch(summary));
    await this.ticks.start();
    this.push.start();
  }

  async onModuleDestroy(): Promise<void> {
    this.push.stop();
    await this.ticks.stop();
  }

  handleConnection(socket: WebSocket): void {
    const client = new SocketClient(socket);
    this.clients.set(socket, client);
    this.push.addClient(client);
  }

  handleDisconnect(socket: WebSocket): void {
    const client = this.clients.get(socket);
    if (client) this.push.removeClient(client.id);
  }

  @SubscribeMessage('subscribe')
  async subscribe(
    @MessageBody() body: unknown,
    @ConnectedSocket() socket: WebSocket,
  ): Promise<Reply> {
    return this.change(body, socket, true);
  }

  @SubscribeMessage('unsubscribe')
  async unsubscribe(
    @MessageBody() body: unknown,
    @ConnectedSocket() socket: WebSocket,
  ): Promise<Reply> {
    return this.change(body, socket, false);
  }

  private async change(body: unknown, socket: WebSocket, on: boolean): Promise<Reply> {
    const client = this.clients.get(socket);
    if (!client) return error('NO_CLIENT', 'connection not registered');
    const parsed = subscribeSchema.safeParse(body);
    if (!parsed.success) {
      return error('VALIDATION', parsed.error.issues.map((i) => i.message).join('; '));
    }
    const cmd = parsed.data;
    try {
      if (cmd.channel === 'quotes') {
        if (on) this.registry.subscribeQuotes(client.id);
        else this.registry.unsubscribeQuotes(client.id);
      } else if (on) {
        await this.market.assertSymbol(cmd.symbol);
        this.registry.subscribeCandles(client.id, cmd.symbol, cmd.interval);
      } else {
        this.registry.unsubscribeCandles(client.id, cmd.symbol, cmd.interval);
      }
    } catch (e) {
      if (e instanceof DomainError) return error(e.code, e.message);
      this.log.error(e);
      return error('INTERNAL', 'internal error');
    }
    return { event: on ? 'subscribed' : 'unsubscribed', data: cmd };
  }
}
