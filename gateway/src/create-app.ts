import { INestApplication } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { WsAdapter } from '@nestjs/platform-ws';
import { DocumentBuilder, SwaggerModule } from '@nestjs/swagger';
import { AppModule, AppOptions } from './app.module';
import { AllExceptionsFilter } from './interface/http/exception.filter';

export async function createApp(
  options: AppOptions & { logger?: false },
): Promise<INestApplication> {
  const app = await NestFactory.create(AppModule.register(options), {
    logger: options.logger ?? ['log', 'warn', 'error'],
  });
  app.useWebSocketAdapter(new WsAdapter(app));
  app.useGlobalFilters(new AllExceptionsFilter());
  app.enableCors({ origin: options.config.CORS_ORIGIN.split(',') });
  const document = SwaggerModule.createDocument(
    app,
    new DocumentBuilder()
      .setTitle('tickflow')
      .setDescription(
        'Market-data gateway over TimescaleDB. REST: candles from hierarchical continuous ' +
          'aggregates, quotes with TCMB TRY conversion, storage stats. WebSocket /ws: ' +
          '{"event":"subscribe","data":{"channel":"candles","symbol":"BTCUSDT","interval":"1m"}} ' +
          'or {"channel":"quotes"}; the server pushes {"event":"candle"|"quotes","data":...}.',
      )
      .setVersion('1.0.0')
      .build(),
  );
  SwaggerModule.setup('docs', app, document);
  return app;
}
