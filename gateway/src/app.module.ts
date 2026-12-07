import { DynamicModule, Module } from '@nestjs/common';
import { Kysely } from 'kysely';
import { Services, buildServices } from './composition';
import { AppConfig } from './config';
import { Database } from './infrastructure/db/schema';
import { MarketController } from './interface/http/controllers';
import { MarketGateway } from './interface/ws/market.gateway';
import { MARKET, PUSH, REGISTRY, TICK_SOURCE } from './tokens';

export interface AppOptions {
  config: AppConfig;
  db: Kysely<Database>;
  services?: Services;
}

@Module({})
export class AppModule {
  static register(options: AppOptions): DynamicModule {
    const services = options.services ?? buildServices(options.db, options.config);
    return {
      module: AppModule,
      controllers: [MarketController],
      providers: [
        MarketGateway,
        { provide: MARKET, useValue: services.market },
        { provide: PUSH, useValue: services.push },
        { provide: REGISTRY, useValue: services.registry },
        { provide: TICK_SOURCE, useValue: services.ticks },
      ],
    };
  }
}
