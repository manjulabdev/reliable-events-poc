import { Inject, Module, type OnApplicationShutdown } from '@nestjs/common';
import { ApiController } from './api.controller';
import { createServices, SERVICES, type ServiceOptions, type Services } from './services';

/** The app module, with services built from `options` (tests and the load test pass their own). */
export function createAppModule(options: ServiceOptions = {}) {
  @Module({
    controllers: [ApiController],
    providers: [{ provide: SERVICES, useFactory: () => createServices(options) }],
  })
  class AppModule implements OnApplicationShutdown {
    constructor(@Inject(SERVICES) readonly services: Services) {}

    async onApplicationShutdown(): Promise<void> {
      await this.services.close();
    }
  }
  return AppModule;
}
