import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { createAppModule } from './app.module';
import { config } from './config';

async function bootstrap() {
  const app = await NestFactory.create(createAppModule());
  app.enableShutdownHooks();
  await app.listen(config.port);
  const backing = [config.redisUrl ? 'Redis' : 'in-memory queue', config.mongoUrl ? 'MongoDB' : 'in-memory store'].join(', ');
  console.log(`reliable-events-poc listening on http://localhost:${config.port} (${backing})`);
}

void bootstrap();
