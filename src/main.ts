import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

import { KafkaOptions, Transport } from '@nestjs/microservices';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);

  const mode = process.env.APP_MODE || 'api';

  if (mode === 'api') {
    // API mode: HTTP server + Kafka producer
    await app.listen(3000);
    console.log('API running on http://localhost:3000');
    return;
  }

  if (mode === 'worker') {
    // Worker mode: Kafka consumer only
    const kafkaOptions: KafkaOptions = {
      transport: Transport.KAFKA,
      options: {
        client: {
          clientId: `consumer-${process.env.CONSUMER_GROUP}`,
          brokers: ['localhost:9092'],
        },
        consumer: {
          groupId: process.env.CONSUMER_GROUP || 'group-1',
        },
      },
    };

    app.connectMicroservice(kafkaOptions);

    await app.startAllMicroservices();

    console.log(`Kafka worker started: ${process.env.CONSUMER_GROUP}`);
  }
}

bootstrap();
