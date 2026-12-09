import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { KafkaOptions, Transport } from '@nestjs/microservices';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);

  const kafkaOptions: KafkaOptions = {
    transport: Transport.KAFKA,
    options: {
      client: {
        brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
      },
      consumer: {
        groupId: process.env.CONSUMER_GROUP || 'nestjs-consumer-group-microservice',
      },
    },
  };

  // Connect a microservice to enable @MessagePattern handlers
  app.connectMicroservice(kafkaOptions);

  await app.startAllMicroservices();
  await app.listen(3000);
  console.log('HTTP server listening on 3000');
}
bootstrap();
