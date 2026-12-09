import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';
import { AppController } from './app.controller';
import { KafkaService } from './kafka.service';
import { MessageStoreService } from './message-store.service';
import { KafkaRetryService } from './kafka-retry.service';

@Module({
  imports: [
    ClientsModule.register([
      {
        name: 'KAFKA_SERVICE',
        transport: Transport.KAFKA,
        options: {
          client: {
            // NOTE: this hostname resolves inside docker-compose network (see docker-compose).
            brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
          },
          consumer: {
            // groupId must be unique per consumer group
            groupId: process.env.CONSUMER_GROUP || 'nestjs-consumer-group',
          },
        },
      },
    ]),
  ],
  controllers: [AppController],
  providers: [
    {
      provide: 'ClientKafka',
      useFactory: (clientKafka) => clientKafka,
      inject: ['KAFKA_SERVICE'],
    },
    {
      provide: KafkaService,
      useFactory: (clientKafka) => new KafkaService(clientKafka),
      inject: ['KAFKA_SERVICE'],
    },
    MessageStoreService,
    KafkaRetryService,
  ],
})
export class AppModule {}
