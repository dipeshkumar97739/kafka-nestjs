import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';

import { AppController } from './app.controller';
import { KafkaService } from './kafka/kafka.service';
import { KafkaAdminService } from './kafka/kafka-admin.service';

@Module({
  imports: [
    ClientsModule.register([
      {
        name: 'KAFKA_SERVICE',
        transport: Transport.KAFKA,
        options: {
          producerOnlyMode: true,

          client: {
            clientId: 'nestjs-producer',
            brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
          },
        },
      },
    ]),
  ],

  controllers: [AppController],

  providers: [KafkaService, KafkaAdminService],
})
export class AppModule {}
