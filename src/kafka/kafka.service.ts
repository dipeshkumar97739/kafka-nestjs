import {
  Injectable,
  Inject,
  Logger,
  OnModuleInit,
  OnModuleDestroy,
} from '@nestjs/common';

import { ClientKafka } from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';

@Injectable()
export class KafkaService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaService.name);

  constructor(
    @Inject('KAFKA_SERVICE')
    private readonly kafkaClient: ClientKafka,
  ) {}

  async onModuleInit() {
    await this.kafkaClient.connect();

    this.logger.log('Kafka Producer connected');
  }

  // PRODUCER
  async produce(topic: string, message: any) {
    await firstValueFrom(this.kafkaClient.emit(topic, message));

    this.logger.log(`Message published to ${topic}`);
  }

  async onModuleDestroy() {
    await this.kafkaClient.close();
  }
}
