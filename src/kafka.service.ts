import { Injectable, OnModuleInit, Logger } from '@nestjs/common';
import { ClientKafka } from '@nestjs/microservices';
import { KafkaJSNonRetriableError } from 'kafkajs';
import { lastValueFrom } from 'rxjs';

@Injectable()
export class KafkaService implements OnModuleInit {
  private readonly logger = new Logger(KafkaService.name);

  constructor(private readonly client: ClientKafka) {}

  async onModuleInit() {
    try {
      await this.client.connect();
    } catch (err) {
      this.logger.error('Kafka connection failed:', err);
    }
  }

  async publish(topic: string, message: any) {
    try {
      await lastValueFrom(this.client.emit(topic, { value: message }));
      return true;
    } catch (err) {
      console.error(`Kafka publish failed for topic ${topic}`, err);
      return false;
    }
  }
}
