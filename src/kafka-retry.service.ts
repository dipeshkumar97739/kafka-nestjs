import { Injectable, Logger } from '@nestjs/common';
import { KafkaService } from './kafka.service';

@Injectable()
export class KafkaRetryService {
  private readonly logger = new Logger(KafkaRetryService.name);

  constructor(private readonly kafkaService: KafkaService) {}

  async handleFailure(originalMessage: any, error: any, topic: string) {
    const retryTopic = `${topic}.retry`;

    this.logger.error(
      `Handler failed for topic=${topic}, retrying via ${retryTopic}`,
      error,
    );

    await this.kafkaService.publish(retryTopic, {
      ...originalMessage,
      __retryCount: (originalMessage.__retryCount || 0) + 1,
    });
  }

  async sendToDLQ(originalMessage: any, error: any, topic: string) {
    const dlqTopic = `${topic}.dlq`;

    this.logger.error(
      `Message failed permanently. Moving to DLQ: ${dlqTopic}`,
      error,
    );

    await this.kafkaService.publish(dlqTopic, {
      ...originalMessage,
      __error: error?.message || 'unknown-error',
    });
  }
}
