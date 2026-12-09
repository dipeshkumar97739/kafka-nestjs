import { Body, Controller, Post } from '@nestjs/common';
import { MessagePattern, Payload } from '@nestjs/microservices';
import { KafkaService } from './kafka.service';
import { MessageStoreService } from './message-store.service';
import { KafkaRetryService } from './kafka-retry.service';

@Controller()
export class AppController {
  constructor(
    private readonly kafkaService: KafkaService,
    private readonly retryService: KafkaRetryService,
    private readonly store: MessageStoreService,
  ) {}

  @Post('publish')
  async publish(@Body() body: { topic: string; message: any }) {
    await this.kafkaService.publish(body.topic, body.message);
    const allMessages = this.store.getAll();
    console.log('Published message list:', JSON.stringify(allMessages));

    return { ok: true };
  }

  @MessagePattern('test-topic')
  async handleTestTopic(@Payload() payload: any) {
    const received = payload?.value ?? payload;
    try {
      console.log('Processing test-topic:', received);

      // ❌ Simulate business failure
      if (received?.shouldFail) {
        throw new Error('Simulated failure');
      }

      this.store.add(received);
      console.log('Message processed successfully');
    } catch (err) {
      const retryCount = received.__retryCount || 0;

      if (retryCount >= 3) {
        await this.retryService.sendToDLQ(received, err, 'test-topic');
      } else {
        await this.retryService.handleFailure(received, err, 'test-topic');
      }
    }
  }

  @MessagePattern('test-topic.retry')
  async handleRetry(@Payload() payload: any) {
    const received = payload?.value ?? payload;

    console.log(
      `Retry attempt #${received.__retryCount} for message`,
      received,
    );

    // Re-run the same main handler logic:
    return this.handleTestTopic(received);
  }
}
