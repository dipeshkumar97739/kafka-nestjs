import {
  Injectable,
  Logger,
  OnModuleInit,
  OnModuleDestroy,
} from '@nestjs/common';

import { Kafka } from 'kafkajs';

@Injectable()
export class KafkaAdminService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaAdminService.name);

  private readonly kafka = new Kafka({
    clientId: 'nestjs-kafka-admin',
    brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
  });

  private readonly admin = this.kafka.admin();

  async onModuleInit() {
    await this.admin.connect();

    this.logger.log('Kafka Admin connected');
  }

  // CREATE TOPIC
  async createTopic(
    topic: string,
    partitions: number,
    replicationFactor: number,
  ) {
    return this.admin.createTopics({
      topics: [
        {
          topic,
          numPartitions: partitions,
          replicationFactor,
        },
      ],
      waitForLeaders: true,
    });
  }

  // GET ALL TOPICS
  async getTopics() {
    return this.admin.listTopics();
  }

  // GET TOPIC DETAILS
  async getTopicDetails(topic: string) {
    return this.admin.fetchTopicMetadata({
      topics: [topic],
    });
  }

  // INCREASE PARTITIONS
  async increasePartitions(topic: string, count: number) {
    return this.admin.createPartitions({
      topicPartitions: [
        {
          topic,
          count,
        },
      ],
    });
  }

  // DELETE TOPIC
  async deleteTopic(topic: string) {
    return this.admin.deleteTopics({
      topics: [topic],
    });
  }

  async onModuleDestroy() {
    await this.admin.disconnect();
  }
}
