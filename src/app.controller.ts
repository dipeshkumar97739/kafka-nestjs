import {
  Body,
  Controller,
  Get,
  Post,
  Patch,
  Delete,
  Param,
  BadRequestException,
} from '@nestjs/common';

import {
  EventPattern,
  Payload,
  Ctx,
  KafkaContext,
} from '@nestjs/microservices';

import { KafkaService } from './kafka/kafka.service';
import { KafkaAdminService } from './kafka/kafka-admin.service';

@Controller()
export class AppController {
  constructor(
    private readonly kafkaService: KafkaService,
    private readonly kafkaAdminService: KafkaAdminService,
  ) {}

  // =====================================
  // PRODUCER
  // =====================================

  @Post('publish')
  async publish(@Body() body: { topic: string; message: any }) {
    if (!body.topic || body.message === undefined) {
      throw new BadRequestException('Topic and message are required');
    }

    await this.kafkaService.produce(body.topic, body.message);

    return {
      success: true,
      message: 'Message published successfully',
    };
  }

  // =====================================
  // CONSUMER
  // =====================================

  @EventPattern('test-topic')
  handleMessage(@Payload() message: any, @Ctx() context: KafkaContext) {
    console.log({
      group: process.env.CONSUMER_GROUP,
      processId: process.pid,
      topic: context.getTopic(),
      partition: context.getPartition(),
      message,
    });
  }

  // =====================================
  // KAFKA ADMIN
  // =====================================

  // CREATE TOPIC

  @Post('topics')
  async createTopic(
    @Body()
    body: {
      topic: string;
      partitions: number;
      replicationFactor?: number;
    },
  ) {
    if (
      !body.topic ||
      !Number.isInteger(body.partitions) ||
      body.partitions < 1
    ) {
      throw new BadRequestException('Invalid topic or partitions');
    }

    const result = await this.kafkaAdminService.createTopic(
      body.topic,
      body.partitions,
      body.replicationFactor ?? 1,
    );

    return {
      success: result,
      message: result ? 'Topic created successfully' : 'Topic already exists',
    };
  }

  // GET ALL TOPICS

  @Get('topics')
  async getTopics() {
    return this.kafkaAdminService.getTopics();
  }

  // GET TOPIC DETAILS

  @Get('topics/:topic')
  async getTopicDetails(@Param('topic') topic: string) {
    return this.kafkaAdminService.getTopicDetails(topic);
  }

  // INCREASE PARTITIONS

  @Patch('topics/:topic/partitions')
  async increasePartitions(
    @Param('topic') topic: string,
    @Body() body: { count: number },
  ) {
    if (!Number.isInteger(body.count) || body.count < 1) {
      throw new BadRequestException('Invalid partition count');
    }

    const result = await this.kafkaAdminService.increasePartitions(
      topic,
      body.count,
    );

    return {
      success: result,
      message: 'Partitions updated successfully',
    };
  }

  // DELETE TOPIC

  @Delete('topics/:topic')
  async deleteTopic(@Param('topic') topic: string) {
    await this.kafkaAdminService.deleteTopic(topic);

    return {
      success: true,
      message: 'Topic deleted successfully',
    };
  }
}
