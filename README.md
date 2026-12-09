# Kafka with NestJS

A practical guide to integrating Apache Kafka with NestJS using KafkaJS concepts and NestJS microservices.

## Table of Contents

- [1. Run Kafka using Docker](#1-run-kafka-using-docker)
- [2. Kafka Topic Management](#2-kafka-topic-management)
- [3. Understanding Topics and Partitions](#3-understanding-topics-and-partitions)
- [4. Understanding Consumer Groups](#4-understanding-consumer-groups)
- [5. Run NestJS API and Workers](#5-run-nestjs-api-and-workers)
- [6. Consumer Group Scenarios](#6-consumer-group-scenarios)
- [7. NestJS API Testing](#7-nestjs-api-testing)
- [8. Message Retention and Consumer Offsets](#8-message-retention-and-consumer-offsets)
- [9. Important Kafka Concepts](#9-important-kafka-concepts)

---

## 1. Run Kafka Using Docker

This setup uses Apache Kafka 4.1.1 with KRaft mode.

KRaft allows Kafka to run without ZooKeeper.

### Start Kafka Container

```bash
docker run -d --name kafka \
  -p 9092:9092 -p 9093:9093 \
  -e KAFKA_PROCESS_ROLES="broker,controller" \
  -e KAFKA_NODE_ID="1" \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:9093" \
  -e KAFKA_LISTENERS="PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093" \
  -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://localhost:9092" \
  -e KAFKA_CONTROLLER_LISTENER_NAMES="CONTROLLER" \
  -e KAFKA_INTER_BROKER_LISTENER_NAME="PLAINTEXT" \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR="1" \
  -e KAFKA_AUTO_CREATE_TOPICS_ENABLE="true" \
  apache/kafka:4.1.1
```

### Access Kafka Container

```bash
docker exec -it kafka bash
```

### View Available Kafka Commands

```bash
ls /opt/kafka/bin
```

---

## 2. Kafka Topic Management

All commands in this section are executed inside the Kafka container.

### Create a Topic

Create `test-topic` with one partition:

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic test-topic \
  --partitions 1 \
  --replication-factor 1
```

### Create Retry and Dead Letter Topics

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic test-topic.retry \
  --partitions 1 \
  --replication-factor 1

/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic test-topic.dlq \
  --partitions 1 \
  --replication-factor 1
```

### List All Topics

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

### View Topic Details

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic test-topic
```

### Read Messages from a Topic

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic test-topic \
  --from-beginning
```

`--from-beginning` reads from the earliest available offset for this console consumer when it has no previously committed offset.

---

## 3. Understanding Topics and Partitions

A Kafka topic is a logical stream of messages.

A topic can contain multiple partitions. Kafka distributes messages across these partitions.

For example, if `test-topic` has two partitions:

```text
Topic: test-topic

  Partition 0
  Partition 1
```

### Check Current Partitions

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic test-topic
```

### Increase Partitions

Kafka supports increasing partition counts, but it does not support decreasing them through the Admin API.

Example: Increase the current partition count from 1 to 2.

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --alter \
  --topic test-topic \
  --partitions 2
```

**Important:** The partition count is the desired total count, not the number of additional partitions.

- Current partitions: 1
- Requested partitions: 2
- New partitions added: 1

Kafka does not automatically redistribute existing messages into newly added partitions.

### Partition and Consumer Relationship

A partition can be assigned to only one consumer within a particular consumer group at a time.

A consumer can receive multiple partitions.

For example:

```text
Topic: test-topic
  Partition 0
  Partition 1

Group 1:
  Consumer 1 -> Partition 0
  Consumer 2 -> Partition 1
```

---

## 4. Understanding Consumer Groups

A consumer group is a collection of consumers that share the processing of messages from a topic.

Each consumer group independently consumes the topic's message stream.

### Example: Two Consumer Groups

```text
                  Kafka Topic
                  test-topic
                       |
              -------------------
              |                 |
           Group 1            Group 2
              |                 |
         Consumer 1         Consumer 1
         Consumer 2
```

If you publish one message:

- Group 1 receives the message.
- Group 2 independently receives the same message.

### Important Rules

| Configuration        | Meaning                                                     |
| -------------------- | ----------------------------------------------------------- |
| Same `groupId`       | Consumers share partitions and processing                   |
| Different `groupId`  | Each group independently consumes messages                  |
| Same `clientId`      | Clients share the same application identifier               |
| Different `clientId` | Clients can be identified separately in monitoring and logs |

### clientId vs groupId

```typescript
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
```

- `clientId`: Identifies the Kafka client/application.
- `groupId`: Identifies the consumer group.

You can use the same `clientId` for multiple instances. Using a different `clientId` per group is also valid.

---

## 5. Run NestJS API and Workers

The same NestJS project can run in two modes.

### API Mode

- Starts the HTTP server.
- Exposes HTTP endpoints.
- Publishes messages to Kafka.
- Runs on port `3000`.

### Worker Mode

- Starts only the Kafka microservice.
- Consumes messages from Kafka.
- Does not start an HTTP server.
- Does not require a separate HTTP port.

### main.ts

```typescript
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

import { KafkaOptions, Transport } from '@nestjs/microservices';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);

  const mode = process.env.APP_MODE || 'api';

  if (mode === 'api') {
    // API mode
    await app.listen(3000);

    console.log('API running on http://localhost:3000');

    return;
  }

  if (mode === 'worker') {
    // Worker mode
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
```

**Note:** `AppModule` should register the Kafka producer client for API mode. Worker mode uses the Kafka microservice connection configured above. The worker controller should contain the appropriate Kafka event handler.

### Start API

Open Terminal 1:

```bash
APP_MODE=api npm run start:dev
```

API URL:

```text
http://localhost:3000
```

### Start Consumer Group 1

Open Terminal 2:

```bash
APP_MODE=worker CONSUMER_GROUP=group-1 npm run start:dev
```

### Start Consumer Group 2

Open Terminal 3:

```bash
APP_MODE=worker CONSUMER_GROUP=group-2 npm run start:dev
```

### Start Consumer Group 3

Open Terminal 4:

```bash
APP_MODE=worker CONSUMER_GROUP=group-3 npm run start:dev
```

**Important:** Each terminal starts a separate process. Environment variables passed in the command apply only to that process. You do not need to edit `.env` every time.

---

## 6. Consumer Group Scenarios

### Scenario 1: One Consumer Per Group

```text
Group 1 -> 1 Consumer
Group 2 -> 1 Consumer
Group 3 -> 1 Consumer
```

Run three worker processes:

```bash
APP_MODE=worker CONSUMER_GROUP=group-1 npm run start:dev
APP_MODE=worker CONSUMER_GROUP=group-2 npm run start:dev
APP_MODE=worker CONSUMER_GROUP=group-3 npm run start:dev
```

### Scenario 2: Two Consumer Groups

Required setup:

```text
Group 1 -> 2 Consumers
Group 2 -> 1 Consumer
```

Run three worker processes:

```bash
# Group 1: 2 consumers
APP_MODE=worker CONSUMER_GROUP=group-1 npm run start:dev
APP_MODE=worker CONSUMER_GROUP=group-1 npm run start:dev

# Group 2: 1 consumer
APP_MODE=worker CONSUMER_GROUP=group-2 npm run start:dev
```

### Scenario 3: Three Consumer Groups

Required setup:

```text
Group 1 -> 3 Consumers
Group 2 -> 2 Consumers
Group 3 -> 1 Consumer
```

Run six worker processes:

```bash
# Group 1: 3 consumers
APP_MODE=worker CONSUMER_GROUP=group-1 npm run start:dev
APP_MODE=worker CONSUMER_GROUP=group-1 npm run start:dev
APP_MODE=worker CONSUMER_GROUP=group-1 npm run start:dev

# Group 2: 2 consumers
APP_MODE=worker CONSUMER_GROUP=group-2 npm run start:dev
APP_MODE=worker CONSUMER_GROUP=group-2 npm run start:dev

# Group 3: 1 consumer
APP_MODE=worker CONSUMER_GROUP=group-3 npm run start:dev
```

### Consumer Distribution Based on Partitions

For your current scenario:

```text
Group 1 -> 2 consumers
Group 2 -> 1 consumer
```

| Partitions | Group 1          | Group 2  |
| ---------- | ---------------- | -------- |
| 1          | 1 active, 1 idle | 1 active |
| 2          | 2 active         | 1 active |
| 3          | 2 active         | 1 active |

For Group 1, at least two partitions are needed to allow both consumers to process messages in parallel.

**Remember:** More consumers than available partitions means some consumers will remain idle.

---

## 7. NestJS API Testing

All HTTP requests below use:

```text
http://localhost:3000
```

### Get All Topics

```bash
curl --location 'http://localhost:3000/topics' \
--header 'Accept: application/json' \
--header 'Content-Type: application/json'
```

### Get Topic Details

```bash
curl --location 'http://localhost:3000/topics/test-topic' \
--header 'Accept: application/json' \
--header 'Content-Type: application/json'
```

### Publish a Message

```bash
curl --location 'http://localhost:3000/publish' \
--header 'Accept: application/json' \
--header 'Content-Type: application/json' \
--data-urlencode 'topic=test-topic' \
--data-urlencode 'message=Hey Kafka!'
```

### Increase Topic Partitions

Example: Set the total partition count to 2.

```bash
curl --location --request PATCH \
'http://localhost:3000/topics/test-topic/partitions' \
--header 'Accept: application/json' \
--header 'Content-Type: application/json' \
--data '{
  "count": 2
}'
```

**Note:** Your API should validate that the requested count is greater than the existing partition count before calling Kafka Admin.

---

## 8. Message Retention and Consumer Offsets

Kafka stores messages in topic partitions, not inside individual consumer groups.

Each consumer group maintains its own offsets.

This allows a consumer group to read messages that were published before the group started, provided those messages are still retained.

### Example Scenario

1. Group 1 is running.
2. Group 2 is stopped.
3. Publish three messages.
4. Group 1 receives all three messages.
5. Start Group 2.

Will Group 2 receive the previous three messages?

It depends on its offset configuration.

### `earliest`

If the group has no committed offset, it starts reading from the earliest available retained offset.

### `latest`

If the group has no committed
