# kafka-nestjs
Using kafka effectively


#Kafka Run via docker:


```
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



  docker exec -it kafka bash -c "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic test-topic --partitions 1 --replication-factor 1"



/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

ls /opt/kafka/bin



/opt/kafka/bin/kafka-console-consumer.sh \
 --bootstrap-server localhost:9092 \
--topic test-topic \
--from-beginning



/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic test-topic --partitions 1 --replication-factor 1

/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic test-topic.retry --partitions 1 --replication-factor 1

/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic test-topic.dlq --partitions 1 --replication-factor 1


```