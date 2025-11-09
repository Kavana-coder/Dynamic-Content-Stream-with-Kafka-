# Broker configuration

The following change was made to `config/server.properties` for this Kafka broker:

listeners=PLAINTEXT://10.126.25.13:9092

advertised.listeners=PLAINTEXT://10.126.25.13:9092

auto.create.topics.enable=false  # Disabled auto topic creation

delete.topic.enable=true         # Enable topic deletion

num.partitions=3

default.replication.factor=1


## Start steps

1. Start Zookeeper

```
bin/zookeeper-server-start.sh config/zookeeper.properties
```

2. Start Kafka broker

```
bin/kafka-server-start.sh config/server.properties
```

3. List the topics

```
bin/kafka-topics.sh --list --bootstrap-server 10.126.25.13:9092
```

