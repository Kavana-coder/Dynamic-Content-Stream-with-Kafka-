# Dynamic-Content-Stream-with-Kafka



## Consumer

This is the Consumer component of the distributed News Aggregation system.
It automatically connects to the Admin API to fetch active topics, allows the user to choose which topics to subscribe to, and then consumes live news updates from Kafka topics in real-time.

## Features
- Auto-detects active topics from the Admin API (/topics/active)
- Prompts user choice for which topics to subscribe to (All / None / Custom)
- Subscribes dynamically to Kafka topics and prints incoming news articles
- Nicely formatted output with topic name, title, source, description & link
- Automatic re-polling every 30 seconds for topic changes
- Multi-threaded: one thread polls for topics, another consumes Kafka messages

## Broker

This is the Broker component of the distributed News Aggregation system.
It contains the Kafka broker configuration and instructions required to run the broker and Zookeeper used by the project.

## Features
- Documents the changes made to `config/server.properties` for this broker (listeners/advertised.listeners set to the broker IP, auto-create topics disabled, delete topic enabled, partition & replication defaults).


See `broker/README.md` for full details and commands.

