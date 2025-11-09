# Dynamic-Content-Stream-with-Kafka
Producer Node (Node 1)

This module implements the Producer Node, which acts as the data ingestion engine in a distributed Kafka-based content pipeline.
It dynamically generates topics, creates them in Kafka using the Admin API, and continuously publishes real-time messages.
| Node                          | Description             | Responsibility                                                         |
| ----------------------------- | ----------------------- | ---------------------------------------------------------------------- |
| **Node 1 – Producer**         | 🟢 *This module*        | Automatically generates, approves, and publishes dynamic Kafka topics. |
| **Node 2 – Broker**           | 🔵 Kafka message router | Manages message delivery between producers and consumers.              |
| **Node 3 – Consumer**         | 🟣 Dynamic subscriber   | Subscribes to active topics and consumes real-time data.               |
| **Node 4 – Admin & Database** | 🟠 Control layer        | Approves topics, maintains metadata, and stores user-topic mappings.   |
| Thread                      | Description                                                                                                                                                 |
| --------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **1️⃣ InputListenerThread** | Automatically generates new topic requests (e.g., *AI*, *Bitcoin*, *Sports*) from a dataset or list, and inserts them into the MySQL database as `pending`. |
| **2️⃣ TopicWatcherThread**  | Monitors the database for `approved` topics, creates corresponding Kafka topics using the **Kafka Admin API**, and updates their status to `active`.        |
| **3️⃣ PublisherThread**     | Continuously publishes live or simulated data (e.g., news headlines) to all active Kafka topics in real time.                                           
InputListenerThread auto-generates topics → inserts them into the MySQL DB as pending.

Admin (Node 4) approves topics → updates their status to approved.

TopicWatcherThread detects approved topics → creates them in Kafka (Node 2) → marks as active.

PublisherThread publishes continuous simulated or News API data.
 Consumer (Node 3) subscribes dynamically and receives live updates.
 Install Dependencies
pip install -r requirements.txt
Run Producer Node
python3 main_producer.py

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

