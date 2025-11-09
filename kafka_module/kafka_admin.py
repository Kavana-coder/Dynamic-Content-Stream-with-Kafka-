# kafka/kafka_admin.py
from kafka.admin import KafkaAdminClient, NewTopic
from config.config import KAFKA_BROKER

def create_kafka_topic(topic_name):
    admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
    topic = NewTopic(name=topic_name, num_partitions=1, replication_factor=1)
    try:
        admin_client.create_topics(new_topics=[topic], validate_only=False)
        print(f"✅ Kafka topic created: {topic_name}")
    except Exception as e:
        print(f"⚠️ Topic {topic_name} may already exist or error: {e}")
