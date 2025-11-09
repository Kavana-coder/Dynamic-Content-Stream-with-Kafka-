# kafka/kafka_producer.py
from kafka import KafkaProducer
import json
from config.config import KAFKA_BROKER

def get_producer():
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
