# config/config.py

from kafka import KafkaProducer, KafkaAdminClient
import mysql.connector

# 🟢 Kafka Broker Configuration (Node 2)
# Replace with your broker's ZeroTier IP and correct port (9092)
KAFKA_BROKER = '10.126.25.13:9092'

# 🟢 MySQL Database Configuration (Admin Node / Node 4)
MYSQL_CONFIG = {
    'host': '10.126.25.136',       # Admin node's ZeroTier IP
    'user': 'producer_user',       # Dedicated DB user
    'password': 'Moolarama@1234',  # Your secure password
    'database': 'kafka_admin'      # Database name on admin node
}

# 🟢 News API Configuration
NEWS_API_KEY = '9979d032e1434f428f78d41c82ff20fc'
NEWS_API_URL = "https://newsapi.org/v2/everything"

