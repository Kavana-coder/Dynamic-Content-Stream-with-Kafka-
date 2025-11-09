# config/config.py

from kafka import KafkaProducer, KafkaAdminClient
import mysql.connector


KAFKA_BROKER = '10.126.25.13:9092'


MYSQL_CONFIG = {
    'host': '10.126.25.136',       
    'user': 'producer_user',       
    'password': 'Moolarama@1234', 
    'database': 'kafka_admin'     
}


NEWS_API_KEY = '9979d032e1434f428f78d41c82ff20fc'
NEWS_API_URL = "https://newsapi.org/v2/everything"

