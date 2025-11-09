# config.py

# --- Database ---
# *** IMPORTANT ***
# Use the ZeroTier IP of your ADMIN/DATABASE machine (Machine 2)
DB_URI = "mysql+pymysql://root:Moolarama1234@localhost/kafka_admin"


# --- Kafka ---
# *** IMPORTANT ***
# Use the ZeroTier IP of your KAFKA BROKER machine
#KAFKA_BROKER = "10.147.17.2:9092"


# --- News API ---
NEWS_API_KEY = "9979d032e1434f428f78d41c82ff20fc"
NEWS_API_URL = "https://newsapi.org/v2/everything?q={topic_name}&sortBy=publishedAt&apiKey={api_key}&language=en"
