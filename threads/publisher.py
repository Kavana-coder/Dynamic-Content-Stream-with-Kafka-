import threading
import time
import json
from kafka_module.kafka_producer import get_producer
from database.db_helper import get_approved_topics
from utils.news_api import fetch_news

class PublisherThread(threading.Thread):
    def __init__(self, interval=30):
        super().__init__()
        self.interval = interval
        self.producer = get_producer()

    def run(self):
        print("🚀 Publisher started.")
        while True:
            try:
                active_topics = get_approved_topics()
                if not active_topics:
                    print("⚠️ No active topics found.")
                for topic in active_topics:
                    news_list = fetch_news(topic)
                    if not news_list:
                        print(f"⚠️ No news found for topic '{topic}'.")
                        continue

                    for article in news_list:
                        try:
                            payload = {
                                "topic": topic,
                                "headline": article.get("title", "No title"),
                                "description": article.get("description", "No description"),
                                "url": article.get("url", ""),
                            }
                            self.producer.send(topic, value=payload)
                            print(f"📤 Published to {topic}: {payload['headline']}")
                            time.sleep(1)
                        except Exception as e:
                            print(f"❌ Error sending to {topic}: {e}")

                self.producer.flush()  # ✅ Make sure all messages are actually sent
                time.sleep(self.interval)

            except Exception as e:
                print(f"❌ Publisher loop error: {e}")
                time.sleep(5)

