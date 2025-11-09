import threading, time
from database.db_helper import get_approved_topics, update_topic_status
from kafka_module.kafka_admin import create_kafka_topic

class TopicWatcherThread(threading.Thread):
    def __init__(self, interval=10):
        super().__init__()
        self.interval = interval
        self.seen_topics = set()

    def run(self):
        print("👀 Topic Watcher started.")
        while True:
            topics = get_approved_topics()  # ✅ only approved topics
            for t in topics:
                if t not in self.seen_topics:
                    print(f"🔔 Topic '{t}' approved by admin — creating in Kafka...")
                    try:
                        create_kafka_topic(t)
                        update_topic_status(t, "active")  # mark active only after creation
                        print(f"✅ Topic '{t}' is now ACTIVE in DB.")
                    except Exception as e:
                        print(f"⚠️ Failed to create topic '{t}': {e}")
                    self.seen_topics.add(t)
            time.sleep(self.interval)

