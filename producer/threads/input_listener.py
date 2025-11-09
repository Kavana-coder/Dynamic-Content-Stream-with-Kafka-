import threading
import time
from utils.topic_generator import get_new_topics
from database.db_helper import add_topic

class InputListenerThread(threading.Thread):
    """
    Automatically generates new topic requests and inserts them into the database
    as 'pending' — simulating a dynamic content source.
    """
    def __init__(self, interval=20):
        super().__init__()
        self.interval = interval  # time between topic generations (in seconds)
        self.generated_topics = set()

    def run(self):
        print("🟢 Auto Input Listener started — dynamically generating new topics...")

        while True:
            try:
                new_topics = get_new_topics()
                for topic in new_topics:
                    topic = topic.lower().strip()
                    if topic not in self.generated_topics:
                        add_topic(topic)
                        self.generated_topics.add(topic)
                        print(f"📩 Auto-created topic '{topic}' (status=pending)")
            except Exception as e:
                print(f"⚠️ Error generating topics: {e}")

            time.sleep(self.interval)

