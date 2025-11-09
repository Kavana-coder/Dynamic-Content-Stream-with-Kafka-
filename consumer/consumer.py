# consumer.py

import threading
import time
import requests
import json
import logging
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

# --- Import from config ---
try:
    from config import KAFKA_BROKER, ADMIN_API_URL
except ImportError:
    print("FATAL: config.py not found.")
    print("Please create config.py with KAFKA_BROKER and ADMIN_API_URL.")
    exit(1)

# --- Logging Setup ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(threadName)s - %(levelname)s - %(message)s"
)

# --- Consumer Identity ---
CONSUMER_ID = "Consumer-1"

# --- Shared State (Thread-Safe) ---
current_subscriptions = set()
subscription_lock = threading.Lock()
subscriptions_changed = threading.Event()

# ===================================================================
# THREAD 1: TOPIC POLLER
# ===================================================================
def topic_poller_thread():
    """Polls the Admin server for the list of active topics and asks user which to subscribe to."""
    logging.info("Topic Poller thread started.")

    while True:
        try:
            # 1️⃣ Get active topics from Admin API
            active_topic_url = f"{ADMIN_API_URL}/topics/active"
            response = requests.get(active_topic_url)
            response.raise_for_status()
            active_topics = set(response.json())

            with subscription_lock:
                new_topics = active_topics - current_subscriptions
                stale_topics = current_subscriptions - active_topics

                if not new_topics and not stale_topics:
                    time.sleep(30)
                    continue

                logging.info(f"Detected topic change from Admin API.")
                logging.info(f"Active topics available: {', '.join(active_topics) if active_topics else 'None'}")

                # 2️⃣ Ask user what they want to subscribe to
                if active_topics:
                    print("\n🔔 Active topics detected:")
                    for idx, topic in enumerate(active_topics, start=1):
                        print(f"  {idx}. {topic}")

                    print("\n➡️  Choose topics to subscribe:")
                    print("   [A]ll | [N]one | Comma-separated list (e.g. sports,tech)")

                    choice = input("Enter your choice: ").strip().lower()

                    if choice in ("a", "all"):
                        chosen_topics = active_topics
                    elif choice in ("n", "none"):
                        chosen_topics = set()
                    else:
                        chosen_topics = {t.strip() for t in choice.split(",") if t.strip() in active_topics}

                    if not chosen_topics:
                        logging.warning("No topics selected. Consumer will remain unsubscribed.")
                    else:
                        logging.info(f"User selected topics: {', '.join(chosen_topics)}")

                    # 3️⃣ Register each chosen topic on the dashboard
                    for topic in chosen_topics:
                        try:
                            register_url = f"{ADMIN_API_URL}/subscribe"
                            payload = {"user": CONSUMER_ID, "topic_name": topic}
                            reg_response = requests.post(register_url, json=payload)

                            if reg_response.status_code == 200:
                                logging.info(f"Successfully registered for topic '{topic}' on dashboard.")
                            else:
                                msg = reg_response.json().get("message", "Unknown response")
                                logging.warning(f"Dashboard registration for '{topic}' info: {msg}")

                        except requests.exceptions.RequestException as e:
                            logging.error(f"Failed to register subscription for '{topic}': {e}")

                    # 4️⃣ Update subscriptions and signal consumer
                    current_subscriptions.clear()
                    current_subscriptions.update(chosen_topics)
                    subscriptions_changed.set()
                else:
                    logging.warning("No active topics received from Admin API.")

        except requests.exceptions.RequestException as e:
            logging.error(f"Failed to poll Admin API: {e}")
        except Exception as e:
            logging.error(f"Unexpected error in poller: {e}")

        time.sleep(30)

# ===================================================================
# THREAD 2: MESSAGE CONSUMER
# ===================================================================
def message_consumer_thread():
    """Connects to Kafka and consumes messages from subscribed topics."""
    logging.info("Message Consumer thread started.")

    try:
        consumer = KafkaConsumer(
            bootstrap_servers=KAFKA_BROKER,
            group_id="news-consumer-group",
            auto_offset_reset="earliest",
            value_deserializer=lambda v: json.loads(v.decode("utf-8"))
        )
    except NoBrokersAvailable:
        logging.critical(f"FATAL: Kafka broker not available at {KAFKA_BROKER}. Exiting.")
        return
    except Exception as e:
        logging.critical(f"FATAL: Failed to create KafkaConsumer: {e}")
        return

    logging.info("KafkaConsumer created successfully.")
    subscriptions_changed.set()

    while True:
        try:
            if subscriptions_changed.is_set():
                logging.info("Subscription change detected, re-subscribing...")

                with subscription_lock:
                    topics_to_subscribe = list(current_subscriptions)

                if not topics_to_subscribe:
                    logging.warning("No active topics. Unsubscribing from all.")
                    consumer.unsubscribe()
                else:
                    logging.info(f"Subscribing to topics: {topics_to_subscribe}")
                    consumer.subscribe(topics=topics_to_subscribe)

                subscriptions_changed.clear()

            # Poll Kafka for messages
            messages = consumer.poll(timeout_ms=1000)
            if not messages:
                continue

            for topic_partition, msgs in messages.items():
                for message in msgs:
                    try:
                        data = message.value
                        display_news(data, message.topic)
                    except Exception as e:
                        logging.error(f"Error processing message: {e} - Data: {message.value}")

        except Exception as e:
            logging.error(f"Unexpected error in consumer loop: {e}")
            time.sleep(5)

# ===================================================================
# DISPLAY FUNCTION (Pretty Print)
# ===================================================================
def display_news(data, topic_name):
    """Pretty print news data in a readable format."""
    print("\n" + "=" * 80)
    print(f"📰  TOPIC: {topic_name.upper()}")
    print("=" * 80)

    # Handle nested structure
    if "articles" in data and "results" in data["articles"]:
        for article in data["articles"]["results"]:
            title = article.get("title", "No Title")
            description = article.get("description", "")
            url = article.get("url", "No URL")

            source = article.get("source")
            if isinstance(source, dict):
                source_name = source.get("title") or source.get("name") or "Unknown Source"
            else:
                source_name = str(source) if source else "No Source"

            print(f"\n🔹 Title: {title}")
            print(f"   🏷  Source: {source_name}")
            if description:
                print(f"   📄  {description[:150]}...")
            print(f"   🔗  {url}")

    else:
        logging.warning(f"Unexpected message format: {data}")

# ===================================================================
# MAIN SCRIPT
# ===================================================================
if __name__ == "__main__":
    logging.info("Starting consumer application...")

    t_poller = threading.Thread(target=topic_poller_thread, name="TopicPoller", daemon=True)
    t_consumer = threading.Thread(target=message_consumer_thread, name="MessageConsumer", daemon=True)

    t_poller.start()
    t_consumer.start()

    logging.info("All threads started. Consumer is running. (Press Ctrl+C to stop)")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logging.info("Shutting down consumer...")
