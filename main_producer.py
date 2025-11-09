# main_producer.py
from threads.input_listener import InputListenerThread
from threads.topic_watcher import TopicWatcherThread
from threads.publisher import PublisherThread

if __name__ == "__main__":
    print("🔧 Starting Dynamic Kafka Producer Node...")

    input_thread = InputListenerThread()
    watcher_thread = TopicWatcherThread()
    publisher_thread = PublisherThread()

    input_thread.start()
    watcher_thread.start()
    publisher_thread.start()

    input_thread.join()
    watcher_thread.join()
    publisher_thread.join()
