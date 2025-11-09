import random

def get_new_topics():
    """Generate random new topic names automatically."""
    topic_pool = [
        "entertainment", "general", "science", "business", "health","sports",
	"technology"
    ]
    return random.sample(topic_pool, 3)  # pick 3 random topics each time
