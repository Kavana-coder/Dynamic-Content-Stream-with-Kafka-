# utils/topic_discovery.py
import requests
from config.config import NEWS_API_KEY, NEWS_API_URL
import random

def fetch_trending_topics():
    keywords = ["bitcoin", "AI", "sports", "climate", "stocks", "science", "movies"]
    random.shuffle(keywords)
    return keywords[:3]  # pick 3 random topics
