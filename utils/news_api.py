import requests
from config.config import NEWS_API_KEY, NEWS_API_URL

def fetch_news(topic):
    params = {
        "q": topic,
        "sortBy": "publishedAt",
        "language": "en",
        "apiKey": NEWS_API_KEY
    }
    try:
        response = requests.get(NEWS_API_URL, params=params, timeout=10)
        response.raise_for_status()
        articles = response.json().get("articles", [])

        formatted = []
        for a in articles:
            formatted.append({
                "title": a.get("title", "No title"),
                "description": a.get("description", ""),
                "url": a.get("url", ""),
                "source": a.get("source", {}).get("name", "")
            })
        return formatted
    except requests.exceptions.RequestException as e:
        print(f"Error fetching news for {topic}: {e}")
        return []

