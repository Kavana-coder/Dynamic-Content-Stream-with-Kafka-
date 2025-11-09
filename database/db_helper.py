import mysql.connector
from config.config import MYSQL_CONFIG

def get_connection():
    return mysql.connector.connect(**MYSQL_CONFIG)

def add_topic(topic_name):
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("INSERT INTO topics (name, status) VALUES (%s, 'pending')", (topic_name,))
    conn.commit()
    conn.close()

def get_approved_topics():
    """Fetch all topics that are active and ready for publishing."""
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT name FROM topics WHERE status='approved'")

    rows = cursor.fetchall()
    conn.close()
    return [r[0] for r in rows]

def update_topic_status(topic_name, status):
    """Update the topic's status in the database."""
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("UPDATE topics SET status=%s WHERE name=%s", (status, topic_name))
    conn.commit()
    conn.close()
    print(f"🟢 DB updated: '{topic_name}' → {status}")

def get_pending_topics():
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT name FROM topics WHERE status='pending'")
    rows = cursor.fetchall()
    conn.close()
    return [r[0] for r in rows]

