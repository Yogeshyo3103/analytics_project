import redis
import json
import mysql.connector
import time

# Redis connection
r = redis.Redis(host='localhost', port=6379, db=0)

# MySQL config
db_config = {
    'host': 'localhost',
    'user': 'root',
    'password': '',
    'database': 'analytics'
}

# Connect to MySQL
conn = mysql.connector.connect(**db_config)
cursor = conn.cursor()

# Create table if not exists
cursor.execute("""
CREATE TABLE IF NOT EXISTS events (
    id INT AUTO_INCREMENT PRIMARY KEY,
    site_id VARCHAR(255),
    event_type VARCHAR(255),
    path VARCHAR(255),
    user_id VARCHAR(255),
    timestamp DATETIME
);
""")
conn.commit()

print("Processor running... waiting for events")

while True:
    try:
        item = r.brpop("event_queue", timeout=5)
        if item:
            _, data = item
            event = json.loads(data)

            cursor.execute("""
                INSERT INTO events (site_id, event_type, path, user_id, timestamp)
                VALUES (%s, %s, %s, %s, %s)
            """, (
                event["site_id"],
                event["event_type"],
                event.get("path"),
                event.get("user_id"),
                event.get("timestamp")
            ))

            conn.commit()
            print("Inserted event:", event)
        else:
            time.sleep(1)

    except Exception as e:
        print("Error:", e)
        time.sleep(2)
