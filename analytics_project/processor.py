import redis
import json
import mysql.connector
import time

# Connect to Redis
r = redis.Redis(host='localhost', port=6379, db=0)

# Connect to MySQL
db = mysql.connector.connect(
    host="localhost",
    user="root",
    password="",
    database="analytics"
)
cursor = db.cursor()

# Ensure table exists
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
db.commit()

print("Processor started. Waiting for events...")

while True:
    try:
        # BRPOP blocks until data is available
        item = r.brpop("event_queue", timeout=5)

        if item:
            _, event_data = item
            event = json.loads(event_data)

            cursor.execute(
                """
                INSERT INTO events (site_id, event_type, path, user_id, timestamp)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (
                    event["site_id"],
                    event["event_type"],
                    event.get("path", ""),
                    event.get("user_id", ""),
                    event["timestamp"]
                )
            )
            db.commit()

            print("Inserted event:", event)
        else:
            time.sleep(1)

    except Exception as e:
        print("Processor Error:", e)
        time.sleep(2)
