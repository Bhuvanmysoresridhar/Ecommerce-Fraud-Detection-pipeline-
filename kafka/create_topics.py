"""
create_topics.py
Creates all Kafka topics before the producer runs.
Run once after docker-compose up.

Usage: python create_topics.py
"""

import os
import time
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, NoBrokersAvailable

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")

# topic name, partitions, replication factor
TOPICS = [
    ("customers",       3, 1),
    ("orders",          3, 1),
    ("returns",         3, 1),
    ("warehouse-scans", 3, 1),
    ("support-chats",   3, 1),
    ("courier-events",  3, 1),
]

def create_topics(retries=5, delay=5):
    print("\n" + "═" * 50)
    print("  Kafka Topic Setup")
    print("═" * 50)
    print(f"\n  Broker: {BOOTSTRAP_SERVERS}")

    for attempt in range(1, retries + 1):
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                client_id="fraud-detection-admin",
                request_timeout_ms=10000,
            )
            break
        except NoBrokersAvailable:
            print(f"  Kafka not ready (attempt {attempt}/{retries}). "
                  f"Retrying in {delay}s...")
            time.sleep(delay)
    else:
        raise ConnectionError(
            "Could not connect to Kafka.\n"
            "Run: docker-compose up -d  and wait 30 seconds."
        )

    new_topics = [
        NewTopic(
            name=name,
            num_partitions=partitions,
            replication_factor=replication,
            # keep messages for 7 days
            topic_configs={"retention.ms": str(7 * 24 * 60 * 60 * 1000)}
        )
        for name, partitions, replication in TOPICS
    ]

    print(f"\n  Creating {len(new_topics)} topics...\n")
    results = admin.create_topics(new_topics=new_topics, validate_only=False)

    for topic, future in results.items():
        try:
            future.result()
            print(f"  ✓  created   {topic}")
        except TopicAlreadyExistsError:
            print(f"  –  exists    {topic}")
        except Exception as e:
            print(f"  ✗  failed    {topic}  →  {e}")

    admin.close()

    print(f"""
  Done. Verify in Kafka UI → http://localhost:8080

  Next: python kafka_producer.py
""")

if __name__ == "__main__":
    create_topics()
