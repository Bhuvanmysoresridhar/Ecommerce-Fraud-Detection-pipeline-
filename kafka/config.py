"""
kafka/config.py

Single source of truth for all Kafka configuration.
Every other file in the kafka/ folder imports from here.
Never hardcode broker addresses or topic names elsewhere.
"""

import os

# ─────────────────────────────────────────────
# Broker
# ─────────────────────────────────────────────

# Port 29092 is the host-accessible listener (PLAINTEXT_HOST)
# defined in docker-compose.yml under KAFKA_ADVERTISED_LISTENERS.
# Spark jobs running inside Docker use port 9092 (PLAINTEXT).
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
BOOTSTRAP_SERVERS_INTERNAL = os.getenv("KAFKA_BOOTSTRAP_INTERNAL", "kafka:9092")

# ─────────────────────────────────────────────
# Topic definitions
# Each entry: (topic_name, num_partitions, replication_factor)
# 3 partitions → Spark can read with 3 parallel consumer threads
# replication 1 → fine for local single-broker setup
# ─────────────────────────────────────────────

TOPICS = [
    ("customers",       3, 1),
    ("orders",          3, 1),
    ("returns",         3, 1),
    ("warehouse-scans", 3, 1),
    ("support-chats",   3, 1),
    ("courier-events",  3, 1),
]

# topic names as plain strings — import these where you need just the name
TOPIC_CUSTOMERS      = "customers"
TOPIC_ORDERS         = "orders"
TOPIC_RETURNS        = "returns"
TOPIC_SCANS          = "warehouse-scans"
TOPIC_CHATS          = "support-chats"
TOPIC_COURIER        = "courier-events"

# ─────────────────────────────────────────────
# CSV file paths — relative to project root
# producer.py imports this to know which file
# maps to which topic
# ─────────────────────────────────────────────

TOPIC_FILE_MAP = {
    TOPIC_CUSTOMERS: "dataset/customers_raw.csv",
    TOPIC_ORDERS:    "dataset/orders_raw.csv",
    TOPIC_RETURNS:   "dataset/returns_raw.csv",
    TOPIC_SCANS:     "dataset/warehouse_scans_raw.csv",
    TOPIC_CHATS:     "dataset/support_chats_raw.csv",
    TOPIC_COURIER:   "dataset/courier_events_raw.csv",
}

# order in which topics are produced
# customers first so downstream joins always have a customer record
PRODUCE_ORDER = [
    TOPIC_CUSTOMERS,
    TOPIC_ORDERS,
    TOPIC_RETURNS,
    TOPIC_SCANS,
    TOPIC_CHATS,
    TOPIC_COURIER,
]

# ─────────────────────────────────────────────
# Producer settings
# ─────────────────────────────────────────────

PRODUCER_CONFIG = {
    "acks":             "all",      # wait for broker confirmation
    "retries":          3,          # retry on transient failures
    "batch_size":       16384,      # 16KB batch before sending
    "linger_ms":        10,         # wait 10ms to fill a batch
    "compression_type": "gzip",     # compress batches
}

BATCH_PRINT_SIZE = 1000    # print progress every N rows
BATCH_DELAY_SEC  = 0.1     # pause between files (seconds)

# ─────────────────────────────────────────────
# Consumer settings
# ─────────────────────────────────────────────

CONSUMER_GROUP_ID    = "fraud-detection-consumer-test"
CONSUMER_AUTO_OFFSET = "earliest"   # read from beginning of topic
SAMPLE_MESSAGES      = 5            # how many messages to print per topic

# ─────────────────────────────────────────────
# Topic retention
# ─────────────────────────────────────────────

RETENTION_MS = str(7 * 24 * 60 * 60 * 1000)   # 7 days in milliseconds

# ─────────────────────────────────────────────
# Connection retry
# ─────────────────────────────────────────────

CONNECT_RETRIES     = 5
CONNECT_RETRY_DELAY = 5    # seconds between retries
