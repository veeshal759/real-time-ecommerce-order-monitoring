import json
import os
import random
import signal
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, NoBrokersAvailable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "orders")
RATE = max(1, int(os.getenv("ORDERS_PER_SECOND", "2")))

CATEGORIES = ["Electronics", "Fashion", "Home", "Books", "Sports", "Beauty"]
REGIONS = ["North", "South", "East", "West", "Central"]

running = True

def stop(*_):
    global running
    running = False

signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)

def connect():
    while running:
        try:
            admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP,
                                     client_id="order-topic-admin",
                                     request_timeout_ms=10000)
            try:
                admin.create_topics([NewTopic(name=TOPIC, num_partitions=3,
                                              replication_factor=1)])
                print(f"Created Kafka topic: {TOPIC}")
            except TopicAlreadyExistsError:
                print(f"Kafka topic already exists: {TOPIC}")
            finally:
                admin.close()
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                retries=10,
                acks="all",
                linger_ms=20
            )
        except Exception as exc:
            print(f"Waiting for Kafka ({exc}); retrying in 5 seconds...")
            time.sleep(5)
    return None

producer = connect()
if producer:
    print(f"Producing approximately {RATE} orders/second to {TOPIC}")
    try:
        while running:
            event = {
                "order_id": str(uuid.uuid4()),
                "timestamp": datetime.now(timezone.utc).isoformat(
                    timespec="milliseconds"
                ).replace("+00:00", "Z"),
                "category": random.choice(CATEGORIES),
                "amount": round(random.uniform(12.50, 850.00), 2),
                "region": random.choice(REGIONS)
            }
            producer.send(TOPIC, value=event)
            print("Produced:", json.dumps(event))
            producer.flush()
            time.sleep(1.0 / RATE)
    finally:
        producer.flush()
        producer.close()
