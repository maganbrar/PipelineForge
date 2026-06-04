from faker import Faker
import uuid
import random
import time
from datetime import datetime
import json
from kafka import KafkaProducer

# ----------------------------------------
# Initialize Faker
# ----------------------------------------
fake = Faker()

# ----------------------------------------
# Kafka Producer Configuration
# ----------------------------------------
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',

    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# ----------------------------------------
# Kafka Topic
# ----------------------------------------
TOPIC_NAME = "user_events"

# ----------------------------------------
# Event Types
# ----------------------------------------
EVENT_TYPES = [
    "page_view",
    "click",
    "cart_add",
    "cart_remove",
    "purchase",
    "session_start",
    "session_end"
]

# ----------------------------------------
# Product Categories
# ----------------------------------------
CATEGORIES = [
    "electronics",
    "fashion",
    "books",
    "sports",
    "home"
]

# ----------------------------------------
# Device Types
# ----------------------------------------
DEVICE_TYPES = [
    "mobile",
    "desktop",
    "tablet"
]

# ----------------------------------------
# Configuration
# ----------------------------------------
EVENTS_PER_SECOND = 60

# ----------------------------------------
# Generate Event Function
# ----------------------------------------
def generate_event():

    event_type = random.choice(EVENT_TYPES)

    event = {

        # Unique Event ID
        "event_id": str(uuid.uuid4()),

        # User Information
        "user_id": str(uuid.uuid4()),

        # Event Information
        "event_type": event_type,

        # Product Information
        "product_id": random.randint(1000, 9999),

        "category": random.choice(CATEGORIES),

        "price": round(random.uniform(10, 1000), 2),

        # Geography
        "country": fake.country(),

        "city": fake.city(),

        # Device Information
        "device_type": random.choice(DEVICE_TYPES),

        # Timestamp
        "timestamp": datetime.utcnow().isoformat() + "Z",

        # Session Tracking
        "session_id": str(uuid.uuid4())
    }

    return event


# ----------------------------------------
# Console Header
# ----------------------------------------
print("\n" + "=" * 75)
print("        PIPELINEFORGE REAL-TIME KAFKA STREAMING PRODUCER")
print("=" * 75)

print(f"\nStreaming {EVENTS_PER_SECOND} events/sec to Kafka topic: "
      f"'{TOPIC_NAME}'\n")

# ----------------------------------------
# Event Counter
# ----------------------------------------
event_count = 1

# ----------------------------------------
# Infinite Streaming Loop
# ----------------------------------------
while True:

    start_time = time.time()

    for _ in range(EVENTS_PER_SECOND):

        # Generate Event
        event = generate_event()

        # ----------------------------------------
        # Send Event To Kafka
        # ----------------------------------------
        producer.send(TOPIC_NAME, event)

        # Flush Producer Buffer
        producer.flush()

        # ----------------------------------------
        # Console Output
        # ----------------------------------------
        print("\n" + "-" * 75)

        print(f"EVENT NUMBER   : {event_count}")

        print(f"EVENT TYPE     : {event['event_type']}")

        print(f"PRODUCT ID     : {event['product_id']}")

        print(f"CATEGORY       : {event['category']}")

        print(f"PRICE          : ${event['price']}")

        print(f"COUNTRY        : {event['country']}")

        print(f"CITY           : {event['city']}")

        print(f"DEVICE TYPE    : {event['device_type']}")

        print(f"TIMESTAMP UTC  : {event['timestamp']}")

        print(f"KAFKA STATUS   : SENT TO TOPIC '{TOPIC_NAME}'")

        print("-" * 75)

        event_count += 1

    elapsed = time.time() - start_time

    # ----------------------------------------
    # Maintain ~60 Events/sec
    # ----------------------------------------
    if elapsed < 1:
        time.sleep(1 - elapsed)

    # ----------------------------------------
    # Summary Every 500 Events
    # ----------------------------------------
    if event_count % 500 == 0:

        print("\n" + "=" * 75)

        print(f"[INFO] TOTAL EVENTS STREAMED : {event_count}")

        print(f"[INFO] KAFKA TOPIC           : {TOPIC_NAME}")

        print(f"[INFO] CURRENT UTC TIME      : "
              f"{datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')}")

        print("=" * 75)