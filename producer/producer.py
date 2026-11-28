
import os
import json
import time
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.serializer import DefaultSerializer, JsonSerializer

# ---------------- Configuration ----------------

# Locate the project root
BASE_DIR = Path(__file__).resolve().parent.parent

# Load environment variables
load_dotenv(BASE_DIR / ".env")

# Path to the cleaned dataset
DATA_PATH = BASE_DIR / os.environ["PRODUCER_DATA_PATH"]

# Kafka connection address
BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

# Destination Kafka topic
TOPIC_NAME = os.environ["KAFKA_TOPIC"]

# Number of reviews to send per second
REVIEWS_PER_SECOND = int(os.environ["PRODUCER_REVIEWS_PER_SECOND"])


# ---------------- Review Reader ----------------

def read_reviews(file_path):
    """Read reviews from a JSONL file one at a time."""

    # Open the file and close it automatically
    with open(file_path, "r", encoding="utf-8") as file:

        # Read line by line to save memory
        for line in file:
            line = line.strip()

            # Skip empty lines
            if not line:
                continue

            # Deserialize JSON string into a dictionary
            review = json.loads(line)

            # Yield one review and pause until the next request
            yield review


# ---------------- Kafka Producer ----------------


def create_producer():
    """Create and configure a Kafka producer."""

    producer = KafkaProducer(

        # Connect to the Kafka broker
        bootstrap_servers=BOOTSTRAP_SERVERS,

        # Serialize product ID into UTF-8 bytes
        key_serializer=DefaultSerializer(),

        # Serialize review dictionary into JSON bytes
        value_serializer=JsonSerializer(),

        # Wait for all in-sync replicas to acknowledge
        acks="all",

        # Retry temporary sending failures
        retries=3,

        # Prevent duplicates caused by automatic retries
        enable_idempotence=True
    )

    return producer


# ---------------- Temporary Connection Test ----------------

if __name__ == "__main__":

    # Initialize the Kafka producer
    producer = create_producer()

    try:
        # Request available topic partitions
        partitions = producer.partitions_for(TOPIC_NAME)

        # Verify Kafka connection and topic availability
        if partitions:
            print("Successfully connected to Kafka!")
            print("Topic:", TOPIC_NAME)
            print("Available partitions:", sorted(partitions))
        else:
            print("Topic not found or unavailable.")

    finally:
        # Close the connection and release resources
        producer.close()
