import argparse
import os
import json
import time
from pathlib import Path
from kafka.errors import KafkaError
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.serializer import DefaultSerializer, JsonSerializer
from itertools import islice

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

# ---------------- Review Replay ----------------

# ---------------- Review Replay ----------------
def replay_reviews(producer, limit=None):
    """Replay historical reviews to Kafka at a controlled rate."""

    # Validate the configured replay rate
    if REVIEWS_PER_SECOND <= 0:
        raise ValueError("Replay rate must be greater than zero.")

    # Calculate the interval between reviews
    interval = 1 / REVIEWS_PER_SECOND

    sent_count = 0

    # Read reviews one at a time
    reviews = read_reviews(DATA_PATH)

    # Apply the optional replay limit
    if limit is not None:
        reviews = islice(reviews, limit)

    for review in reviews:

        # Track the start time of this iteration
        start_time = time.monotonic()

        # Send the review to Kafka
        future = producer.send(
            TOPIC_NAME,
            key=review["parent_asin"],
            value=review
        )

        # Wait for Kafka to confirm delivery
        metadata = future.get(timeout=10)

        sent_count += 1

        # Display delivery information
        print(
            f"Sent review {sent_count} | "
            f"Partition: {metadata.partition} | "
            f"Offset: {metadata.offset}"
        )

        # Account for the time spent sending
        elapsed = time.monotonic() - start_time

        # Maintain the configured replay rate
        time.sleep(max(0, interval - elapsed))

    return sent_count

# ---------------- Main ----------------
def main():
    """Initialize and run the review producer."""

    # Configure command-line arguments
    parser = argparse.ArgumentParser(
        description="Replay Amazon reviews to Kafka."
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of reviews to send."
    )

    args = parser.parse_args()

    # Validate the replay limit
    if args.limit is not None and args.limit <= 0:
        parser.error("--limit must be greater than zero.")

    producer = None

    try:
        # Validate dataset availability
        if not DATA_PATH.is_file():
            raise FileNotFoundError(
                f"Dataset not found: {DATA_PATH}"
            )

        # Validate the replay rate
        if REVIEWS_PER_SECOND <= 0:
            raise ValueError(
                "Replay rate must be greater than zero."
            )

        # Display replay configuration
        print("\n===== ReviewLens Kafka Producer =====")
        print("Kafka server:", BOOTSTRAP_SERVERS)
        print("Topic:", TOPIC_NAME)
        print("Dataset:", DATA_PATH.name)
        print("Replay rate:", REVIEWS_PER_SECOND, "reviews/sec")
        print("Limit:", args.limit if args.limit is not None else "All")
        print()

        # Initialize the Kafka producer
        producer = create_producer()

        # Measure replay duration
        start_time = time.monotonic()

        # Replay reviews
        total_sent = replay_reviews(
            producer,
            limit=args.limit
        )

        # Calculate replay statistics
        duration = time.monotonic() - start_time
        actual_rate = total_sent / duration if duration > 0 else 0

        print("\n===== Replay Summary =====")
        print("Reviews sent:", total_sent)
        print(f"Duration: {duration:.2f} seconds")
        print(f"Actual rate: {actual_rate:.2f} reviews/sec")

        return 0

    except KeyboardInterrupt:
        print("\nReplay interrupted by user.")
        return 130

    except KafkaError as error:
        print(f"\nKafka error: {error}")
        return 1

    except json.JSONDecodeError as error:
        print(f"\nInvalid JSON record: {error}")
        return 1

    except (OSError, ValueError) as error:
        print(f"\nProducer error: {error}")
        return 1

    finally:
        # Close the connection if initialized
        if producer is not None:
            producer.close()
            print("Kafka producer closed.")


# ---------------- Entry Point ----------------
if __name__ == "__main__":
    raise SystemExit(main())