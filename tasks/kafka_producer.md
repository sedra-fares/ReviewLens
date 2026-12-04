# ReviewLens — Kafka Python Producer

## 1. Overview

The Python producer simulates a real-time stream of Amazon product reviews by replaying historical reviews from the cleaned Electronics dataset into Apache Kafka at a configurable rate.

The published reviews will be consumed by Spark Structured Streaming for real-time processing and analysis.

## 2. Architecture

```text
Raw Amazon Reviews Dataset
          |
          v
Data Cleaning and Validation
          |
          v
Chronologically Sorted JSONL
          |
          v
Python Kafka Producer
          |
          v
Kafka Topic: reviews
          |
          v
Spark Structured Streaming
```

## 3. Technologies

| Technology | Purpose |
|---|---|
| Python | Producer implementation |
| Apache Kafka 3.9.1 | Event streaming |
| Docker Compose | Kafka infrastructure |
| kafka-python 3.0.13 | Python Kafka client |
| python-dotenv | Environment configuration |
| JSONL | Dataset storage format |

## 4. Dataset Preparation

The producer uses:

`data/processed/electronics_cleaned.jsonl`

Dataset statistics:

- Original reviews: 50,000
- Removed reviews: 9
- Valid cleaned reviews: 49,991
- Fields per review: 11
- Retention rate: 99.982%
- Out-of-order timestamp transitions after sorting: 0

Reviews are sorted by their original timestamps in ascending order during data cleaning to support event-time processing.

The producer preserves the original review timestamps and schema.

## 5. Kafka Configuration

Kafka runs in a single Docker container using KRaft mode without ZooKeeper.

| Parameter | Value |
|---|---|
| Docker image | apache/kafka:3.9.1 |
| Container name | reviewlens-kafka |
| Bootstrap server | 127.0.0.1:9092 |
| Main topic | reviews |
| Testing topic | reviews_test |
| Partitions per topic | 3 |
| Replication factor | 1 |
| Persistent volume | kafka_data |
| Automatic topic creation | Disabled |

Three partitions support parallel consumption. A replication factor of one is used because the development environment contains a single Kafka broker.

## 6. Environment Configuration

Create a local `.env` file using `.env.example` as a template.

```dotenv
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092
KAFKA_TOPIC=reviews
PRODUCER_DATA_PATH=data/processed/electronics_cleaned.jsonl
PRODUCER_REVIEWS_PER_SECOND=10
```

The local `.env` file should not be committed to Git.

## 7. Producer Implementation

The producer is implemented in `producer/producer.py`.

| Function | Responsibility |
|---|---|
| read_reviews() | Reads JSONL records individually using a generator. |
| create_producer() | Initializes and configures the Kafka producer. |
| replay_reviews() | Publishes reviews at a controlled rate. |
| main() | Handles arguments, execution, statistics, errors and cleanup. |

### Message Format

- Key: parent_asin
- Value: Complete review dictionary serialized as JSON.
- Destination: Configured Kafka topic.

Using `parent_asin` as the message key routes reviews belonging to the same parent product to the same partition under a stable partition configuration.

### Delivery Configuration

- `acks="all"`: Waits for acknowledgment from all in-sync replicas.
- `retries=3`: Retries temporary sending failures.
- `enable_idempotence=True`: Prevents duplicates caused by producer retries.
- Synchronous delivery confirmation: Waits for Kafka acknowledgment before proceeding.

### Controlled Replay

The replay interval is calculated from the configured number of reviews per second.

The producer uses `time.monotonic()` to measure elapsed time and adjusts the sleep duration accordingly.

The optional replay limit is implemented using `itertools.islice()` to avoid reading unnecessary records.

## 8. Setup Instructions

Run the following commands from the project root.

### Install Dependencies

```powershell
pip install -r requirements.txt
```

### Configure Environment

```powershell
Copy-Item .env.example .env
```

Prepare and validate the cleaned dataset using the data preparation scripts.

### Start Kafka

```powershell
docker compose up -d kafka
```

### Create the Main Topic

```powershell
docker exec reviewlens-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --if-not-exists --topic reviews --partitions 3 --replication-factor 1
```

### Create the Testing Topic

```powershell
docker exec reviewlens-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --if-not-exists --topic reviews_test --partitions 3 --replication-factor 1
```

## 9. Running the Producer

### Display Available Arguments

```powershell
python producer/producer.py --help
```

### Replay a Limited Number of Reviews

```powershell
python producer/producer.py --limit 100
```

### Replay the Entire Dataset

```powershell
python producer/producer.py
```

For development testing, set `KAFKA_TOPIC=reviews_test` in `.env`.

### Consume Published Messages

```powershell
docker exec reviewlens-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic reviews --from-beginning --max-messages 10
```

### Check Partition Offsets

```powershell
docker exec reviewlens-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:9092 --topic reviews
```

## 10. Error Handling

The producer handles Kafka errors, invalid JSON records, dataset availability errors, invalid replay rates and manual interruptions.

The Kafka producer connection is closed after normal execution or handled failures when it has been initialized.

| Exit Code | Meaning |
|---|---|
| 0 | Successful execution |
| 1 | Handled producer or Kafka error |
| 2 | Invalid command-line arguments |
| 130 | User interruption |

## 11. Testing Results

| Test | Result |
|---|---|
| Kafka connectivity | Passed |
| Topic persistence after container recreation | Passed |
| Message production | Passed |
| Message consumption | Passed |
| Message schema verification | Passed |
| Product key verification | Passed |
| Chronological dataset ordering | Passed |
| Invalid replay limit | Passed |
| Kafka connection failure | Passed |
| Graceful interruption | Passed |
| Controlled replay performance | Passed |
| Final replay limit regression test | Passed |

### Performance Test

| Metric | Result |
|---|---|
| Configured rate | 10 reviews/sec |
| Reviews published | 100 |
| Actual duration | 10.10 seconds |
| Actual throughput | 9.90 reviews/sec |
| Target throughput achieved | 99.0% |
| Confirmed delivery success rate | 100% |

Partition distribution for the 100-review test:

| Partition | Messages |
|---|---|
| 0 | 33 |
| 1 | 33 |
| 2 | 34 |

### Graceful Interruption Test

The producer was interrupted using Ctrl+C after successfully publishing 164 reviews.

All 164 messages were accounted for in Kafka, the producer connection was closed, and the process returned exit code 130.

## 12. Known Limitations

- The single-broker configuration does not provide broker-level fault tolerance.
- Restarting the producer begins replay from the start of the dataset.
- Producer idempotence does not prevent duplicates across independent replay executions.
- Kafka guarantees ordering within individual partitions, not across the entire topic.
- Synchronous delivery confirmation prioritizes simplicity and reliability over maximum throughput.
- Missing or malformed environment variables may cause errors before the main exception handler executes.
- The current Kafka listener configuration is intended for clients running on the host machine.
- Performance at higher replay rates has not yet been benchmarked.

## 13. Next Stage

Spark Structured Streaming integration has been implemented
and tested successfully.

The consumer reads Kafka messages, parses JSON records
using the agreed schema, and filters invalid reviews.

See [Spark Structured Streaming](spark_streaming.md)
for implementation and testing details.

The next stage is event-time processing, window-based
aggregations, and watermarking.