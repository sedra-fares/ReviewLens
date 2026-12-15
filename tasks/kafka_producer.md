# ReviewLens — Kafka Python Producer

## 1. Objective

Implement a Python Kafka producer that simulates real-time customer review streaming by replaying historical Amazon Electronics reviews at a configurable rate.

The producer preserves the original review schema and timestamps for downstream Spark Structured Streaming processing.

## 2. Data Flow

```text
Metadata-Driven Data Preparation
              |
     reviews_selected.jsonl
              |
     Python Kafka Producer
              |
            Kafka
              |
   Spark Structured Streaming
              |
    Validation and Enrichment
              |
        MongoDB Atlas
```

Product metadata is loaded separately by Spark from `products.jsonl`.

## 3. Technologies

| Technology | Purpose |
|---|---|
| Python | Producer implementation |
| Apache Kafka 3.9.1 | Event streaming |
| Docker Compose | Kafka infrastructure |
| kafka-python 3.0.13 | Python Kafka client |
| python-dotenv | Environment configuration |
| JSONL | Dataset storage format |

## 4. Prepared Dataset

**Input:** `data/processed/reviews_selected.jsonl`

| Metric | Value |
|---|---:|
| Selected brands | 10 |
| Selected products | 50 |
| Products per brand | 5 |
| Selected reviews | 24,336 |
| Reviews per product | 300–500 |
| Fields per review | 11 |
| Invalid reviews | 0 |
| Duplicate review IDs | 0 |
| Out-of-order records | 0 |
| Unmatched product references | 0 |

Reviews cover February 2007 to April 2023 and are sorted globally by their original timestamps, followed by `review_id`.

The producer preserves the original review fields without adding product metadata. Spark adds `brand` and `product_type` during streaming enrichment.

See [Data Preparation](data_preparation.md) and [Data Schema](../docs/data_schema.md) for additional details.

## 5. Kafka Configuration

Kafka runs in a single Docker container using KRaft mode without ZooKeeper.

| Parameter | Value |
|---|---|
| Docker image | apache/kafka:3.9.1 |
| Container name | reviewlens-kafka |
| Bootstrap server | 127.0.0.1:9092 |
| Main topic | reviews |
| Enrichment test topic | reviews_enrichment_test |
| Main topic partitions | 3 |
| Enrichment test partitions | 1 |
| Replication factor | 1 |
| Persistent volume | kafka_data |
| Automatic topic creation | Disabled |

Reviews from different brands and products are published to a shared topic.

Using `parent_asin` as the message key routes reviews belonging to the same parent product to the same partition under a stable partition configuration.

## 6. Producer Implementation

**File:** `producer/producer.py`

| Function | Responsibility |
|---|---|
| `read_reviews()` | Reads JSONL records individually using a generator |
| `create_producer()` | Initializes the Kafka producer |
| `replay_reviews()` | Publishes reviews at a controlled rate |
| `main()` | Handles execution, arguments, statistics, errors, and cleanup |

### Message Format

- Key: `parent_asin`.
- Value: Complete 11-field review serialized as JSON.
- Destination: Configured Kafka topic.

### Delivery Configuration

- `acks="all"`: Waits for acknowledgment from all in-sync replicas.
- `retries=3`: Retries temporary sending failures.
- `enable_idempotence=True`: Prevents duplicate records caused by producer retries.
- Synchronous delivery confirmation ensures acknowledgment before proceeding.

### Controlled Replay

The producer calculates the replay interval from the configured reviews-per-second value.

It uses `time.monotonic()` to measure elapsed time and adjusts the sleep duration accordingly.

The optional `--limit` argument uses `itertools.islice()` to avoid reading unnecessary records.

The existing producer implementation supports the final dataset through environment configuration without requiring source code changes.

## 7. Setup and Execution

Run all commands from the project root.

### Install Dependencies

```powershell
pip install -r requirements.txt
```

### Environment Configuration

Create `.env` from `.env.example` if it does not already exist.

```dotenv
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092
KAFKA_TOPIC=reviews
PRODUCER_DATA_PATH=data/processed/reviews_selected.jsonl
PRODUCER_REVIEWS_PER_SECOND=3
```

The local `.env` file must not be committed to Git.

### Start Kafka

```powershell
docker compose up -d kafka
```

### Create Kafka Topics

Main topic:

```powershell
docker exec reviewlens-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic reviews --partitions 3 --replication-factor 1
```

Enrichment testing topic:

```powershell
docker exec reviewlens-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic reviews_enrichment_test --partitions 1 --replication-factor 1
```

### Run the Producer

For isolated testing, set `KAFKA_TOPIC=reviews_enrichment_test` in `.env`.

```powershell
python producer/producer.py --limit 30
```

For full dataset replay, configure the main topic and run:

```powershell
python producer/producer.py
```

### Verify Published Messages

```powershell
docker exec reviewlens-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic reviews_enrichment_test --from-beginning --max-messages 10
```

Check partition offsets:

```powershell
docker exec reviewlens-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic reviews_enrichment_test
```

## 8. Error Handling

The producer handles Kafka connection errors, invalid JSON records, missing datasets, invalid replay rates, and manual interruptions.

The producer connection is closed after normal execution or handled failures when initialized.

| Exit Code | Meaning |
|---|---|
| 0 | Successful execution |
| 1 | Handled producer or Kafka error |
| 2 | Invalid command-line arguments |
| 130 | User interruption |

## 9. Testing Results

### Producer Functionality

Previously completed functionality tests include:

- Kafka connectivity and topic persistence.
- Message production and consumption.
- Schema and product key verification.
- Chronological dataset ordering.
- Invalid replay limits and connection failures.
- Graceful interruption and controlled replay.

### Final Dataset Integration Test

| Metric | Result |
|---|---|
| Dataset | reviews_selected.jsonl |
| Kafka topic | reviews_enrichment_test |
| Configured rate | 3 reviews/sec |
| Published reviews | 30 |
| Actual duration | 10.02 seconds |
| Actual throughput | 2.99 reviews/sec |
| Delivery success rate | 100% |
| Partition | 0 |
| Message offsets | 0–29 |

All 30 published reviews were successfully consumed, enriched by Spark, and stored in MongoDB.

Reprocessing the same Kafka messages produced no additional MongoDB review documents.

## 10. Replay Rate Evaluation

| Replay Rate | Estimated Full Dataset Duration |
|---|---|
| 3 reviews/sec | 2h 15m 12s |
| 5 reviews/sec | 1h 21m 7s |
| 7 reviews/sec | 57m 57s |
| 10 reviews/sec | 40m 34s |

These are theoretical replay durations for 24,336 reviews, excluding additional overhead.

Three reviews per second was the nominal rate in the historical integration. The recorded measurements cover specific workloads and do not establish maximum sustainable throughput.

## 11. Known Limitations

- The single Kafka broker does not provide broker-level fault tolerance.
- Restarting the producer begins replay from the start of the dataset.
- Producer idempotence does not prevent duplicates across independent replay executions.
- Kafka guarantees ordering within partitions, not across the entire topic.
- Synchronous delivery prioritizes reliability over maximum throughput.
- Some malformed configuration values may cause errors before the main exception handler executes.
- The [historical run](../docs/llm_reporting.md#full-historical-production-run-on-13-december-2026) measured full-dataset replay at the configured rate. Maximum sustainable integrated throughput is unverified.

## 12. Integrated pipeline

**Status: Completed and tested.**

The producer successfully integrates with Kafka, Spark Structured Streaming, product metadata enrichment, and MongoDB storage.

Kafka supplies both the [NLP and enrichment consumer](spark_streaming.md) and the independent [event-time consumer](event_time_streaming.md). The [demo runner](../docs/live_demo.md) coordinates startup and verifies both committed offsets.

See [Spark Structured Streaming](spark_streaming.md) for integration details.