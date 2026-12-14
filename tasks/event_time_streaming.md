# Event-Time Processing and Stateful Streaming

## 1. Overview

Implemented stateful event-time analytics using Scala, Spark Structured Streaming, Kafka and MongoDB to analyze historical product rating trends, handle late-arriving reviews and manage aggregation state efficiently.

## 2. Implementation

- `EventTimeAnalytics.scala`: Analyzes the dataset's temporal distribution and compares window durations.
- `EventTimeStream.scala`: Consumes Kafka reviews, applies watermarking, performs window aggregations, persists results in MongoDB and collects performance metrics.

The event-time consumer operates independently of the main NLP consumer, reading from the same Kafka topic.

## 3. Window Selection

Three window durations were evaluated using the complete selected dataset of 24,336 reviews across 50 products.

| Metric | 7 days | 30 days | 90 days |
|---|---:|---:|---:|
| Non-empty windows | 11,140 | 3,803 | 1,393 |
| Average reviews/window | 2.18 | 6.40 | 17.47 |
| Median reviews/window | 2 | 5 | 14 |
| Windows with at least 10 reviews | 0.56% | 19.25% | 66.76% |

The 90-day window was selected because it provides better review coverage for historical product comparisons.

## 4. Configuration

| Parameter | Value | Purpose |
|---|---|---|
| Event time | `review_datetime` | Preserve historical timestamps |
| Grouping key | `parent_asin` | Product-level analytics |
| Tumbling window | 90 days | Improve review coverage |
| Watermark | 7 days | Handle late events and remove expired state |

## Full Historical Dataset Execution

**Execution date:** December 13, 2026

### Objective

Execute the event-time streaming pipeline on the complete prepared dataset and validate the correctness of the window aggregations stored in MongoDB Atlas.

### Execution Configuration

| Parameter | Value |
|---|---|
| Dataset | `reviews_selected.jsonl` |
| Total reviews | 24,336 |
| Distinct products | 50 |
| Kafka topic | `reviews_event_time_full` |
| Kafka partitions | 1 |
| Producer rate | 30 reviews/sec |
| Window type | Tumbling |
| Window duration | 90 days |
| Watermark delay | 7 days |
| Processing trigger | 5 seconds |
| Output mode | Update |
| Java version | 21.0.12.1 |
| MongoDB collection | `reviewlens.review_windows` |
| Checkpoint | `data/checkpoints/reviews_event_time_full_mongodb` |

### Performance Results

| Metric | Result |
|---|---:|
| Reviews produced | 24,336 |
| Producer execution time | 829.07 seconds |
| Actual producer throughput | 29.35 reviews/sec |
| Target throughput achieved | 97.83% |
| Final Kafka offset | 24,336 |
| Final Spark offset | 24,336 |
| Final consumer lag | 0 |
| Completed micro-batches | 40 |
| Final active window states | 11 |
| Final state memory usage | 1,600 bytes |

### Correctness Validation

MongoDB aggregation queries were executed to validate the persisted results.

| Validation | Expected | Actual | Status |
|---|---:|---:|---|
| Total reviews | 24,336 | 24,336 | PASS |
| Total window documents | 1,393 | 1,393 | PASS |
| Distinct products | 50 | 50 | PASS |
| Duplicate window IDs | 0 | 0 | PASS |
| Inconsistent rating distributions | 0 | 0 | PASS |
| Final consumer lag | 0 | 0 | PASS |

All rating distributions were checked to ensure that the sum of the five rating counts matched the review count within each window.

### Connection Failure and Recovery

During the initial execution, the streaming consumer encountered a MongoDB Atlas connection failure because the current public IP address was not included in the Atlas IP Access List.

The issue was resolved by authorizing the current IP address and restarting the consumer using the same Kafka topic and checkpoint.

The producer continued running during the connection failure. Kafka retained the incoming reviews, allowing Spark to recover and process the accumulated messages without restarting the producer or deleting the checkpoint.

After recovery, the consumer reached the final Kafka offset with zero remaining lag. The stored aggregate totals matched the expected dataset totals, and no duplicate window IDs were detected.

### Observations and Limitations

- Increasing the producer rate accelerated historical replay without changing the event-time window configuration.
- Some micro-batches exceeded the configured five-second trigger interval, particularly during startup and backlog processing.
- The remaining 11 active window states are expected because their windows had not expired according to the final watermark.
- Producer execution time does not represent total end-to-end execution time due to the initial connection failure.
- Aggregate totals, duplicate window IDs, and rating consistency were validated. An exact comparison of every individual window against an independent batch aggregation was not performed during this full dataset run.

### Conclusion

The full historical dataset was successfully replayed through Kafka, processed using Spark Structured Streaming, and persisted to MongoDB Atlas.

All planned validation checks passed. The historical baseline contained 1,393 event-time window documents representing 24,336 reviews across 50 products. The later [backup integration test](../docs/live_demo.md#backup-integration-validation) added two windows.

The collection is ready for downstream analytics and dashboard integration.