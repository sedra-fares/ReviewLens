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
