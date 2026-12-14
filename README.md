# ReviewLens

AI-powered customer feedback intelligence platform for analyzing product reviews, extracting feature-level sentiment, identifying recurring complaints, and discovering emerging customer feedback patterns.

## Project Overview

ReviewLens combines Big Data technologies, Natural Language Processing (NLP), probabilistic data structures, and Large Language Models (LLMs) to transform customer reviews into actionable product insights.

The system supports the following analytical hierarchy:

```text
Brand → Product Type → Product → Feature → Customer Opinions
```

## Dataset

**Source:** Amazon Reviews 2023 — Electronics Reviews and Product Metadata.

| Metric | Value |
|---|---:|
| Selected brands | 10 |
| Selected products | 50 |
| Products per brand | 5 |
| Selected reviews | 24,336 |
| Reviews per product | 300–500 |
| Historical period | 2007–2023 |
| Default replay rate | 3 reviews/sec |

The preparation pipeline generates:

- `data/processed/products.jsonl` — Product catalog with 16 fields.
- `data/processed/reviews_selected.jsonl` — Chronologically sorted reviews with 11 fields.

## System Architecture

Amazon Reviews and Product Metadata
|
Scala Spark Data Preparation
|
+---------+-------------------+
|                             |
products.jsonl            reviews_selected.jsonl
|                             |
|                     Python Kafka Producer
|                             |
|                           Kafka
|                             |
|             +---------------+---------------+
|             |                               |
|     KafkaStreamConsumer               EventTimeStream
|     Parsing and Validation         Parsing and Validation
+---> Metadata Enrichment                     |
|                       Windows and Watermark
NLP Processing                        |
|                       Rating Aggregations
MongoDB Reviews and Feedback               |
|                     MongoDB review_windows
|                               |
+---------------+---------------+
|
Spark SQL / CMS / HLL
|
Incremental LLM Reports
|
Streamlit Dashboard

The integrated ingestion path runs through MongoDB Atlas. Spark SQL exports exact feedback counts. The local Ollama job uses them to generate versioned overall product reports. The Streamlit dashboard is a downstream consumer.

## Technology Stack

| Component | Technology |
|---|---|
| Data preparation | Scala, Spark SQL, DataFrames |
| Data ingestion | Python, Apache Kafka 3.9.1 |
| Stream processing | Spark Structured Streaming 4.2.0 |
| NLP | T5, Amazon DistilBERT |
| Probabilistic analytics | Count-Min Sketch, HyperLogLog |
| Database | MongoDB Atlas |
| Reporting | Local Ollama with Qwen 3.5 4B |
| Dashboard | Streamlit |
| Infrastructure | Docker Compose |
| Development | Scala 2.13.18, sbt 1.11.7 |

## Getting Started

### 1. Install Dependencies

Ensure Python, a JDK, sbt, and Docker are installed. See the [verified NLP runtime](tasks/nlp_implementation.md#runtime-setup).

```bash
pip install -r requirements.txt
```

### 2. Configure the Environment

Create a local `.env` file using `.env.example` as a template.

Configure the dataset paths, Kafka topic, replay rate, MongoDB URI, and checkpoint location.

Scala applications require environment variables to be available in the process environment.

Do not commit credentials or the local `.env` file.

### 3. Prepare the Dataset

Follow the [Data Preparation](tasks/data_preparation.md) instructions to generate the product catalog and final review dataset.

### 4. Start Kafka

```bash
docker compose up -d kafka
```

```bash
docker exec reviewlens-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic reviews --partitions 3 --replication-factor 1
```

### 5. Start Spark Structured Streaming

```bash
sbt compile
```

Console mode:

```bash
sbt "runMain reviewlens.streaming.KafkaStreamConsumer reviews console latest"
```

Restore the [pinned model assets](tasks/nlp_implementation.md#restore-the-pinned-model-files) and make the local configuration available to the Spark process. On the Apple Silicon configuration used for integration testing, run:

```bash
set -a
. ./.env
set +a
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon \
  "Test / runMain reviewlens.streaming.KafkaStreamConsumer ${KAFKA_TOPIC:-reviews} mongodb latest"
```

### 6. Run the Producer

After the streaming application initializes, open another terminal.

Test with 30 reviews:

```bash
python producer/producer.py --limit 30
```

Replay the entire dataset:

```bash
python producer/producer.py
```

For isolated testing, use a dedicated Kafka topic, MongoDB collection pair, and checkpoint.

See the task documentation for detailed configuration and troubleshooting.

## Project Status

### Completed

- Metadata exploration, brand and product selection.
- Targeted review retrieval, cleaning, and validation.
- Final dataset preparation and schema definition.
- Python Kafka producer and Kafka integration.
- Spark Structured Streaming ingestion and validation.
- Broadcast stream–static metadata enrichment.
- Integrated NLP and MongoDB Atlas storage for enriched reviews and feedback.
- Configurable checkpoints and duplicate-prevention testing.
- Stateful event-time windows, watermarking, MongoDB window storage, and component-level performance evaluation.

### Event-Time Streaming Analytics

Run stateful product-level analytics using 90-day tumbling windows and a seven-day watermark.

```bash
sbt "runMain reviewlens.streaming.EventTimeStream reviews mongodb"
```

The consumer independently reads Kafka reviews and stores historical rating distributions in MongoDB's `review_windows` collection.

See [Event-Time Streaming Documentation](tasks/event_time_streaming.md) for configuration, experiments and performance results.

### Overall product reporting

After NLP ingestion, stop feedback writers, publish the exact Spark SQL feedback counts to MongoDB GridFS, then run the local Ollama reporting job. Keep writers stopped through reporting and use the same MongoDB source for both commands. `SPARKSQL_OUTPUT_PATH` applies only to the Spark export. The reporting job reads its statistics from GridFS.

```sh
sbt 'runMain reviewlens.analytics.SparkSQLAnalytics'
sbt 'runMain reviewlens.llm.LlmReportJob --once'
```

Reports use one representative sample per product snapshot, processed in sequential batches and published as one final version. See the [reporting guide](docs/llm_reporting.md) for configuration, dashboard queries, and isolated tests.

### In Progress and Next Steps

- Product catalog storage.
- Spark SQL and batch analytics.
- Count-Min Sketch and HyperLogLog evaluation.
- Streamlit dashboard.
- End-to-end performance evaluation.

## Validation Results

| Metric | Result |
|---|---:|
| Valid prepared reviews | 24,336 |
| Invalid or duplicate prepared reviews | 0 |
| Out-of-order prepared reviews | 0 |
| Unmatched product references | 0 |
| Streaming test reviews | 30 |
| Producer test throughput | 2.99 reviews/sec |
| Successfully enriched reviews | 30 |
| Enriched review fields | 13 |
| Unique stored MongoDB reviews | 30 |
| Duplicate documents after replay | 0 |

The integrated NLP and Atlas benchmark is reported separately in the [evaluation guide](docs/nlp_evaluation.md#integrated-mongodb-benchmark). Full-dataset streaming performance and downstream integration remain under development.

## Documentation

- [System Architecture](docs/architecture.md)
- [Data Schema](docs/data_schema.md)
- [Data Preparation](tasks/data_preparation.md)
- [Kafka Producer](tasks/kafka_producer.md)
- [Spark Structured Streaming](tasks/spark_streaming.md)
- [MongoDB Setup](tasks/mongodb_setup.md)

## Local NLP development

- [NLP implementation, setup and tests](tasks/nlp_implementation.md)
- [Audited evaluation and Kafka benchmark](docs/nlp_evaluation.md)

## Team

| Member | Responsibilities |
|---|---|
| Lana | Data preparation, Kafka, Spark Structured Streaming, metadata enrichment, and event-time processing |
| Sidra | NLP, feature extraction, sentiment analysis, normalization, and LLM reporting |
| Aya | MongoDB, Spark SQL, probabilistic data structures, and dashboard |
