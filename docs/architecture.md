# ReviewLens system architecture

## 1. Project overview

ReviewLens processes Amazon Electronics feedback with Kafka, Scala, Spark Structured Streaming, and probabilistic data structures. The system combines streaming review processing with historical product analytics, periodic LLM reports, and product-owner review of emerging issues.

## 2. Data source and ingestion

The source is Amazon Reviews 2023 Electronics. The current prepared sample contains about 50,000 reviews. The Python Kafka producer replays prepared reviews as JSON at a configurable arrival rate. Kafka topics remain `reviews` and `reviews_test`. The event-time field is `review_datetime`, and Spark runs in UTC.

## 3. Scala streaming and NLP

Spark validates Kafka reviews, preserves their original fields and enriches each accepted review with grounded T5 feature opinions or conditional Amazon DistilBERT general sentiment. The current sink writes checkpointed local JSON batches. See the [NLP architecture](nlp_architecture.md) for model pins, routing, evidence offsets, identifiers and retry behavior.

## 4. Storage and analytics

The optional MongoDB sink stores original reviews keyed by review ID. Enriched feedback is currently written to local JSON. For future MongoDB feedback storage, upsert separate feedback records by deterministic feedback ID. Keep feature records and conditional general feedback separately attributable through the feedback type and model revision. General feedback represents the fallback slice and cannot stand in for a whole-cohort sentiment distribution.

Use Spark SQL and event-time windows for review counts, rating distributions, feature sentiment, and recurring complaints. Apply watermarks for late arrivals when stateful analytics are added. For complaint-frequency analytics, deduplicate the review and issue key as appropriate so several phrases from one reviewer do not inflate customer counts.

Count-Min Sketch will estimate complaint frequencies. HyperLogLog will estimate distinct customers reporting each issue. Compare approximate results with exact aggregations on equivalent inputs, tracking error, memory and wall time.

## 5. Periodic reports and emerging issues

Run a scheduled LLM reporting job over product and feature aggregates with evidence review IDs and representative text. Store immutable report versions with time window, generation timestamp and model/prompt version. Compare new periods against historical versions and propose emerging issues with supporting reviews. Product owners inspect evidence and approve, reject or revise proposed issues in the dashboard. Approved entries become part of the issue catalog.

The dashboard also presents product and review statistics, sentiment trends, approximate-versus-exact counts, report versions and pending decisions. MongoDB storage for enriched feedback, stateful analytics, LLM reporting and dashboard work are planned stages.

## 6. Team responsibilities

### Lana — Data Engineering

- Dataset exploration, preparation and schema definition.
- Python Kafka producer and integration.
- Spark Structured Streaming, event-time windows and watermarks.

### Sidra — NLP and Issue Detection

- T5 feature opinions, conditional Amazon sentiment and feature normalization.
- Model and output validation.
- LLM-based report evidence and emerging issue identification.

### Aya — Storage, Analytics and Dashboard

- MongoDB integration and Spark SQL analytics.
- Count-Min Sketch, HyperLogLog and comparison against exact calculations.
- Report version history, Streamlit dashboard and issue approval or rejection.

All team members collaborate on integration, testing and documentation.

## 7. Runtime and scope

Scala 2.13.18, Java 21, Spark 4.2.0, sbt 1.11.7 and Kafka 3.9.1 remain the project runtime. The demonstrated producer rate is 3 reviews per second on the measured Apple Silicon Kafka-to-JSON setup. Re-measure after adding MongoDB or changing the deployment hardware. Code and artifacts for BGE embeddings, Qdrant, vector similarity and clustering remain available as experiments outside the proposed production architecture.
