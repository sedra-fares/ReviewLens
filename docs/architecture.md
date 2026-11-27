# ReviewLens — System Architecture

## 1. Project Overview

ReviewLens is an AI-powered customer feedback intelligence platform that processes customer reviews using big data technologies, natural language processing, semantic similarity search, and probabilistic data structures.

The system combines batch processing and simulated real-time streaming to identify customer sentiment, monitor known complaints, and discover potential new product issues.

## 2. Data Source

- Dataset: Amazon Reviews 2023 — Electronics.
- Initial dataset size: 20,000–50,000 reviews.
- Streaming simulation: Replay historical reviews at a configurable arrival rate.
- Kafka message format: JSON.

## 3. System Components

### 3.1 Data Preparation and Ingestion

- Load, explore, clean, and normalize the dataset.
- Define a consistent review schema.
- Replay prepared reviews using a Python Kafka producer.
- Publish review events to Kafka.

### 3.2 Spark Structured Streaming

- Consume review events from Kafka.
- Parse and validate incoming records.
- Integrate AI enrichment with the streaming pipeline.
- Perform event-time windowed aggregations.
- Apply watermarks to handle late-arriving events.
- Calculate streaming analytics and write results to MongoDB.

### 3.3 AI and Issue Detection

- Use a pretrained sentiment analysis model to classify reviews as positive, negative, or neutral.
- Generate review embeddings using Sentence Transformers.
- Use Qdrant to match complaint reviews against known issue categories.
- Group similar unclassified complaints to identify potential new issues.
- Use an LLM to suggest names for potential new issues.
- Store potential issues for human review.

### 3.4 Probabilistic Data Structures

- Count-Min Sketch (CMS): Estimate complaint frequencies by issue.
- HyperLogLog (HLL): Estimate the number of distinct customers reporting each issue.
- Compare approximate results against exact calculations using equivalent input data.
- Evaluate estimation error, memory usage, and execution time.

### 3.5 Storage

MongoDB stores:

- Processed and enriched reviews.
- Known issue categories.
- Potential new issue candidates.
- Streaming analytics.
- Batch analytics.
- Probabilistic structure evaluation results.

Qdrant stores embeddings required for semantic similarity search.

### 3.6 Batch Processing

Use Spark SQL and DataFrames to analyze historical and stored review data.

Expected analytics include:

- Review counts and average ratings per product.
- Sentiment distributions.
- Complaint frequencies.
- Distinct customers reporting issues.
- Exact calculations for CMS and HLL evaluation.

### 3.7 Dashboard

Use Streamlit to visualize:

- Product and review statistics.
- Sentiment distributions and trends.
- Known complaint frequencies.
- Potential new issues.
- CMS and HLL evaluation results.

The dashboard also supports approving or rejecting potential new issues.

Approved issues are added to the known issue catalog and indexed in Qdrant. Rejected issues are not added to the catalog.

## 4. Team Responsibilities

### Lana — Data Engineering

- Dataset exploration and preparation.
- Data cleaning and schema definition.
- Python Kafka producer.
- Kafka integration.
- Spark Structured Streaming.
- Event-time windows and watermarks.

### Sidra — AI and Issue Detection

- Sentiment analysis.
- Sentence Transformer embeddings.
- Qdrant integration.
- Known issue matching.
- Similarity-based grouping of unclassified complaints.
- LLM-based issue naming.

### Aya — Storage, Analytics and Dashboard

- MongoDB integration.
- Spark SQL and batch analytics.
- Count-Min Sketch and HyperLogLog.
- Approximate versus exact evaluation.
- Streamlit dashboard.
- Issue approval and rejection workflow.

All team members collaborate on integration, testing, documentation, and understanding the complete system.

## 5. Design Principles

- Maintain a modular Python codebase.
- Use shared data schemas and component interfaces.
- Keep configuration separate from implementation.
- Do not commit credentials or large datasets.
- Avoid unnecessary duplicate processing.
- Prioritize a working end-to-end pipeline before advanced features.
- Make the system reproducible through documented setup instructions.

## 6. Decisions Pending

The following decisions must be finalized during implementation planning:

- Python, Spark, and dependency versions.
- Kafka topic names.
- Streaming replay rate.
- Event-time strategy, window duration, and watermark delay.
- AI model selection.
- Similarity and issue discovery thresholds.
- AI enrichment integration strategy.
- MongoDB collection schemas.
- CMS and HLL parameters.
- Checkpointing and duplicate prevention strategy.

## 7. Architecture Status

This document defines the initial planned architecture. It will be updated as implementation decisions are finalized and tested.