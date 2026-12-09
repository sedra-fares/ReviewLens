# ReviewLens

AI-powered customer feedback intelligence platform for analyzing product reviews, detecting recurring issues, and discovering emerging customer problems.

## Project Overview

ReviewLens processes customer reviews using Big Data technologies and NLP to identify sentiment, match reviews to known issues, and discover potential new issues.

## Planned Technologies

- Python
- Apache Kafka
- Apache Spark (SQL, DataFrames, Structured Streaming)
- MongoDB
- Spark NLP, DJL Tokenizers and ONNX Runtime Java
- Streamlit
- Docker
- Scala 2.13.18
- Java 21
- sbt 1.11.7

## Project Status

### Completed
- Dataset exploration, cleaning and validation.
- Review schema definition.
- Python Kafka Producer.
- Kafka integration and message production testing.
- Spark Structured Streaming integration with Kafka.
- JSON schema parsing and basic review validation.
- Streaming integration testing.
- Scala feedback enrichment with T5 AOS and conditional Amazon DistilBERT.

### Next Steps
- Event-time processing, windows and watermarks.
- Periodic LLM product reports and emerging-issue review.
- MongoDB integration.
- Spark SQL and batch analytics.
- Probabilistic data structures.
- Streamlit dashboard.

## Local NLP development

- [NLP architecture](docs/nlp_architecture.md) and [feedback schema](docs/schemas/unified_feedback.schema.json)
- [Local setup and model restoration](docs/nlp_setup.md)
- [Audited 900-review evaluation and reproduction](docs/nlp_evaluation.md)
- [Kafka benchmark and sustainable producer rate](docs/nlp_performance.md)
- [NLP change justification and integration notes](docs/nlp_change_summary.md)

## Team

- Lana
- Sidra
- Aya