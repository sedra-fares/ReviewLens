# ReviewLens

ReviewLens turns Amazon customer reviews into product and feature insights. It combines Kafka replay, Spark Structured Streaming, local NLP, exact and approximate Spark analytics, and local Ollama reporting. The Streamlit dashboard presents stored results from shared MongoDB Atlas.

[Overview](#project-overview) · [Architecture](#architecture) · [Dataset](#dataset-summary) · [Dashboard](#dashboard-overview) · [Setup](#setup-and-execution) · [Validation](#validation) · [Documentation](#documentation) · [Team](#team-contributions)

## Project overview

Product ratings give a quick indication of customer satisfaction. Reading the reviews is often necessary to understand which features customers value, which problems recur, and how ratings change over time. Reviewing thousands of comments manually makes those comparisons difficult across products and brands.

ReviewLens connects written reviews with their product metadata, extracts structured feedback, and makes the results available for exploration. The project also demonstrates how historical data can drive a reproducible streaming workload and how exact counts can serve as a reference for approximate analytics. Product reports summarize selected evidence while retaining the feedback IDs and snapshot used for each version.

The analytical hierarchy is **Brand → Product type → Product → Feature → Customer opinions**. General sentiment remains available for reviews whose feedback applies to the product as a whole.

## Key features

- **Dataset preparation and controlled replay.** Select products across brands, validate and chronologically order their reviews, and replay them through Kafka at a configurable rate.
- **Independent streaming views.** Enrich and classify reviews in one Spark consumer while a second tracks product rating distributions in event-time windows. Each consumer has its own checkpoint. Console and local JSON output modes support isolated development and evaluation.
- **Local feedback extraction.** Extract feature, opinion, and sentiment records with T5, normalize recurring feature names, and use DistilBERT for eligible general sentiment.
- **Exact and approximate analytics.** Compute exact feedback aggregates with Spark SQL. Compare CMS feature-frequency estimates and HLL distinct-customer estimates with exact counts.
- **Verified reporting.** Publish immutable reporting snapshots to GridFS and verify the selected snapshot before local Ollama reporting. Keep report versions and their linked issues in Atlas.
- **Interactive exploration and repeatable demos.** Browse the stored results in Streamlit. The demo runner coordinates preflight, ingestion, checkpoint verification, analytics publication, and optional reporting.

## Architecture

```text
Amazon Electronics metadata and reviews → Scala/Spark preparation → local JSONL
                                                        reviews → Python → Kafka
                                                                           ├─ KafkaStreamConsumer → local NLP → Atlas reviews + feedback
                                                                           └─ EventTimeStream → Atlas review_windows
Atlas feedback → Spark SQL / CMS / HLL → Atlas GridFS dashboard artifacts
Spark SQL → immutable GridFS snapshot → verification → local Ollama → Atlas reports + issues
Local product catalog + Atlas data and artifacts → Streamlit dashboard
```

Both Spark consumers read Kafka independently and maintain separate checkpoints. The NLP consumer joins the local product catalog, extracts feature opinions and sentiment with T5, and uses Amazon DistilBERT for eligible general feedback. The event-time consumer aggregates product ratings in 90-day windows with a seven-day watermark.

Spark SQL produces exact feedback counts. Count-Min Sketch (CMS) estimates feature frequencies and HyperLogLog (HLL) estimates distinct customers. The batch jobs publish dashboard CSVs to the default GridFS bucket. Spark SQL also publishes a UUID-scoped reporting snapshot in `spark_sql_snapshots`. The manifest records part checksums and the feedback fingerprint. The reporting runner verifies the exact snapshot before one-shot reporting. Ollama runs locally, and Atlas stores product report versions and linked issues.

The [architecture guide](docs/architecture.md) describes data contracts, checkpoints, and component validation.

## Technology stack

| Component | Technology |
|---|---|
| Data retrieval and preparation | Python 3.11, Hugging Face Datasets, Scala 2.13.18, Apache Spark 4.2.0 |
| Replay and message broker | kafka-python 3.0.13, Apache Kafka 3.9.1 in Docker Compose |
| Stream processing | Spark Structured Streaming and the Spark Kafka connector |
| Feature and sentiment inference | T5 via ONNX Runtime and Amazon DistilBERT via Spark NLP 7.0.1 |
| Batch analytics | Spark SQL, Count-Min Sketch, HyperLogLog |
| Shared storage and artifact publication | MongoDB Atlas and GridFS |
| Product reporting | Local Ollama with Qwen 3.5 4B |
| Dashboard | Streamlit, pandas, and Altair |
| Build and orchestration | sbt 1.11.7, Bash, Python |

## Dataset summary

The [data preparation workflow](tasks/data_preparation.md) joins Amazon Reviews 2023 Electronics reviews with product metadata by `parent_asin`. It selects five products of different types per brand, targeting 300–500 valid written reviews per product. Preparation preserves original review timestamps and exports a local product catalog and a chronologically sorted replay dataset.

| Measure | Final dataset |
|---|---|
| Source | [Amazon Reviews 2023](https://amazon-reviews-2023.github.io/), Electronics reviews and product metadata |
| Brands | 10 |
| Products | 50, with five per brand |
| Targeted reviews retrieved before final selection | 47,079 |
| Reviews selected for replay | 24,336 |
| Selected reviews per product | 324–500 observed, averaging 486.72 |
| Historical period | February 2007–April 2023 |
| Default replay rate | 3 reviews per second |

The selected brands are Amazon Basics, Apple, ASUS, Fintie, Logitech, Samsung, SanDisk, Sony, TP-Link, and UGREEN. The selection favors products with enough written reviews for comparison, so the dataset represents the selected products rather than the full Electronics category.

## Dashboard overview

| Page | What it shows |
|---|---|
| **Brands Explorer** | Browse the product catalog by brand and see the number of products available under each brand. |
| **Brand Overview** | See product, review, and feedback counts, view the brand rating summary, and select a product for a closer look. |
| **Product Intelligence** | Explore product metadata, review and feedback totals, recurring features, sentiment by feature or feedback type, sentiment trends, and rating distributions from stored 90-day windows. Compare CMS and HLL estimates with exact counts and read the latest stored AI Product Report, including linked issues and recommendations. |

The dashboard combines the local product catalog with existing Atlas records and GridFS outputs. Its [setup guide](dashboard_v2/ReadME.md) lists the required collections and access settings.

## Setup and execution

### Dataset and model restoration

Restore or prepare `data/processed/products.jsonl` and `data/processed/reviews_selected.jsonl`. For the runner, restore the approved 60-review subsets under `data/demo/` using the [demo asset guide](docs/live_demo.md#restore-local-inputs). Restore the pinned T5 graphs, tokenizer, and Amazon sentiment model from the approved private team archive using the [NLP setup guide](tasks/nlp_implementation.md#restore-the-pinned-model-files). Run `shasum -a 256 -c docs/runtime-assets.sha256` from the repository root to compare restored files with the verified local copies. The datasets, model weights, and private archives are outside Git.

### Dashboard only

With Python 3.11, the restored product catalog, and authorized read access to the shared Atlas database, run from the repository root:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
cp -n .env.example .env
```

Set `MONGODB_URI` in `.env` to your own authorized connection and use the shared `reviewlens` database. Then run:

```sh
python -m streamlit run dashboard_v2/app.py
```

Open `http://localhost:8501`. The dashboard reads existing Atlas data and the local catalog. See the [dashboard guide](dashboard_v2/ReadME.md) for configuration and dependencies.

### Full pipeline

1. Install Python 3.11, JDK 17, sbt, and Docker Compose. Start the Docker daemon. Create the virtual environment and configure `.env` as above. Restore the datasets and NLP assets.
2. On Apple Silicon, select the verified JVM with `export JAVA_HOME=$(/usr/libexec/java_home -v 17)` and `export PATH="$JAVA_HOME/bin:$PATH"`. If reporting is enabled, start Ollama locally and install the configured `qwen3.5:4b-q4_K_M` model.
3. Choose an approved demo dataset unused in the shared database. Coordinate access with other writers and run preflight. For example:

   ```sh
   scripts/run-demo.sh demo --check
   ```

4. After preflight passes, run the selected dataset once:

   ```sh
   scripts/run-demo.sh demo
   ```

The runner starts local Kafka when needed, starts both Spark consumers, replays 60 reviews, verifies both committed offsets and Atlas records, and runs CMS, HLL, and Spark SQL in that order. It checks the dashboard publications and verifies the Spark SQL reporting snapshot before reporting with a threshold of 100 new feedback records per product. `--skip-llm` skips reporting while retaining snapshot verification.

See the [demo runbook](docs/live_demo.md) for datasets, recovery, and log locations. The [NLP](tasks/nlp_implementation.md#run-the-integrated-pipeline), [event-time](tasks/event_time_streaming.md), and [reporting](docs/llm_reporting.md) guides cover individual stages. The historical runner is specific to the original 1,000-review resume boundary.

**Platform support.** The integrated pipeline was verified on macOS ARM64 with Eclipse Adoptium Java 17.0.20 and Spark NLP Silicon 7.0.1. The earlier Windows/JDK 21 verification covered preparation and streaming enrichment. The full pipeline remains unverified on native Windows, Linux/WSL, x64, Java 21, and distributed Spark. The live runners use POSIX process controls, and the historical live runner uses macOS `caffeinate`.

## Validation

| Scope | Result |
|---|---|
| Historical baseline | 24,336 reviews, 28,162 feedback records, 1,393 event-time windows, and 50 products across 10 brands |
| Backup integration | 60 additional reviews, 65 additional feedback records, and two additional event-time windows. Both checkpoints committed offset 60. |
| Backup analytics and verification | Following manual recovery, CMS, HLL, Spark SQL, and GridFS publication succeeded. Snapshot `bce36c27-d43f-43e9-903b-93dd6cf248e2` was verified. |
| Backup reporting | 49 products already processed, one with insufficient new feedback, zero committed reports, and zero failures. |

The backup test required manual recovery after integration bugs. It verified the recovered workflow and reporting eligibility checks. The [demo results](docs/live_demo.md#backup-integration-validation), [historical reporting audit](docs/llm_reporting.md#full-historical-production-run-on-13-december-2026), [event-time validation](tasks/event_time_streaming.md#full-historical-dataset-execution), and [NLP evaluation](docs/nlp_evaluation.md) provide the run boundaries and supporting results.

## Repository structure

```text
src/main/       Scala preparation, streaming, NLP, analytics, storage, and reporting
src/test/       Regression tests, synthetic fixtures, and benchmark entry points
data_download/  Targeted review retrieval for dataset preparation
producer/       Kafka replay producer
dashboard_v2/   Streamlit application, reusable components, and visual assets
scripts/        Demo and historical runners, plus offline runner tests
tools/          Model export helpers and evaluation tooling
docs/           Architecture, data contracts, runbooks, evaluation, and asset checksums
tasks/          Component setup, experiments, and integration records
project/        sbt build configuration
```

## Documentation

| Topic | Guides |
|---|---|
| System design and data contracts | [Architecture](docs/architecture.md), [data schema](docs/data_schema.md) |
| Dataset selection and validation | [Data preparation](tasks/data_preparation.md), [runtime asset checksums](docs/runtime-assets.sha256) |
| Replay and streaming | [Kafka producer](tasks/kafka_producer.md), [Spark streaming](tasks/spark_streaming.md), [event-time streaming](tasks/event_time_streaming.md) |
| NLP and evaluation | [NLP implementation and model restoration](tasks/nlp_implementation.md), [NLP evaluation](docs/nlp_evaluation.md) |
| Storage and reporting | [MongoDB Atlas setup](tasks/mongodb_setup.md), [GridFS snapshots and LLM reporting](docs/llm_reporting.md) |
| Demo and dashboard | [Demo operations and recovery](docs/live_demo.md), [dashboard setup](dashboard_v2/ReadME.md) |

## Team contributions

| Member | Responsibilities |
|---|---|
| Lana Khdair | Metadata-driven product selection, targeted review retrieval, Scala/Spark preparation and validation, Kafka producer, streaming enrichment, event-time processing, and the dashboard v2 redesign and MongoDB-backed views. |
| Sidra Faris | Contributed to Scala data preparation and integrated the enriched product metadata with NLP. Developed the local NLP pipeline, feature and sentiment extraction, feature normalization, and evaluation. Integrated NLP with the Spark consumer, implemented versioned LLM reporting and GridFS snapshot verification, and built the shell orchestration for demo and historical runs. Contributed sentiment, event-time, and report dashboard views. |
| Aya | MongoDB Atlas setup and initial storage integration, Spark SQL analytics, CMS and HLL with exact-count evaluation, dashboard GridFS publication, and the original Streamlit dashboard and analytics views. |
