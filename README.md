# ReviewLens

ReviewLens turns Amazon customer reviews into product and feature insights. It combines Kafka replay, Spark Structured Streaming, local NLP, exact and approximate Spark analytics, and local Ollama reporting. The Streamlit dashboard presents stored results from shared MongoDB Atlas.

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

| Layer | Technology |
|---|---|
| Data preparation and stream processing | Scala 2.13.18, sbt 1.11.7, Spark 4.2.0 |
| Replay and broker | Python 3.11, kafka-python 3.0.13, Kafka 3.9.1 in Docker Compose |
| Local inference | T5 via ONNX Runtime, Amazon DistilBERT via Spark NLP, Qwen 3.5 4B via Ollama |
| Shared storage and dashboard | MongoDB Atlas, GridFS, Streamlit |

The [architecture guide](docs/architecture.md) describes data contracts, checkpoints, and component validation.

## Dataset and local assets

The [data preparation workflow](tasks/data_preparation.md) selects 50 products across 10 brands from Amazon Reviews 2023 Electronics. It selects 300–500 reviews per product, preserves original timestamps, and writes a chronologically sorted 24,336-review dataset and a separate product catalog.

Restore or prepare `data/processed/products.jsonl` and `data/processed/reviews_selected.jsonl`. For the runner, restore the approved 60-review subsets under `data/demo/` using the [demo asset guide](docs/live_demo.md#restore-local-inputs). Restore the pinned T5 graphs, tokenizer, and Amazon sentiment model from the approved private team archive using the [NLP setup guide](tasks/nlp_implementation.md#restore-the-pinned-model-files). Run `shasum -a 256 -c docs/runtime-assets.sha256` from the repository root to compare restored files with the verified local copies. The datasets, model weights, and private archives are outside Git.

## Dashboard only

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

## Full pipeline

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

## Team contributions

| Member | Responsibilities |
|---|---|
| Lana | Dataset preparation, Kafka producer, Spark streaming, metadata enrichment, and event-time processing |
| Sidra | NLP, feature extraction, sentiment analysis, normalization, and LLM reporting |
| Aya | MongoDB Atlas integration, Spark SQL, probabilistic analytics, and Streamlit dashboard |
