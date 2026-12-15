# Live demo runner

Run preflight before scheduling a demo.

```sh
scripts/run-demo.sh --check
scripts/run-demo.sh demo --check --skip-llm
```

`--check` alone validates all three files. Add a mode to check one file. The checks read Atlas and local configuration. They do not start services, create topics or checkpoints, or publish reports.

Live commands, for an approved run after preflight passes:

```sh
scripts/run-demo.sh demo
scripts/run-demo.sh discussion
scripts/run-demo.sh backup --skip-llm
```

| Mode | File under `data/demo/` | Product | Reviews per 90-day window |
|---|---|---|---|
| `demo` | `demo_reviews.jsonl` | Sony WH-1000XM4 | 34 / 26 |
| `discussion` | `discussion_reviews.jsonl` | Samsung Galaxy Watch 4 | 49 / 11 |
| `backup` | `backup_reviews.jsonl` | TP-Link Deco S4 | 47 / 13 |

Window starts are March 24 and June 22, 2023 at 00:00 UTC. Each run uses the shared Atlas `reviewlens` database with `reviews`, `feedback`, and `review_windows`. Coordinate exclusive access with other ingestion and analytics writers. The lock covers this checkout. Atlas checks detect collisions and historical window changes but cannot reserve a review or window across hosts.

## Restore local inputs

Restore the approved team copies of `data/demo/demo_reviews.jsonl`, `data/demo/discussion_reviews.jsonl`, and `data/demo/backup_reviews.jsonl`. The runner also needs `data/processed/products.jsonl` and `data/processed/reviews_selected.jsonl` to validate catalog coverage and exclude historical review IDs. The full catalog and selected reviews can be prepared through the [data preparation workflow](../tasks/data_preparation.md). Obtain the three demo subsets through the team's private handoff. Use the [runtime asset checksums](runtime-assets.sha256) to confirm exact file versions. The files stay outside Git.

Preflight checks the shared Atlas baseline and rejects existing review, feedback, or window collisions. Use an unused demo subset for a new run. After ingestion has completed for a subset, continue from the failed downstream stage using the existing Atlas data.

## Prerequisites

Install the project Python requirements in `.venv` or point `REVIEWLENS_PYTHON` at that environment. Use the existing `.env` for Atlas, Kafka, paths, and model configuration. Exported settings take precedence. Docker and Compose must be available, with the Docker daemon running. The runner starts the local Kafka service if the configured local broker is down. It leaves the broker running.

Use sbt and the existing [NLP model assets and runtime setup](../tasks/nlp_implementation.md#runtime-setup). On macOS ARM64 the runner defaults to the verified Silicon artifact and JDK 17. The standard build uses the default Spark NLP artifact. Set `REVIEWLENS_DEMO_NLP_PROFILE=standard` to select it explicitly. The standard profile accepts JDK 17 or 21. The full workflow is verified on macOS ARM64 with JDK 17 and Spark NLP Silicon. Windows/JDK 21 was used for earlier enrichment testing. The complete workflow remains unverified on Windows, Linux/WSL, x64, and Java 21. The runner uses Bash and POSIX process groups.

The runner requires CMS, HLL and Spark SQL publishers that upload replacement files before cleaning up prior dashboard artifacts for the same analytics name. Each stage must publish new GridFS files that match its run-local CSV output.

After Spark SQL succeeds, the runner verifies the reporting snapshot in GridFS using the UUID logged by that run. Reporting uses the verified UUID and requires local Ollama, its configured model, and an effective `LLM_MIN_NEW_FEEDBACK=100`. The threshold applies to both initial and incremental reports. `--skip-llm` still verifies the snapshot and skips the reporting job.

## Outputs and failure recovery

Each approved run creates one fresh, single-partition Kafka topic and two fresh Spark checkpoints. After both queries start, the existing producer sends exactly 60 reviews at three per second. Both consumers must commit the acknowledged offsets before the runner verifies the Atlas records, linked feedback, rating bins, and historical-window fingerprints. Analytics run in order, followed by optional one-shot reporting. The report job can process any eligible product in the shared snapshot. Its output separates committed reports, eligibility skips, and unresolved work.

The private `target/demo-run/demo-*` directory contains the staged data, logs by process, timings in `stages.log`, checkpoints, and analytics exports. Timeouts can be set with `REVIEWLENS_DEMO_<STAGE>_SECONDS` for `KAFKA`, `READY`, `PRODUCER`, `DRAIN`, `ANALYTICS`, and `LLM`.

On Ctrl+C or failure, the runner stops only the process groups it started and preserves run artifacts. No records, topics, or checkpoints are rolled back. A failed or interrupted producer may have published some reviews. Inspect the logs, committed offsets, and Atlas before any recovery. Never rerun that dataset to complete a partial replay. If cleanup retains `target/demo-run/active.lock`, confirm all owned processes have exited before clearing it.

## Backup integration validation

| Scope | Observed result |
|---|---|
| Historical baseline | 24,336 reviews, 28,162 feedback records, 1,393 event-time windows, 50 products across 10 brands |
| Backup ingestion | 60 additional reviews, 65 additional feedback records, and two additional event-time windows. Both streaming checkpoints committed offset 60. |
| Batch recovery | CMS, HLL, Spark SQL, and dashboard GridFS publication succeeded after recovery. |
| Reporting snapshot | GridFS snapshot `bce36c27-d43f-43e9-903b-93dd6cf248e2` was successfully verified. |
| One-shot reporting | 49 products already processed, one with insufficient new feedback, zero committed reports, and zero failures. |

The backup test required manual recovery after integration bugs in Kafka readiness, the CMS export path, and snapshot log parsing. The recovered run verified analytics publication, snapshot integrity, and reporting eligibility against the stored feedback. The reported pass generated zero new report versions. See the [historical reporting audit](llm_reporting.md#full-historical-production-run-on-13-december-2026) and [historical event-time validation](../tasks/event_time_streaming.md#full-historical-dataset-execution) for their independent run measurements.
