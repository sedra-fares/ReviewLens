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

The files are Git-ignored and must already be present. Window starts are March 24 and June 22, 2023 at 00:00 UTC. Each run uses the shared Atlas `reviewlens` database with `reviews`, `feedback`, and `review_windows`. Coordinate exclusive access with other ingestion and analytics writers. The lock covers this checkout. Atlas checks detect collisions and historical window changes but cannot reserve a review or window across hosts.

## Prerequisites

Install the project Python requirements in `.venv` or point `REVIEWLENS_PYTHON` at that environment. Use the existing `.env` for Atlas, Kafka, paths, and model configuration. Exported settings take precedence. Docker and Compose must be available, with the Docker daemon running. The runner starts the local Kafka service if the configured local broker is down. It leaves the broker running.

Use sbt and the existing [NLP model assets and runtime setup](../tasks/nlp_implementation.md#runtime-setup). On macOS ARM64 the runner defaults to the verified Silicon artifact and JDK 17. The standard build uses the default Spark NLP artifact. Set `REVIEWLENS_DEMO_NLP_PROFILE=standard` to select it explicitly. The standard profile accepts JDK 17 or 21. The platform-specific NLP verification in the project documentation applies to the Silicon setup.

The runner requires GridFS-enabled CMS, HLL and Spark SQL publishers that preserve previous artifacts. This branch has CSV-only jobs. Remote main adds GridFS upload, but its publisher deletes previous files before upload, so the runner also blocks that implementation before Kafka replay. Once a compatible publisher is integrated, each stage must publish new GridFS files that match its run-local CSV output.

Reporting also requires local Ollama, its configured model, and an effective `LLM_MIN_NEW_FEEDBACK=100`. The runner preserves the reporting job’s configuration and does not pass `--include-small`. The current Scala job uses one threshold for both initial and incremental reports, and still reads the Spark SQL CSV snapshot. If the team needs distinct eligibility rules or a GridFS statistics reader, those changes belong to reporting. `--skip-llm` skips reporting only.

## Outputs and failure recovery

Each approved run creates one fresh, single-partition Kafka topic and two fresh Spark checkpoints. After both queries start, the existing producer sends exactly 60 reviews at three per second. Both consumers must commit the acknowledged offsets before the runner verifies the Atlas records, linked feedback, rating bins, and historical-window fingerprints. Analytics run in order, followed by optional one-shot reporting. The report job can process any eligible product in the shared snapshot. Its output separates committed reports, eligibility skips, and unresolved work.

The private `target/demo-run/demo-*` directory contains the staged data, logs by process, timings in `stages.log`, checkpoints, and analytics exports. Timeouts can be set with `REVIEWLENS_DEMO_<STAGE>_SECONDS` for `KAFKA`, `READY`, `PRODUCER`, `DRAIN`, `ANALYTICS`, and `LLM`.

On Ctrl+C or failure, the runner stops only the process groups it started and preserves run artifacts. No records, topics, or checkpoints are rolled back. A failed or interrupted producer may have published some reviews. Inspect the logs, committed offsets, and Atlas before any recovery. Never rerun that dataset to complete a partial replay. If cleanup retains `target/demo-run/active.lock`, confirm all owned processes have exited before clearing it.
