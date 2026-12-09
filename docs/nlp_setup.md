# Local NLP setup and asset restoration

Use Java 21, Scala 2.13.18, Spark 4.2.0 with Scala 2.13, and sbt 1.11.7. The verified Apple Silicon path uses Spark NLP Silicon 7.0.1, DJL Hugging Face Tokenizers 0.34.0, Jsoup 1.24.1 and ONNX Runtime Java 1.23.0. Standard x64 environments use the default Spark NLP artifact. Java 21 and Spark 4.2.0 fall outside the Spark NLP release's stated validation matrix. This repository has exercised the macOS ARM64 path. Use native x64 Java and Spark on Windows, or native Linux versions inside WSL, and run the smoke tests there. See the [Spark NLP installation guide](https://github.com/JohnSnowLabs/spark-nlp/blob/7.0.1/docs/en/install.md).

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
export PATH="$JAVA_HOME/bin:$PATH"
export SPARK_LOCAL_IP=127.0.0.1
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon compile
```

A local sbt test run forks a JVM with Spark's provided modules and the Log4j2 test configuration. Keep the targeted parser-combinators compatibility scheme. A thin `sbt package` deploy needs Spark and the external NLP runtime on its Spark classpath. For the downloader and Kafka producer, create a Python virtual environment and install `requirements.txt`. The review preparation workflow and Windows commands are described in the [data preparation task](../tasks/data_preparation.md). The expected cleaned example is `data/processed/electronics_cleaned.jsonl`, generated from the Amazon Electronics source. Restore or prepare it locally. It is also required for the historical Amazon casing/cohort test.

## Restore the pinned model files

Copy the models from the team's approved private archive, checking the stored hashes before inference. The default paths can be overridden as listed below. Preserve provenance, tokenizers, the exported prompt and metadata with the models. Store weights and datasets outside Git.

| Setting | Default local value |
|---|---|
| `REVIEWLENS_T5_GRAPHS` | `target/absa-study/final-t5-onnx` |
| `REVIEWLENS_T5_TOKENIZER` | `target/absa-study/opinion-aware/aspect-opinion-sentiment_AOS-triplet/tokenizer.json` |
| `REVIEWLENS_AMAZON_MODEL` | `target/sentiment-downloads/distilbert_base_uncased_finetuned_sentiment_amazon_en_5.2.0_3.0_1700338170740` |
| `REVIEWLENS_T5_THREADS` / `REVIEWLENS_T5_BATCH_SIZE` | 4 / 4 |
| `REVIEWLENS_NLP_MAX_BATCH_ROWS` / `REVIEWLENS_NLP_TRIGGER` | 32 / 1 second |
| `REVIEWLENS_KAFKA_BOOTSTRAP` / `REVIEWLENS_KAFKA_START` | 127.0.0.1:9092 / latest for a new checkpoint |
| `REVIEWLENS_NLP_OUTPUT` | `artifacts/live_nlp/<topic>` |
| `REVIEWLENS_STREAM_SINK` | `local-json` for NLP, or `mongodb` for [flat review storage](../tasks/mongodb_setup.md#3-spark-streaming-integration) |
| `REVIEWLENS_FEATURE_ALIASES` | Optional UTF-8 TSV of feature and alias |

The pinned graphs consist of `encoder.onnx`, `initial.onnx`, `step.onnx`, `metadata.json` and `prompt.json`. The T5 checkpoint and Amazon archive revision are recorded in [NLP architecture](nlp_architecture.md).

## Rebuild T5 assets or regenerate parity evidence

For model recovery, use the pinned local Hugging Face snapshot with its tokenizer. The Python export was verified with Python 3.11, PyTorch 2.8.0, ONNX 1.18.0 and Transformers 4.55.0. Use a dedicated environment. From the repository root:

```sh
export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1
export REVIEWLENS_T5_SOURCE_MODEL=/path/to/pinned/hugging-face-snapshot
export REVIEWLENS_T5_GRAPHS=/path/to/private/scratch/t5-graphs
python -m tools.model_preparation.export_final_t5_onnx
```

The exporter writes the FP32 graphs and runtime metadata, including the exact prompt. Use the pinned tokenizer JSON in the snapshot for `REVIEWLENS_T5_TOKENIZER`. Both Python tools accept `--model-dir` and `--output-dir` overrides.

Reference generation is a separate offline evaluation step. The full mode uses the frozen private `reference.jsonl` as a case manifest. It reuses only the case inputs and their order, then generates fresh token IDs and predictions. Use a separate output directory to preserve the frozen results.

```sh
python -m tools.evaluation.reference_final_t5 \
  --case-manifest /path/to/private/frozen/reference.jsonl \
  --output-dir /path/to/private/scratch/reference
```

For a smaller replay, use `--fixtures-only` with a separate output directory. It runs the 20 synthetic fixtures and needs only the pinned source model. The Scala T5 parity test reads `reference.jsonl` beside the graphs. Copy a verified reference file into a scratch graph directory for that test. When running the optional Python `--benchmark` on macOS or Linux, point `--output-dir` at the full generated reference and keep its measurements separate from the Kafka benchmark. The archived Amazon casing fixtures are at `artifacts/nlp_evaluation/sentiment_predictions.csv`. See the [audited evaluation](nlp_evaluation.md) for the distinct 900-review evidence workflow.

## Smoke and regression commands

```sh
export REVIEWLENS_AMAZON_MODEL=target/sentiment-downloads/distilbert_base_uncased_finetuned_sentiment_amazon_en_5.2.0_3.0_1700338170740
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon \
  'Test / runMain reviewlens.nlp.TextPreprocessorTest' \
  'Test / runMain reviewlens.nlp.FeedbackPipelineTest' \
  'Test / runMain reviewlens.nlp.NlpSmokeTest' \
  "Test / runMain reviewlens.nlp.sentiment.SentimentCaseTest $REVIEWLENS_AMAZON_MODEL" \
  "Test / runMain reviewlens.nlp.sentiment.SentimentStreamingTest $REVIEWLENS_AMAZON_MODEL" \
  'Test / runMain reviewlens.nlp.aos.T5ParityTest'
```

For an isolated Kafka consumer run, use an existing test broker and topic with a fresh output root. Set `REVIEWLENS_KAFKA_START=earliest` before the first run if the topic already has messages. The producer target for this local setup is `PRODUCER_REVIEWS_PER_SECOND=3`. See [NLP performance](nlp_performance.md) for the measured environment and limitations.

```sh
export REVIEWLENS_NLP_OUTPUT=artifacts/live_nlp/reviews_test
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon \
  'Test / runMain reviewlens.streaming.KafkaStreamConsumer reviews_test'
```

## Restore archived evaluation inputs

The private cleanup archive uses original relative paths under its `tree/` directory. Verify its `sha256.txt` from the archive root. Copy only the required inputs back into the matching repository paths. The separate `audited-900/` bundle contains the frozen workbook, saved predictions, judgments, audit inputs and score scripts in the expected layout. For score-only reproduction, point the documented command at a verified scratch copy of the private checkpoint. Use the finalized tools from the current checkout.
