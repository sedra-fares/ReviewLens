# NLP feedback implementation

ReviewLens extracts grounded opinions about product features from validated Kafka reviews. If T5 retains no feature opinion, eligible text can receive general binary sentiment from Amazon DistilBERT. MongoDB Atlas is the default operational sink for enriched reviews and feedback. Local JSON remains available for diagnostics.

## NLP workflow

```mermaid
flowchart LR
    K[Kafka reviews] --> S[Spark Structured Streaming]
    S --> P[Validate, enrich by parent ASIN, and preprocess text]
    P --> T[FP32 T5 feature and opinion generation]
    T --> G[Ground and validate feature opinions]
    G -->|At least one retained pair| N[Normalize feature names]
    G -->|No retained pair on an eligible review| D[Amazon DistilBERT general sentiment]
    N --> U[Unified review and feedback envelope]
    D --> U
    U --> M[Atlas reviews and feedback]
```

The Kafka consumer validates each review against the existing schema. In both NLP modes, its `foreachBatch` callback applies `FeedbackPipeline`, which preserves the original accepted review and preprocesses its text with Jsoup. Preprocessing removes recognized HTML and normalizes whitespace. The cleaned text retains negation, emojis, and technical punctuation. The active path assumes English. Inputs in other languages and code-heavy reviews can produce incomplete or spurious English outputs.

## Model choices and grounding

- T5 is the primary extractor because it supplies applicable features, opinions, and binary sentiments in the same output. The pinned `tafseer-nayeem/aspect-opinion-sentiment_AOS-triplet` revision is `e4fec879a129fd46de1c9822a7d8c25244781219`. The runtime uses the FP32 ONNX encoder, initial decoder, and cached decoder with the pinned DJL tokenizer and prompt. INT8 changed extracted opinions in validation. The runtime reuses model sessions, orders inputs by encoded length, and defaults to four ONNX threads and groups of four. The encoder budget is 512 tokens including the prompt. Greedy generation is capped at 250 tokens. Truncation can hide later opinions.
- Grounding requires a resolvable feature and opinion in the cleaned text and a positive or negative native label. It filters malformed records, neutral output, missing or unsupported targets, simple factual predicates, and duplicate records. Grounding recovers a repeated phrase only when a directly supported occurrence can be identified. A contrast guard excludes some expectations. Source grounding can still attach words to the wrong product or fail to preserve a qualifier. See [semantic evaluation](../docs/nlp_evaluation.md).
- `ReviewSentiment` loads the uncased English Amazon classifier `distilbert_base_uncased_finetuned_sentiment_amazon`, archive revision `en_5.2.0_3.0_1700338170740`. Amazon was selected for the general binary route after an archived comparison with other sentiment models and casing validation. Eligible nonblank reviews get this fallback only when T5 retains zero valid feature pairs. General feedback has a binary sentiment and null feature, opinion, and offset fields. It cannot express mixed sentiment or supply feature coverage. Failures stay visible in the T5 and fallback status fields. Reviews with no classified records still retain an envelope.

## Unified feedback data contract

The pipeline produces one internal envelope per accepted review. The local JSON sink serializes it, and the Atlas writer separates it into the [review and feedback collections](../docs/data_schema.md#84-mongodb-storage).

| Property | Type and meaning |
|---|---|
| `review` | Original review object, with the fields listed below. |
| `nlp_text` | String. The cleaned review body used for inference. |
| `extraction_status` | String. `classified`, `inference_failure`, or the unclassified T5 status. |
| `t5_status` | String. `feature_scored`, `insufficient_evidence`, `no_triplets`, `empty_text`, or `inference_failure`. |
| `fallback_status` | String. `not_run`, `scored`, or `inference_failure`. |
| `fallback_reason` | String or null. `t5_inference_failure`, `targetless_complaint`, `empty_preprocessed_text`, or `no_retained_feature_opinion`. |
| `input_truncated` | Boolean. Whether T5 used less than the full cleaned input. |
| `feedback` | Array of classified records, possibly empty. The exact record contract follows below. |

The nested original review requires strings `review_id`, `asin`, `parent_asin`, `user_id`, `title`, and `text`; integer `rating`; 64-bit integer `timestamp`; date-time string `review_datetime`; 64-bit integer or null `helpful_vote`; and boolean `verified_purchase`. The original review also includes the catalog's nonempty `brand` and `product_type`. Both fields are copied into each feedback record. Review timestamps and feedback event timestamps use Spark's UTC session.

Each envelope includes original accepted review fields, cleaned text, stage statuses, a truncation flag and classified records. Feature records preserve raw feature text, normalized feature, literal opinion evidence, model ID and revision, and UTF-16 half-open offsets into cleaned text. Feature names are lowercased with locale-independent rules and whitespace is collapsed before one exact alias lookup. The [bundled UTF-8 TSV](../src/main/resources/reviewlens/nlp/feature_aliases.tsv) supplies 42 aliases, including `battery life → battery`, `phone battery → battery` and `display → screen`. An unknown name uses its lowercased, whitespace-normalized form. The original extracted feature and evidence are preserved. General fallback records have no feature fields.

An external UTF-8 TSV replaces the bundled dictionary when `REVIEWLENS_FEATURE_ALIASES` is set. To add to the defaults, start with a copy of the bundled file. Use one alias and canonical name per line, separated by one tab, with no header. Blank lines and lines beginning with `#` are allowed. Both columns use the same case and whitespace rules as inference. Startup rejects invalid rows, conflicting normalized keys, and targets that are themselves alias keys, including self-mappings. The running process loads the map from its startup configuration. The new defaults apply to feedback processed with this version. Previously stored keys can remain mixed until a separate migration is planned.

Feature feedback IDs derive from review ID, parent ASIN, both source spans and polarity. General feedback IDs derive from review ID and general scope. The local JSON sink writes all inference chunks as Spark JSON with explicit nulls into one staging directory. It atomically publishes the batch directory after the last chunk. A retry skips a committed directory only for the matching checkpoint and Kafka source. Keep one active writer per output root and a separate checkpoint for each topic or configuration.

The following JSON Schema describes each element of the `feedback` array. It preserves the feature and general record constraints.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "ReviewLens unified classified feedback record",
  "type": "object",
  "required": ["feedback_id", "review_id", "parent_asin", "asin", "user_id", "event_timestamp", "feedback_type", "feature_raw", "feature_normalized", "opinion", "sentiment", "sentiment_model", "source_text", "nlp_text", "feature_start", "feature_end", "opinion_start", "opinion_end", "extraction_status", "fallback_reason", "model_version", "brand", "product_type"],
  "properties": {
    "feedback_id": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
    "review_id": {"type": "string"},
    "parent_asin": {"type": "string"},
    "asin": {"type": "string"},
    "user_id": {"type": "string"},
    "event_timestamp": {"type": "string", "format": "date-time"},
    "feedback_type": {"enum": ["feature", "general"]},
    "feature_raw": {"type": ["string", "null"]},
    "feature_normalized": {"type": ["string", "null"]},
    "opinion": {"type": ["string", "null"]},
    "sentiment": {"enum": ["positive", "negative"]},
    "sentiment_model": {"type": "string"},
    "source_text": {"type": "string"},
    "nlp_text": {"type": "string"},
    "feature_start": {"type": ["integer", "null"], "minimum": 0},
    "feature_end": {"type": ["integer", "null"], "minimum": 0},
    "opinion_start": {"type": ["integer", "null"], "minimum": 0},
    "opinion_end": {"type": ["integer", "null"], "minimum": 0},
    "extraction_status": {"const": "classified"},
    "fallback_reason": {"type": ["string", "null"]},
    "model_version": {"type": "string"},
    "brand": {"type": "string", "minLength": 1},
    "product_type": {"type": "string", "minLength": 1}
  },
  "if": {"properties": {"feedback_type": {"const": "general"}}},
  "then": {"properties": {
    "feature_raw": {"type": "null"}, "feature_normalized": {"type": "null"}, "opinion": {"type": "null"},
    "feature_start": {"type": "null"}, "feature_end": {"type": "null"}, "opinion_start": {"type": "null"}, "opinion_end": {"type": "null"},
    "fallback_reason": {"enum": ["t5_inference_failure", "targetless_complaint", "no_retained_feature_opinion"]}
  }},
  "else": {"properties": {
    "feature_raw": {"type": "string", "minLength": 1}, "feature_normalized": {"type": "string", "minLength": 1},
    "opinion": {"type": "string", "minLength": 1}, "feature_start": {"type": "integer"},
    "feature_end": {"type": "integer"}, "opinion_start": {"type": "integer"}, "opinion_end": {"type": "integer"},
    "fallback_reason": {"type": "null"}
  }},
  "additionalProperties": false
}
```

## Runtime setup

The verified integration used macOS ARM64, Eclipse Adoptium Java 17.0.20, Scala 2.13.18, Spark 4.2.0, sbt 1.11.7, Spark NLP Silicon 7.0.1, DJL Tokenizers 0.34.0, Jsoup 1.24.1 and ONNX Runtime Java 1.23.0. Use the test classpath for the local consumer and regressions because it supplies the provided Spark MLlib runtime.

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
export PATH="$JAVA_HOME/bin:$PATH"
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon compile 'Test / compile'
```

The build defaults to the standard Spark NLP artifact without the Silicon override. The integrated pipeline was not verified on x64, Windows, Linux/WSL, Java 21, or a distributed Spark deployment. A packaged deployment must supply Spark and the runtime jars. Install `requirements.txt` in a Python environment for the producer.

## Restore the pinned model files

Copy the models from the team's approved private archive, checking the stored hashes before inference. The default paths can be overridden as listed below. Preserve provenance, tokenizers, the exported prompt and metadata with the models. Store weights and datasets outside Git.

| Setting | Default local value |
|---|---|
| `REVIEWLENS_T5_GRAPHS` | `target/absa-study/final-t5-onnx` |
| `REVIEWLENS_T5_TOKENIZER` | `target/absa-study/opinion-aware/aspect-opinion-sentiment_AOS-triplet/tokenizer.json` |
| `REVIEWLENS_AMAZON_MODEL` | `target/sentiment-downloads/distilbert_base_uncased_finetuned_sentiment_amazon_en_5.2.0_3.0_1700338170740` |
| `REVIEWLENS_T5_THREADS` / `REVIEWLENS_T5_BATCH_SIZE` | 4 / 4 |
| `REVIEWLENS_NLP_MAX_BATCH_ROWS` / `REVIEWLENS_NLP_TRIGGER` | 32 / 1 second |
| `REVIEWLENS_KAFKA_BOOTSTRAP` / `REVIEWLENS_KAFKA_START` | Uses `KAFKA_BOOTSTRAP_SERVERS` unless overridden, then falls back to 127.0.0.1:9092. New checkpoints start at latest by default. |
| `REVIEWLENS_NLP_OUTPUT` | `artifacts/live_nlp/<topic>` |
| `REVIEWLENS_STREAM_SINK` | `mongodb` for integrated NLP and Atlas storage. Use `local-json` for local output. |
| `REVIEWLENS_FEATURE_ALIASES` | Optional path to a UTF-8 alias-to-canonical TSV that replaces the bundled dictionary |

The pinned graphs consist of `encoder.onnx`, `initial.onnx`, `step.onnx`, `metadata.json` and `prompt.json`. Restore the tokenizer JSON separately and keep the Amazon classifier's model file, `metadata/`, and `fields/` together. From the repository root, `shasum -a 256 -c docs/runtime-assets.sha256` verifies the default restored paths against the team copies. The manifest also covers the prepared datasets and three demo cohorts. Use the archive's manifest when restoring to alternate paths.

## Rebuild T5 assets

For model recovery, use the pinned local Hugging Face snapshot with its tokenizer. The Python export was verified with Python 3.11, PyTorch 2.8.0, ONNX 1.18.0 and Transformers 4.55.0. Use a dedicated environment. From the repository root:

```sh
export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1
export REVIEWLENS_T5_SOURCE_MODEL=/path/to/pinned/hugging-face-snapshot
export REVIEWLENS_T5_GRAPHS=/path/to/private/scratch/t5-graphs
python -m tools.model_preparation.export_final_t5_onnx
```

The exporter writes the cached FP32 graphs, metadata and prompt. Use the pinned tokenizer JSON in the snapshot for `REVIEWLENS_T5_TOKENIZER`. The exporter accepts `--model-dir` and `--output-dir`. The Scala regression uses four tracked synthetic parity cases. The full reference generator remains in the private PR #6 archive.

## Smoke and regression commands

Run all three entry points to execute assertions. Plain `sbt test` compiles the test objects. The fixtures are synthetic and the inference tests use the pinned models.

```sh
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon \
  'Test / runMain reviewlens.nlp.TextPreprocessorTest' \
  'Test / runMain reviewlens.nlp.NlpModelTest' \
  'Test / runMain reviewlens.nlp.FeedbackPipelineTest'
```

### Controlled Atlas cleanup regression

With `MONGODB_URI` exported, run:

```sh
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon \
  'Test / runMain reviewlens.nlp.MongoFeedbackWriterTest'
```

The test writes synthetic records to fresh UUID-suffixed collections in `reviewlens`, verifies that previously stored feedback survives either inference-failure status, and checks that a successful result with no feedback removes stale records. It does not load or alter any model and leaves the test collections for inspection.

## Run the integrated pipeline

Restore the pinned models and prepared datasets, then configure the local `.env` from the repository example. Supply the Atlas URI privately and use an account that can create indexes and write to both collections. The producer reads `.env`. Spark reads the process environment. Use trusted shell-compatible assignments to export the file.

For an isolated 30-review run, choose a fresh suffix and keep the same variables for both Spark and the producer. Start only Kafka with Docker Compose.

```sh
set -a
. ./.env
set +a
export KAFKA_TOPIC=reviews_nlp_smoke_$(date +%Y%m%d_%H%M%S)
export MONGODB_COLLECTION="$KAFKA_TOPIC"
export MONGODB_FEEDBACK_COLLECTION="feedback_${KAFKA_TOPIC#reviews_}"
export REVIEWLENS_NLP_MONGO_CHECKPOINT="data/checkpoints/$KAFKA_TOPIC"
export PRODUCER_REVIEWS_PER_SECOND=3
printf '%s\n' "$KAFKA_TOPIC"

docker compose up -d --no-deps kafka
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic "$KAFKA_TOPIC" \
  --partitions 1 --replication-factor 1

sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon \
  "Test / runMain reviewlens.streaming.KafkaStreamConsumer $KAFKA_TOPIC mongodb earliest"
```

After the integrated stream reports readiness, open a second terminal and run `KAFKA_TOPIC=YOUR_TEST_TOPIC PRODUCER_REVIEWS_PER_SECOND=3 python producer/producer.py --limit 30`, substituting the printed test topic. Verify both collections and the committed Kafka offsets, then use Ctrl+C in the Spark terminal. Use one active writer per collection pair. The MongoDB sink writes operational results to Atlas. The checkpoint stores Spark stream progress.

The default MongoDB checkpoint is `data/checkpoints/<topic>_nlp_mongodb` unless `REVIEWLENS_NLP_MONGO_CHECKPOINT` overrides it. On restart, Spark uses the existing checkpoint. `earliest` and `latest` apply to fresh checkpoints only. Keep the broker, topic, output collections, and checkpoint consistent. A deliberate replay test sends the same inputs again at new Kafka offsets.

For the optional `local-json` sink, set `REVIEWLENS_NLP_OUTPUT` to a fresh scratch root. It binds the checkpoint and source to the batch directory and publishes each completed batch atomically. Keep those directories together on a filesystem that supports atomic moves. The local sink requires the same product metadata as Atlas mode.

## Team integration boundary

Lana owns the prepared review and product catalog inputs. Preserve the 11-field producer contract, deterministic review IDs, `parent_asin`, and UTC event time. Spark adds metadata from the catalog, so the producer continues sending the original review schema.

The analytics jobs and dashboard consume the Atlas `reviews` and `feedback` collections. Join on `review_id`, count distinct `review_id` for reviews and distinct `feedback_id` for feedback, and use `feedback_type` to distinguish feature evidence from review-level sentiment. See the [data contract](../docs/data_schema.md#84-mongodb-storage) and [write and recovery behavior](../docs/architecture.md#48-mongodb-storage).

For cutover, Lana should confirm the `reviews` topic, input catalog coverage, starting offsets, and the fresh NLP checkpoint before producer startup. Aya should stop any legacy replacement writer, verify collection permissions and indexes, and decide which legacy reviews need an approved backfill. Use the [Atlas cutover checks](mongodb_setup.md#cutover-checks).

When either review-level inference status is `inference_failure`, previously stored feedback may remain alongside a newly produced fallback record. Treat that review's feedback as potentially historical or mixed across attempts. The feedback schema has no attempt ID or freshness flag, so downstream consumers needing current-attempt-only results should exclude failed-status reviews from that view. The product catalog remains local. See the [submission architecture](../docs/architecture.md#32-batch-analytics-and-dashboard) for the integrated analytics, reporting, and dashboard paths.
