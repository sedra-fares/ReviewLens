# MongoDB Atlas integration

Aya established the original Atlas integration, Scala driver support, and local MongoDB option in Docker Compose. The historical verification and cutover records are preserved below.

## Initialization

The `mongodb` mode in [KafkaStreamConsumer.scala](../src/main/scala/reviewlens/streaming/KafkaStreamConsumer.scala) opens [MongoFeedbackWriter.scala](../src/main/scala/reviewlens/storage/MongoFeedbackWriter.scala) with the URI from `MONGODB_URI` and calls `initialize()` before starting the streaming query. This creates the required indexes in `reviewlens`. The original standalone setup utility has been retired. Use an authorized read-only ping or the [demo preflight](../docs/live_demo.md) when checking shared Atlas access.

| Collection | Purpose | Indexes initialized by the NLP writer |
|---|---|---|
| `reviews` | One enriched review per deterministic `review_id`, including NLP status | Unique ascending `review_id` |
| `feedback` | Feature opinions and general sentiment, with zero or more records per review | Unique ascending `feedback_id`; non-unique ascending `review_id`; non-unique ascending compound `(parent_asin, feature_normalized)` |

The independent event-time consumer writes `review_windows` using a unique `window_id`. Batch analytics publish CSV artifacts in the default GridFS bucket, and Spark SQL publishes immutable reporting snapshots in `spark_sql_snapshots`. The report job stores versioned product reports and linked issues in `feature_reports` and `issues`. The product catalog remains a local JSONL file used by Spark and the dashboard.

## Writes and configuration

The NLP consumer validates each review, joins the product catalog, and runs local inference. The writer first bulk-upserts current feedback by `feedback_id`, then removes obsolete feedback for successful inference attempts, and finally updates pipeline-owned review fields by `review_id` using `$set`. Cleanup skips reviews with a T5 or fallback inference failure. Writes across the two collections are non-atomic. Write errors propagate to Spark so it can retry the micro-batch from its checkpoint.

Set `MONGODB_URI` in the Spark process environment. Use separate `MONGODB_COLLECTION` and `MONGODB_FEEDBACK_COLLECTION` names for authorized isolated validation. The default checkpoint is `data/checkpoints/<topic>_nlp_mongodb`; the active override is `REVIEWLENS_NLP_MONGO_CHECKPOINT`. Keep the topic, collection pair, and checkpoint aligned. See the [collection schemas](../docs/data_schema.md#84-mongodb-storage) and the [isolated run instructions](nlp_implementation.md#run-the-integrated-pipeline).

## Testing

The MongoDB integration was previously tested end-to-end, and 100 reviews were verified in MongoDB Atlas.

The later integrated implementation passed the [Atlas smoke, replay, and performance tests](../docs/nlp_evaluation.md#integrated-mongodb-benchmark). An Atlas interruption between collection writes has not been tested.

## Cutover checks

Use a new NLP checkpoint and confirm starting offsets with the team. A fresh checkpoint with `latest` starts at Kafka's current end, so coordinate the producer and consumer startup and decide separately whether legacy documents need an approved backfill. Existing reviews without NLP status are legacy or unprocessed by this pipeline. A `$set` upsert adds NLP fields when the matching review is processed.

## Operational cutover result

On 11 December 2026, the approved cutover removed 101 legacy review documents in one transaction after verifying their exact IDs and fingerprints and confirming no overlap with the prepared dataset. The integrated consumer started on the operational `reviews` topic at partition 0 offset 0, using a fresh `data/checkpoints/reviews_nlp_mongodb` checkpoint.

Atlas stored 30 unique reviews and 37 feedback records (23 feature-level and 14 general). Both collections had the required indexes. Product metadata, NLP status fields, and feedback references passed validation. Spark committed micro-batch 5 with next Kafka offset 30. No invalid records, inference failures, MongoDB write failures, or local JSON output were observed.

The consumer and producer stopped after verification. The Atlas data and checkpoint were preserved for resumption.
