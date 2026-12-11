# MongoDB Atlas Integration

## Objective

Integrate MongoDB Atlas with the ReviewLens project to store validated and enriched reviews and NLP feedback from Kafka and Spark Structured Streaming.

## Implementation

### 1. MongoDB Setup

- Created a MongoDB Atlas database named `reviewlens`.
- Created the `reviews` collection.
- Configured MongoDB connection using the `MONGODB_URI` environment variable.
- Added the MongoDB Scala Driver dependency.
- Added a MongoDB service to Docker Compose for local development and testing.

### 2. MongoDB Setup Utility

The original setup used `MongoDBSetup.scala` to verify the connection. This utility writes a demo record to `reviewlens.reviews` and is unsuitable for read-only operational checks.

- Connected to the MongoDB database.
- Listed available collections.
- Created a unique index on `review_id` to prevent duplicate review identifiers.
- Used an upsert operation for the setup test review to avoid inserting duplicate test records.

### 3. Spark Streaming Integration

The integrated consumer validates reviews, joins the static product catalog, and runs NLP before `MongoFeedbackWriter` writes to Atlas. It upserts current feedback by `feedback_id`, removes stale feedback in ordered bulk writes, and updates pipeline-owned review fields by `review_id` using `$set`. Cleanup skips reviews with a T5 or fallback inference failure.

See the [collection schemas](../docs/data_schema.md#84-mongodb-storage) and [indexes and write order](../docs/architecture.md#48-mongodb-storage).

### 4. Review Validation

Updated `ReviewValidator.scala` to ensure that `review_id` is not null or empty.

- Required review identifiers must not be null.
- Review identifiers must not be empty or contain only whitespace.
- Existing validation rules for the other review fields remain in place.

### 5. Configuration

Set `MONGODB_URI` in the Spark process environment without exposing credentials. The default topic is `reviews`, with destinations `reviewlens.reviews` and `reviewlens.feedback`. Use `MONGODB_COLLECTION` and `MONGODB_FEEDBACK_COLLECTION` for distinct collection overrides. The default checkpoint for that topic is `data/checkpoints/reviews_nlp_mongodb`. The active override is `REVIEWLENS_NLP_MONGO_CHECKPOINT`.

Use isolated topic, collection, and checkpoint names for validation. See the [integrated run instructions](nlp_implementation.md#run-the-integrated-pipeline).

## Data Flow

Python Producer → Kafka → Spark Structured Streaming → JSON Parsing → Review Validation → Product Metadata Enrichment → NLP Processing → MongoDB Atlas

## Files

- `.env.example`
- `src/main/scala/reviewlens/MongoDBSetup.scala`
- `src/main/scala/reviewlens/streaming/KafkaStreamConsumer.scala`
- `src/main/scala/reviewlens/storage/MongoFeedbackWriter.scala`
- `src/main/scala/reviewlens/streaming/ReviewValidator.scala`

## Idempotency

Unique indexes enforce review and feedback IDs. MongoDB errors propagate to Spark so a failed micro-batch can be replayed. The collections are updated non-atomically. Stop any older replacement-upsert consumer before cutover because it can erase NLP fields from matching reviews.

## Testing

The MongoDB integration was previously tested end-to-end, and 100 reviews were verified in MongoDB Atlas.

The later integrated implementation passed the [Atlas smoke, replay, and performance tests](../docs/nlp_evaluation.md#integrated-mongodb-benchmark). An Atlas interruption between collection writes has not been tested.

## Cutover checks

Use a new NLP checkpoint and confirm starting offsets with the team. A fresh checkpoint with `latest` starts at Kafka's current end, so coordinate the producer and consumer startup and decide separately whether legacy documents need an approved backfill. Existing reviews without NLP status are legacy or unprocessed by this pipeline. A `$set` upsert adds NLP fields when the matching review is processed.

## Operational cutover result

On 11 December 2026, the approved cutover removed 101 legacy review documents in one transaction after verifying their exact IDs and fingerprints and confirming no overlap with the prepared dataset. The integrated consumer started on the operational `reviews` topic at partition 0 offset 0, using a fresh `data/checkpoints/reviews_nlp_mongodb` checkpoint.

Atlas stored 30 unique reviews and 37 feedback records (23 feature-level and 14 general). Both collections had the required indexes. Product metadata, NLP status fields, and feedback references passed validation. Spark committed micro-batch 5 with next Kafka offset 30. No invalid records, inference failures, MongoDB write failures, or local JSON output were observed.

The consumer and producer stopped after verification. The Atlas data and checkpoint were preserved for resumption.
