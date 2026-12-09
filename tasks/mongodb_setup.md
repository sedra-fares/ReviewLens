# MongoDB Atlas Integration

## Objective

Integrate MongoDB Atlas with the ReviewLens project to store validated reviews received through Kafka and Spark Structured Streaming.

## Implementation

### 1. MongoDB Setup

- Created a MongoDB Atlas database named `reviewlens`.
- Created the `reviews` collection.
- Configured MongoDB connection using the `MONGODB_URI` environment variable.
- Added the MongoDB Scala Driver dependency.
- Added a MongoDB service to Docker Compose for local development and testing.

### 2. MongoDB Setup Utility

Created `MongoDBSetup.scala` to verify the MongoDB connection and collection setup.

- Connected to the MongoDB database.
- Listed available collections.
- Created a unique index on `review_id` to prevent duplicate review identifiers.
- Used an upsert operation for the setup test review to avoid inserting duplicate test records.

### 3. Spark Streaming Integration

Updated `KafkaStreamConsumer.scala` to store validated reviews in MongoDB Atlas.

- Consumed review messages from Kafka.
- Parsed JSON messages using the agreed review schema.
- Validated reviews using `ReviewValidator`.
- Used `foreachBatch` to process streaming data in micro-batches.
- Converted each batch into JSON documents.
- Grouped documents into batches of 500.
- Used bulk upsert operations keyed by `review_id` instead of `insertMany`.
- Configured MongoDB connections within Spark partitions.
- Added checkpoint location configuration through `SPARK_CHECKPOINT_LOCATION`.

Select the MongoDB sink explicitly. This streams validated, flat review documents to `reviewlens.reviews`. The default `local-json` mode runs NLP and writes enriched records locally with its own checkpoint.

```sh
export REVIEWLENS_STREAM_SINK=mongodb
sbt -batch 'Test / runMain reviewlens.streaming.KafkaStreamConsumer reviews'
```

Set `MONGODB_URI` in your environment before launching. Use a separate `SPARK_CHECKPOINT_LOCATION` per MongoDB topic and keep it separate from the NLP JSON checkpoint. To replay data from a new checkpoint, set `REVIEWLENS_KAFKA_START=earliest`.

### 4. Review Validation

Updated `ReviewValidator.scala` to ensure that `review_id` is not null or empty.

- Required review identifiers must not be null.
- Review identifiers must not be empty or contain only whitespace.
- Existing validation rules for the other review fields remain in place.

### 5. Configuration

Updated `.env.example` with:

- Cleaned dataset path: `data/processed/electronics_cleaned.jsonl`.
- MongoDB Atlas URI placeholder.
- Spark checkpoint location configuration.

The actual MongoDB Atlas connection URI must be provided through the local environment and must not be committed to the repository.

## Data Flow

Python Producer → Kafka → Spark Structured Streaming → JSON Parsing → Review Validation → Micro-Batch Processing → MongoDB Atlas

## Files

- `.env.example`
- `src/main/scala/reviewlens/MongoDBSetup.scala`
- `src/main/scala/reviewlens/streaming/KafkaStreamConsumer.scala`
- `src/main/scala/reviewlens/streaming/ReviewValidator.scala`

## Idempotency

Bulk upsert operations keyed by `review_id` are used to reduce duplicate review records when Spark reprocesses a batch. A unique index on `review_id` provides an additional database-level constraint against duplicate identifiers.

## Testing

The MongoDB integration was previously tested end-to-end, and 100 reviews were verified in MongoDB Atlas.

The updated implementation still requires compilation and regression testing after the latest changes.

## Current Limitations

- MongoDB write failures require further testing and handling.
- Batch retry behavior needs to be verified.
- Checkpoint configuration and the updated starting offset behavior need regression testing.

## Next Steps

- Compile and test the updated MongoDB integration.
- Verify upsert behavior during batch retries.
- Confirm the checkpoint configuration.
- Validate MongoDB insertion and retrieval.

## Status

Implementation completed; updated changes pending compilation, regression testing, and pull request review.
