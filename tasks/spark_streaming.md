# Spark Structured Streaming

## Objective

Implement Spark Structured Streaming to consume review messages from Kafka, parse incoming JSON data using the agreed review schema, and validate reviews before downstream processing.

## Implementation

### 1. Kafka Integration

- Integrated Spark Structured Streaming with Kafka.
- Used Scala 2.13.18 and Spark 4.2.0.
- Added the Spark Kafka connector dependency.
- Configured Kafka bootstrap server as `localhost:9092`.
- Implemented configurable topic selection, with `reviews` as the default topic.
- Used `startingOffsets = latest` for live message consumption.

### 2. Schema Parsing

Created `ReviewSchema.scala` to define the agreed schema containing 11 review fields.

- Converted Kafka binary message values into JSON strings.
- Parsed incoming JSON using Spark's `from_json` function.
- Converted `review_datetime` into Spark's `TimestampType`.
- Configured the Spark session to use UTC.

### 3. Review Validation

Created `ReviewValidator.scala` to validate parsed reviews.

Validation rules include:

- Required fields must not be null.
- Ratings must be between 1 and 5.
- Review text must not be empty.
- Empty titles are allowed.
- Helpful votes may be null.

Invalid reviews are filtered out before downstream processing.

### 4. Testing

Used the separate `reviews_test` Kafka topic to test invalid messages without affecting the main review topic.

| Test case | Expected result | Status |
|---|---|---|
| Valid review | Accepted | Passed |
| Malformed JSON | Rejected | Passed |
| Missing required rating | Rejected | Passed |
| Incorrect rating data type | Rejected | Passed |
| Rating outside allowed range | Rejected | Passed |
| Real Amazon reviews | Accepted | Passed |

The final integration test confirmed that real Amazon reviews could pass through the Python Producer, Kafka, Spark schema parsing, and validation pipeline. Eighteen output records were directly verified from the captured output.

### 5. Issues Resolved

- Resolved Spark runtime compatibility issues by switching from Java 27 to Java 21.
- Handled null values resulting from malformed JSON and missing required fields.
- Added explicit validation because schema parsing alone does not enforce all data constraints.

## Data Flow

Python Producer → Kafka → Spark Structured Streaming → JSON Parsing → Review Validation → Valid Structured Reviews

## Files

- `build.sbt`
- `src/main/scala/reviewlens/streaming/KafkaStreamConsumer.scala`
- `src/main/scala/reviewlens/streaming/ReviewSchema.scala`
- `src/main/scala/reviewlens/streaming/ReviewValidator.scala`

## Current Limitations

- Invalid reviews are discarded without separate error logging.
- Validation does not enforce every possible JSON schema constraint.
- Persistent checkpointing has not yet been implemented.

## Next Steps

- Implement event-time processing using `review_datetime`.
- Implement event-time windows.
- Configure watermarks.
- Test late and out-of-order events.

These tasks will be implemented in the `event-time-processing` branch.

## Status

Completed — Kafka consumption, schema parsing, basic review validation, and integration testing.