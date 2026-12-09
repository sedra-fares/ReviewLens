# ReviewLens — Spark Structured Streaming

## 1. Objective

Implement Spark Structured Streaming to consume customer reviews from Kafka, parse and validate incoming records, enrich reviews with product metadata, and store enriched reviews in MongoDB Atlas.

The pipeline preserves original review timestamps for subsequent event-time processing and analytics.

## 2. Technologies

| Technology | Purpose |
|---|---|
| Scala 2.13.18 | Streaming implementation |
| Apache Spark 4.2.0 | Structured Streaming and DataFrames |
| Apache Kafka 3.9.1 | Review event ingestion |
| Spark Kafka Connector | Kafka integration |
| Java 21 | JVM runtime |
| sbt 1.11.7 | Build and execution |
| MongoDB Atlas | Persistent storage |
| MongoDB Scala Driver 5.13.0 | Database integration |

## 3. Data Flow

```text
Python Kafka Producer
          |
        Kafka
          |
Spark Structured Streaming
          |
JSON Parsing and Review Validation
          |
          +------ products.jsonl
          |             |
          |      Static Product DataFrame
          |             |
          +-- Broadcast Left Join
                      |
              Enriched Reviews
                      |
              Metadata Validation
                      |
            +---------+---------+
            |                   |
       Console Mode        MongoDB Mode
                                |
                          Bulk Upserts
                                |
                          MongoDB Atlas
```

Incoming reviews contain 11 fields. Metadata enrichment adds `brand` and `product_type`, producing 13-field review records.

## 4. Implementation

### 4.1 Kafka Integration

The streaming application is implemented in `KafkaStreamConsumer.scala`.

Implemented functionality includes:

- Configurable Kafka bootstrap servers and topic selection.
- Configurable `earliest` and `latest` starting offsets.
- Continuous micro-batch processing.
- Checkpoint-based recovery.

The default topic is `reviews`, and the default starting offset is `latest`.

Existing checkpoints determine recovery offsets when a streaming query is restarted.

### 4.2 Schema Parsing and Validation

`ReviewSchema.scala` defines the agreed 11-field review schema.

The application converts Kafka binary values into JSON strings and parses them using Spark's `from_json` function.

The `review_datetime` field is parsed into `TimestampType`, and the Spark session timezone is UTC.

`ReviewValidator.scala` implements basic validation:

- Required fields must not be null.
- Review IDs and review text must not be empty.
- Ratings must be between 1 and 5.
- Empty titles are allowed.
- Helpful votes may be null.

Invalid reviews are filtered before downstream processing.

Full data contract enforcement is performed during offline data preparation.

### 4.3 Static Product Metadata

The streaming application loads the final product catalog:

`data/processed/products.jsonl`

Only three fields are loaded into the static DataFrame:

| Field | Spark Type |
|---|---|
| `parent_asin` | StringType |
| `brand` | StringType |
| `product_type` | StringType |

The catalog is cached and validated before starting the streaming query.

Validation checks include:

- Nonempty product catalog.
- Unique product identifiers.
- Non-null and nonempty required metadata fields.

### 4.4 Stream–Static Enrichment

Validated reviews are enriched using a broadcast left join:

```scala
val enrichedReviewsDF = validReviewsDF.join(
  broadcast(productsDF),
  Seq("parent_asin"),
  "left"
)
```

Broadcasting is appropriate because the catalog contains only 50 products.

The join uses `parent_asin` to associate each review with its product brand and normalized product type.

A left join preserves unmatched reviews for explicit validation.

The resulting records contain the original 11 review fields and two additional metadata fields.

The complete product metadata remains separate to avoid unnecessary duplication.

See [Data Schema](../docs/data_schema.md) for the complete schemas.

### 4.5 Micro-Batch Processing

The application uses append output mode and `foreachBatch`.

For each micro-batch:

1. Cache the enriched records.
2. Count total, matched, and unmatched reviews.
3. Verify that all reviews have matching product metadata.
4. Execute the configured output mode.
5. Release cached records.

A micro-batch fails if unmatched product references are detected.

### 4.6 Execution Modes

| Mode | Purpose |
|---|---|
| `console` | Display enriched reviews without database writes |
| `mongodb` | Store enriched reviews in MongoDB Atlas |

Console mode uses a separate checkpoint to avoid interfering with database streaming queries.

MongoDB mode supports configurable collection names and checkpoint locations.

### 4.7 MongoDB Integration

Enriched reviews are stored in the `reviewlens` database.

The default collection is `reviews`.

The application converts Spark records into JSON documents and performs bulk writes in groups of up to 500 records.

Each review is stored using a replacement upsert:

```scala
new ReplaceOneModel[Document](
  Document("review_id" -> document.get("review_id")),
  document,
  ReplaceOptions().upsert(true)
)
```

The deterministic `review_id` allows existing documents to be matched rather than inserting duplicate reviews during repeated processing.

A unique index on `review_id` should be maintained in the destination collection.

NLP feedback should be stored separately to avoid overwriting it during review replacement.

### 4.8 Checkpointing and Resource Management

The default MongoDB checkpoint is:

`data/checkpoints/reviews`

Console mode uses:

`data/checkpoints/<topic>_console`

Spark checkpoints preserve query progress and Kafka offsets. Failed micro-batches can be reprocessed when the query restarts.

Separate checkpoints are used for independent test and production queries.

The application uses `try` and `finally` blocks to release cached DataFrames, close MongoDB connections, and stop Spark.

## 5. Configuration

### Environment Variables

| Variable | Default |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | localhost:9092 |
| `PRODUCTS_DATA_PATH` | data/processed/products.jsonl |
| `MONGODB_URI` | Required for MongoDB mode |
| `MONGODB_COLLECTION` | reviews |
| `SPARK_CHECKPOINT_LOCATION` | data/checkpoints/reviews |

Scala reads configuration from the process environment using `sys.env`. It does not automatically load `.env`.

### Execution Arguments

```text
KafkaStreamConsumer <topic> <sink-mode> <starting-offsets>
```

| Argument | Supported Values | Default |
|---|---|---|
| Topic | Existing Kafka topic | reviews |
| Sink mode | console, mongodb | mongodb |
| Starting offsets | earliest, latest | latest |

## 6. Setup and Execution

The following prepared datasets must exist:

```text
data/processed/products.jsonl
data/processed/reviews_selected.jsonl
```

### Start Kafka and Create a Test Topic

```powershell
docker compose up -d kafka
```

```powershell
docker exec reviewlens-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic reviews_enrichment_test --partitions 1 --replication-factor 1
```

Configure the producer to use `reviews_enrichment_test` in `.env` and publish 30 reviews:

```powershell
python producer/producer.py --limit 30
```

### Compile and Run Console Mode

```powershell
sbt compile
```

```powershell
sbt "runMain reviewlens.streaming.KafkaStreamConsumer reviews_enrichment_test console earliest"
```

### Configure MongoDB Mode

Load the MongoDB URI from the local `.env` file:

```powershell
$env:MONGODB_URI = python -c "from dotenv import dotenv_values; print(dotenv_values('.env').get('MONGODB_URI') or '')"
```

Configure an isolated collection and checkpoint:

```powershell
$env:MONGODB_COLLECTION = "reviews_enrichment_test"
$env:SPARK_CHECKPOINT_LOCATION = "data/checkpoints/reviews_enrichment_mongodb_test"
```

Run the streaming application:

```powershell
sbt "runMain reviewlens.streaming.KafkaStreamConsumer reviews_enrichment_test mongodb earliest"
```

Use Ctrl+C to stop the application after processing completes.

### Run the Main Pipeline

```powershell
$env:MONGODB_COLLECTION = "reviews"
$env:SPARK_CHECKPOINT_LOCATION = "data/checkpoints/reviews"
```

```powershell
sbt "runMain reviewlens.streaming.KafkaStreamConsumer reviews mongodb latest"
```

For a new query using `latest`, start the producer after the streaming application initializes.

Use a new dedicated checkpoint and `earliest` when intentionally replaying existing Kafka messages.

## 7. Testing Results

### 7.1 Schema Parsing and Validation

| Test Case | Result |
|---|---|
| Valid review | Passed |
| Malformed JSON rejection | Passed |
| Missing required rating rejection | Passed |
| Incorrect rating type rejection | Passed |
| Invalid rating range rejection | Passed |
| Real Amazon review consumption | Passed |

Eighteen valid output records were directly verified during the initial streaming validation test.

### 7.2 Metadata Enrichment

The final dataset contains 24,336 validated reviews and 50 selected products.

The streaming enrichment test produced the following results:

| Metric | Result |
|---|---:|
| Loaded product records | 50 |
| Unique product identifiers | 50 |
| Invalid product metadata | 0 |
| Consumed test reviews | 30 |
| Successfully enriched reviews | 30 |
| Unmatched reviews | 0 |
| Enriched schema fields | 13 |

All 30 test reviews were successfully enriched with their corresponding brand and product type.

### 7.3 MongoDB Storage and Replay

The test used the isolated collection:

`reviewlens.reviews_enrichment_test`

After the initial execution, the same Kafka messages were reprocessed using a new checkpoint:

```powershell
$env:SPARK_CHECKPOINT_LOCATION = "data/checkpoints/reviews_enrichment_retry_test"
```

```powershell
sbt "runMain reviewlens.streaming.KafkaStreamConsumer reviews_enrichment_test mongodb earliest"
```

The producer was not executed again.

| Metric | Initial Execution | Replay |
|---|---:|---:|
| Processed reviews | 30 | 30 |
| Matched documents | 0 | 30 |
| Modified documents | 0 | 30 |
| Newly inserted documents | 30 | 0 |

Final MongoDB verification confirmed:

- Total stored reviews: 30.
- Unique review IDs: 30.
- Duplicate reviews: 0.
- Missing metadata: 0.
- All 13 expected application fields plus `_id` were present in the inspected document.

The replay test confirms that repeated processing did not create duplicate stored reviews.

The reason MongoDB reported all matched documents as modified was not independently investigated.

## 8. Issues Resolved

| Issue | Resolution |
|---|---|
| Java runtime compatibility | Switched to Java 21 |
| Malformed JSON and missing fields | Added explicit review validation |
| Java module access errors | Configured JVM module permissions |
| MongoDB SRV/TXT DNS resolution failure | Added Java DNS module export |
| MongoDB Atlas connection failure | Configured Atlas network access |
| Local MongoDB port conflict | Started only the Kafka Docker service |
| Duplicate review storage | Used deterministic IDs and MongoDB upserts |

### Java Configuration

Select the local Java 21 installation:

```powershell
$env:JAVA_HOME = "C:\path\to\jdk-21"
$env:Path = "$env:JAVA_HOME\bin;$env:Path"
java -version
```

The following JVM configuration reproduces the successful Windows test environment:

```powershell
$env:JDK_JAVA_OPTIONS = @(
    "--add-opens=java.base/java.lang=ALL-UNNAMED"
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED"
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED"
    "--add-opens=java.base/java.io=ALL-UNNAMED"
    "--add-opens=java.base/java.net=ALL-UNNAMED"
    "--add-opens=java.base/java.nio=ALL-UNNAMED"
    "--add-opens=java.base/java.util=ALL-UNNAMED"
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED"
    "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED"
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
    "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED"
    "--add-opens=java.base/sun.security.action=ALL-UNNAMED"
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
    "--add-exports=jdk.naming.dns/com.sun.jndi.dns=java.naming"
) -join " "
```

The DNS module export resolved the MongoDB Atlas SRV/TXT lookup failure.

These environment settings apply to the current PowerShell session and its child processes.

## 9. Implementation Files

| File | Responsibility |
|---|---|
| `build.sbt` | Spark, Kafka, and MongoDB dependencies |
| `.env.example` | Environment configuration |
| `KafkaStreamConsumer.scala` | Consumption, enrichment, and storage |
| `ReviewSchema.scala` | Incoming review schema |
| `ReviewValidator.scala` | Streaming review validation |

The Scala streaming files are located in:

`src/main/scala/reviewlens/streaming/`

Related documentation:

- [Data Preparation](data_preparation.md)
- [Kafka Producer](kafka_producer.md)
- [Data Schema](../docs/data_schema.md)
- [System Architecture](../docs/architecture.md)

## 10. Current Limitations

- Invalid reviews are filtered without a separate rejected-record collection.
- Streaming validation does not enforce every offline validation constraint.
- Updating the static product catalog requires restarting the streaming application.
- Unmatched product references cause the affected micro-batch to fail.
- MongoDB replacement operations overwrite existing base review documents.
- The current JSON serialization stores review datetimes as strings and may omit null-valued fields.
- Integration and replay tests cover 30 reviews rather than the complete dataset.
- Duplicate prevention has been verified, but complete exactly-once processing has not been established.
- Full-dataset throughput, latency, and Kafka backlog remain untested.

## 11. Status and Next Steps

**Status: Completed and tested for core streaming ingestion, enrichment, and review storage.**

Completed functionality includes Kafka consumption, schema parsing, review validation, broadcast metadata enrichment, configurable execution modes, checkpointing, MongoDB upserts, and duplicate-prevention testing.

The next development stage includes:

- Event-time windows using `review_datetime`.
- Watermark configuration and late-event testing.
- Stateful streaming aggregations.
- NLP and probabilistic analytics integration.
- Full-pipeline performance and reliability evaluation.

Event-time processing will be implemented in the `event-time-processing` branch.