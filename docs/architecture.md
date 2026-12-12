# ReviewLens — System Architecture

**Version:** 2.2
**Status:** Core Components Implemented — End-to-End Integration in Progress

## 1. Project Overview

ReviewLens is an AI-powered customer feedback intelligence platform that combines big data processing, natural language processing, probabilistic data structures, and large language models to analyze customer reviews.

The system supports:

- Historical review preparation and simulated real-time streaming.
- Product metadata enrichment.
- Feature-level opinion and sentiment extraction.
- Product and customer feedback analytics.
- Approximate frequency and distinct customer estimation.
- Historical feedback monitoring.
- Incremental LLM-generated reports.
- Interactive dashboard visualization.

Customer feedback is organized according to the following analytical hierarchy:

```text
Brand
  └── Product Type
        └── Product
              └── Customer-Mentioned Feature
                    └── Customer Opinions and Sentiment
```

## 2. Data Source

The project uses the Amazon Reviews 2023 Electronics dataset, including customer reviews and corresponding product metadata.

### 2.1 Product Metadata

Product metadata provides:

- Product identifiers.
- Brand information.
- Product titles and categories.
- Advertised features.
- Product descriptions and specifications.
- Original Amazon average ratings.
- Original Amazon rating counts.
- Prices and product images.

The `parent_asin` field connects customer reviews with their corresponding products.

Original Amazon ratings and product information represent historical dataset snapshots rather than current Amazon information.

### 2.2 Final Prepared Dataset

| Metric | Value |
|---|---:|
| Selected brands | 10 |
| Selected products | 50 |
| Products per brand | 5 |
| Distinct product types per brand | 5 |
| Selected customer reviews | 24,336 |
| Reviews per product | 300–500 |
| Historical period | February 2007 – April 2023 |
| Default streaming rate | 3 reviews per second |
| Kafka message format | JSON |

The selected brands are:

- Amazon Basics
- Apple
- ASUS
- Fintie
- Logitech
- Samsung
- SanDisk
- Sony
- TP-Link
- UGREEN

The dataset provides sufficient customer feedback for product-level and feature-level analysis while maintaining diversity across brands and product types.

## 3. Overall System Architecture

ReviewLens follows a hybrid architecture that combines offline batch preparation, real-time stream processing, NLP inference, persistent storage, and analytical processing.

### 3.1 Current Streaming Architecture

```text
Amazon Reviews + Product Metadata
             |
      Scala Spark Preparation
             |
     +-------+----------------------+
     |                              |
products.jsonl             reviews_selected.jsonl
     |                              |
     |                       Python Producer
     |                              |
     |                            Kafka
     |                              |
     |               +--------------+--------------+
     |               |                             |
     |       KafkaStreamConsumer             EventTimeStream
     |       Parsing + Validation           Parsing + Validation
     +-----> Metadata Enrichment                   |
                     |                      7-day Watermark
          +----------+----------+                  |
          |          |          |           90-day Tumbling Windows
       Console    MongoDB    Local NLP             |
                  Reviews    JSON Output     Rating Aggregations
                                                   |
                                          MongoDB review_windows
```

The event-time consumer is an independent stateful Spark query with its own checkpoint. Both consumers can read the same Kafka topic independently. The main consumer modes shown reflect the baseline documented before the latest NLP integration; its final modes require confirmation against the merged code.

### 3.2 Target End-to-End Architecture

```text
Prepared Product Catalog -----------------> MongoDB products
Prepared Reviews -> Python Producer -> Kafka
                                        |
                 +----------------------+------------------+
                 |                                         |
          Main Spark Consumer                       EventTimeStream
          Validation + Metadata                     Validation
                 |                                  Windows + Watermark
          NLP + Rule-based Normalization                   |
                 |                                  Rating Aggregations
          MongoDB reviews + feedback                MongoDB review_windows
                 |                                         |
                 +----------------------+------------------+
                                        |
                        Spark SQL / CMS / HLL analytics
                                        |
                          LLM + Previous Reports
                                        |
                             MongoDB reports
                                        |
                            Streamlit Dashboard
```

Product-level windows do not depend on NLP. Historical feature-level trends can be calculated separately from normalized feedback using Spark SQL. CMS/HLL input alignment, streaming integration, reporting and dashboard connections require final team validation.

## 4. System Components

### 4.1 Offline Data Preparation

**Technologies:** Scala, Apache Spark SQL, DataFrames, Python, and Hugging Face Datasets.

The offline preparation stage constructs the final product catalog and customer review dataset.

The preparation workflow includes:

1. Explore Electronics product metadata.
2. Extract and normalize explicit product brands.
3. Identify eligible brands and candidate products.
4. Select candidate products across multiple product types.
5. Retrieve targeted customer reviews.
6. Clean and normalize review records.
7. Generate deterministic review identifiers.
8. Remove invalid and duplicate reviews.
9. Validate product coverage and review availability.
10. Select the final 50 products across 10 brands.
11. Normalize product type labels.
12. Select between 300 and 500 reviews per product.
13. Preserve original review timestamps.
14. Sort selected reviews chronologically.
15. Validate the final product catalog and review dataset.

Products with more than 500 available cleaned reviews are reduced using systematic chronological sampling.

Products with between 300 and 500 available cleaned reviews retain all their available reviews.

The preparation stage generates two final datasets:

| File | Purpose |
|---|---|
| `data/processed/products.jsonl` | Complete metadata for the 50 selected products |
| `data/processed/reviews_selected.jsonl` | Final dataset containing 24,336 cleaned reviews |

The product catalog contains 16 fields, while the prepared review schema contains 11 fields.

See [Data Preparation](../tasks/data_preparation.md) and [Data Schema](data_schema.md) for implementation details.

**Status:** Implemented and validated.

### 4.2 Kafka Producer and Data Ingestion

**Technologies:** Python and Apache Kafka.

The Python producer simulates a continuous stream of customer reviews by replaying the prepared historical dataset.

The producer:

- Reads `reviews_selected.jsonl` sequentially.
- Publishes one review per Kafka message.
- Uses `parent_asin` as the Kafka message key.
- Preserves the original review timestamps.
- Supports configurable replay rates.
- Supports limiting the number of published reviews.
- Uses Kafka acknowledgements and retries.
- Enables idempotent message production.
- Reports message production statistics.

Reviews from different brands and products are published into a shared Kafka topic.

The default replay rate is three reviews per second. Higher replay rates have been evaluated for standalone event-time streaming; integrated throughput remains to be measured.

Kafka provides a buffer between the producer and downstream Spark processing.

See [Kafka Producer](../tasks/kafka_producer.md).

**Status:** Implemented and tested.

### 4.3 Spark Structured Streaming

**Technology:** Apache Spark Structured Streaming using Scala.

Spark consumes incoming Kafka review messages, validates their structure, enriches them with product metadata, and processes them according to the selected execution mode.

#### Implemented Functionality

- Configurable Kafka bootstrap servers.
- Configurable Kafka topic selection.
- Configurable starting offsets.
- Parsing incoming JSON using the agreed 11-field review schema.
- Conversion of `review_datetime` into Spark `TimestampType`.
- Validation and filtering of incoming reviews.
- Loading and validation of the static product catalog.
- Broadcast stream–static metadata enrichment.
- Detection of unmatched product references.
- Micro-batch processing using `foreachBatch`.
- Console testing mode.
- MongoDB storage mode.
- Local JSON NLP processing mode.
- Configurable MongoDB collection.
- Bulk MongoDB upserts using `review_id`.
- Checkpoint-based streaming recovery.
- Configurable NLP inference batch limits.
- Kafka arrival-time tracking for benchmarking.
- NLP model reuse across micro-batches.
- Atomic local JSON batch publishing.
- Local NLP checkpoint and output binding.
- Micro-batch caching and resource cleanup.

#### Independent Event-Time Query

`EventTimeStream.scala` implements stateful product-level window aggregations, watermarking, MongoDB window persistence and streaming metrics. Component-level testing is complete. See [Event-Time Streaming](../tasks/event_time_streaming.md).

#### Remaining Functionality

- Validation of metadata propagation through NLP output.
- Integration of NLP feedback storage with MongoDB.
- Integration of CMS and HLL into the streaming workflow.
- Full-dataset performance and reliability evaluation.

The combined streaming consumer preserves the existing NLP benchmark and checkpoint recovery interfaces.

See [Spark Streaming](../tasks/spark_streaming.md) and [NLP Implementation](../tasks/nlp_implementation.md).

**Status:** Implemented. Main and test source compilation passed after combining the metadata enrichment and NLP implementations. Combined runtime validation remains pending.

### 4.4 Stream–Static Product Metadata Enrichment

The streaming application loads `products.jsonl` as a static Spark DataFrame.

Only the metadata fields required for streaming enrichment are loaded:

- `parent_asin`
- `brand`
- `product_type`

Before starting the streaming query, Spark validates that:

- The product catalog is not empty.
- Product identifiers are unique.
- Required metadata fields are present.
- Product identifiers, brands, and product types are nonempty.

Incoming validated reviews are enriched using a broadcast left join on `parent_asin`.

```text
Streaming Review DataFrame
          |
          | parent_asin
          |
          +------ Broadcast Join ------+
                                      |
                            Static Product DataFrame
                                      |
                                      v
                              Enriched Reviews
```

The broadcast strategy is appropriate because the final product catalog contains only 50 products.

The enriched review schema contains 13 fields:

- All 11 original review fields.
- Product brand.
- Normalized product type.

The NLP streaming path additionally retains an internal Kafka arrival-time field, `_arrival_ms`, for performance benchmarking.

This internal field is distinct from the original review event timestamp and is excluded from the base MongoDB review documents.

The left join allows unmatched reviews to be detected explicitly.

If a micro-batch contains reviews without matching product metadata, processing fails rather than silently storing incomplete records.

The complete product metadata is maintained separately to avoid duplicating descriptions, specifications, and images in every review.

**Status:** Implemented and tested before the combined consumer merge. Regression testing of the combined implementation remains pending.

### 4.5 NLP and Feature-Level Feedback Extraction

**Technologies:** Scala, pretrained T5 models, ONNX Runtime, and Spark NLP.

The NLP component analyzes customer reviews to identify:

- Customer-mentioned product features or aspects.
- Customer opinions about those features.
- Sentiment associated with each opinion.

A pretrained T5-based aspect–opinion–sentiment extraction model generates structured feedback from customer review text.

A single customer review may produce multiple feedback records when it discusses multiple product features.

For example:

```text
Review:
"The sound quality is excellent, but the battery life is disappointing."

Extracted Feedback:

Feature: Sound quality
Opinion: Excellent
Sentiment: Positive

Feature: Battery life
Opinion: Disappointing
Sentiment: Negative
```

#### NLP Processing Workflow

1. Preserve the original review information.
2. Preprocess the review text.
3. Perform T5-based aspect–opinion–sentiment extraction.
4. Validate and ground extracted opinions against the input text.
5. Normalize extracted feature names using configured aliases.
6. Apply conditional Amazon DistilBERT sentiment fallback when no usable feature opinions are retained and usable review text exists.
7. Generate deterministic feedback identifiers.
8. Preserve extraction and inference statuses.
9. Publish structured NLP results.

#### Feature-Level and General Feedback

The NLP implementation distinguishes between two feedback types:

| Feedback Type | Description |
|---|---|
| `feature` | Grounded feature–opinion–sentiment feedback extracted using T5 |
| `general` | Review-level sentiment generated by the conditional fallback model |

General feedback does not invent a feature or opinion when the extraction model cannot identify one.

If neither model produces usable feedback, the pipeline preserves the review and its processing status without assigning an unsupported sentiment.

#### Feature Normalization

Feature normalization uses configured aliases to group equivalent feature expressions.

Examples of existing aliases include:

```text
battery life  -> battery
phone battery -> battery
display       -> screen
```

Advertised product features from the product catalog remain separate from customer-mentioned features extracted from reviews.

#### NLP Execution and Recovery

The NLP models are initialized outside `foreachBatch` and reused across streaming micro-batches.

The implementation supports:

- Configurable inference batch sizes.
- Configurable maximum processing chunk sizes.
- Kafka offset limits per trigger.
- Conditional fallback inference.
- Deterministic feedback identifiers.
- Preservation of failed inference outcomes.
- Atomic local JSON batch publishing.
- Checkpoint-based recovery.
- Skipping already published local batches during replay.

The local output contains the original review, preprocessed text, extraction statuses, and associated feedback records.

The intended enriched NLP contract also preserves `brand` and `product_type` in review and feedback records.

The current NLP output contract requires metadata propagation changes and validation before this integration is considered complete.

See [NLP Implementation](../tasks/nlp_implementation.md) and [NLP Evaluation](nlp_evaluation.md).

**Status:** NLP implementation and local JSON streaming mode are implemented. Metadata propagation, MongoDB feedback storage, and combined runtime integration remain pending.

### 4.6 Event-Time Processing

`EventTimeAnalytics.scala` compares historical window durations using all 24,336 selected reviews. `EventTimeStream.scala` independently consumes Kafka reviews, validates them, and aggregates by `parent_asin` and original `review_datetime` (UTC).

| Parameter | Value |
|---|---|
| Tumbling window | 90 days |
| Watermark | 7 days |
| Trigger | 5 seconds |
| Output mode | Update |
| Shuffle partitions | 4 |
| MongoDB collection | `review_windows` |

The 90-day duration was selected because 66.76% of non-empty product windows contain at least ten reviews, compared with 19.25% for 30 days and 0.56% for seven days. The watermark, trigger and partition count are initial engineering choices, not optimized parameters.

Each window stores total review count and counts for ratings one through five. Watermarking removes expired aggregation state without deleting historical MongoDB documents. Deterministic window IDs, a unique index and upserts prevent duplicate window documents on repeated writes. Separate checkpoints preserve query offsets and state.

Event time is the original review creation time, distinct from Kafka arrival and Spark processing time. Windows are fixed 90-day intervals, not calendar quarters. Feature-level sentiment trends are not part of this query and can be calculated from stored normalized feedback.

See [Event-Time Streaming](../tasks/event_time_streaming.md) for experiments and execution details.

**Status:** Implemented and component-tested. Full pipeline and dashboard integration remain pending.

### 4.7 Probabilistic Data Structures

The project uses probabilistic data structures to support scalable approximate analytics over customer feedback.

#### Count-Min Sketch (CMS)

Count-Min Sketch estimates the frequency of customer-mentioned features and complaints.

Intended applications include:

- Frequently discussed product features.
- Frequently reported negative feedback.
- Approximate feature frequencies.
- Emerging complaint patterns.
- Product-level and temporal frequency analysis.

Implementation file:

```text
src/main/scala/reviewlens/analytics/CountMinSketchAnalytics.scala
```

#### HyperLogLog (HLL)

HyperLogLog estimates the number of distinct customers associated with product feedback.

Intended applications include:

- Distinct customers discussing product features.
- Distinct customers reporting complaints.
- Distinct customers associated with products or analytical groups.

Implementation file:

```text
src/main/scala/reviewlens/analytics/HLLAnalytics.scala
```

#### Evaluation

CMS and HLL will be evaluated against equivalent exact Spark calculations.

The evaluation includes:

- Absolute estimation error.
- Relative estimation error.
- Memory consumption.
- Execution time.
- Scalability under increasing input volume or cardinality.

The final parameters, analytical grouping strategy, and streaming state management approach must be validated using the prepared dataset and structured NLP feedback.

**Status:** CMS and HLL implementation files are available. Streaming integration and complete evaluation remain pending.

### 4.8 MongoDB Storage

**Technologies:** MongoDB Atlas and MongoDB Scala Driver.

MongoDB provides persistent storage for product metadata, processed reviews, structured feedback, analytical results, and generated reports.

The system uses a shared database named:

```text
reviewlens
```

Different data entities are maintained in separate collections.

| Collection | Purpose | Status |
|---|---|---|
| `products` | Complete product catalog | Planned |
| `reviews` | Enriched customer reviews | Implemented and tested |
| `feedback` | Structured NLP feedback records | Planned |
| `review_windows` | Product-level historical rating aggregations | Implemented and tested |
| `analytics` | Analytical results | Proposed |
| `reports` | Versioned LLM-generated reports | Proposed |

The final downstream collection names and schemas will be confirmed during integration.

#### Review Storage

Spark writes enriched review records using bulk MongoDB operations.

Each review is identified using its deterministic `review_id`.

The application uses `ReplaceOneModel` with upsert enabled.

Existing review documents are matched and replaced rather than inserting additional copies during repeated processing.

A unique index on `review_id` should be maintained to enforce uniqueness at the database level.

Review storage has been tested using an isolated collection by processing the same 30 Kafka messages twice.

The final collection contained exactly 30 unique reviews with no missing product metadata.

#### Product Storage

The complete product catalog is intended to be stored separately using `parent_asin` as the unique product identifier.

This allows analytics and dashboard components to retrieve product information without duplicating detailed metadata in review documents.

#### Feedback Storage

Structured NLP feedback is intended to be stored separately from base review documents.

Each feedback record is identified by its deterministic `feedback_id`.

A review may have multiple associated feedback records.

Separating feedback from reviews prevents review replacement operations from overwriting downstream NLP results.

#### Window Storage

The independent event-time query stores updated aggregations in `review_windows` using deterministic `window_id` values, unique indexing and upserts. Window timestamps are serialized as strings. Active windows may change as new reviews arrive.

#### Testing Isolation

The system uses separate Kafka topics, MongoDB collections, and checkpoints for integration testing.

The existing metadata enrichment test collection is:

```text
reviews_enrichment_test
```

Additional isolated collections may be created for product, feedback, analytics, and reporting tests.

Production collections should not be used for experimental replay tests.

See [MongoDB Setup](../tasks/mongodb_setup.md).

**Status:** MongoDB review storage is implemented and tested. Product catalog, NLP feedback, analytics, and report storage integration remain pending.

### 4.9 Spark SQL and Batch Analytics

**Technologies:** Apache Spark SQL and DataFrames.

Spark SQL supports analytical queries over stored reviews, product metadata, and structured customer feedback.

The intended analytical objectives include:

- Review counts by brand, product type, and product.
- Product coverage statistics.
- Sentiment distributions.
- Frequently discussed product features.
- Positive and negative feedback frequencies.
- Distinct customers discussing product features.
- Historical sentiment and complaint trends.
- Exact calculations for CMS and HLL evaluation.
- Product-level summaries for report generation.

Implementation file:

```text
src/main/scala/reviewlens/analytics/SparkSQLAnalytics.scala
```

The original Amazon average rating is retrieved from the product catalog rather than recalculated from the selected review sample for product presentation.

Individual customer ratings remain available for analytical processing.

Spark SQL results are intended to provide structured evidence for the dashboard and LLM reporting component.

**Status:** Implementation file available. Input schema alignment, execution on the final dataset, and downstream integration remain pending validation.

### 4.10 Incremental LLM Reporting

The LLM reporting component generates structured product-level summaries using analytical results and extracted customer feedback.

The intended reporting workflow is:

1. Retrieve the latest product analytics.
2. Retrieve relevant structured customer feedback.
3. Identify frequently discussed features and complaints.
4. Retrieve the previous report for the same product, when available.
5. Compare current evidence with historical findings.
6. Identify newly observed or changing feedback patterns.
7. Generate an updated product report.
8. Store the report as a new version.

Reports may include:

- Overall customer feedback summary.
- Frequently discussed product features.
- Main product strengths.
- Main customer complaints.
- Feature-level sentiment patterns.
- Changes compared with previous reporting periods.
- Potential emerging issues supported by customer feedback.

Historical report versions allow the system to track changes in customer opinions over time.

The LLM summarizes and interprets analytical evidence rather than replacing Spark calculations.

**Status:** Planned.

### 4.11 Dashboard

**Technology:** Streamlit.

The dashboard provides an interactive interface for exploring products, customer feedback, analytical results, and generated reports.

The intended navigation hierarchy is:

```text
Brand → Product Type → Product → Feature → Customer Feedback
```

The dashboard is intended to visualize:

- Available brands and product types.
- Product information and images.
- Original Amazon average ratings.
- Original Amazon rating counts.
- Processed review counts.
- Product feature frequencies.
- Feature-level sentiment distributions.
- Frequently reported complaints.
- Distinct customer estimates.
- Historical feedback trends.
- CMS and HLL evaluation results.
- Latest product reports.
- Historical report versions.

The dashboard retrieves stored product information and analytical results from MongoDB.

**Status:** Planned integration.

## 5. Data Flow

### 5.1 Offline Preparation Flow

```text
Amazon Product Metadata
        +
Targeted Amazon Customer Reviews
        |
        v
Scala Spark Preparation
        |
        +--> Product Catalog: 50 products
        |
        +--> Final Review Dataset: 24,336 reviews
```

### 5.2 Streaming Flow

```text
reviews_selected.jsonl -> Python Producer -> Kafka
    +--> Main Spark Consumer -> Validation -> Metadata Join
    |        -> Review/NLP output according to selected mode
    +--> EventTimeStream -> Validation -> Watermark -> Windows
             -> MongoDB review_windows
```

The queries have independent checkpoints and consume the same stream.

### 5.3 Target Analytics and Reporting Flow

```text
MongoDB reviews + normalized feedback + review_windows
                         |
               Spark SQL / CMS / HLL
                         |
                Analytical Results
                         |
          LLM + Previous Reports -> MongoDB reports
                         |
                  Streamlit Dashboard
```

Downstream integration remains to be validated. Historical feature aggregations may use the original feedback timestamp and normalized feature without another stateful query.

## 6. Team Responsibilities

### 6.1 Lana — Data Engineering and Streaming

- Dataset exploration and preparation.
- Product metadata exploration.
- Brand and product selection.
- Targeted review retrieval.
- Review cleaning and normalization.
- Data schema definition and validation.
- Final dataset generation.
- Python Kafka producer.
- Kafka configuration and integration.
- Spark Structured Streaming.
- Stream–static product metadata enrichment.
- Streaming component integration.
- Event-time processing.
- Windowed aggregations and watermarking.
- Streaming reliability and performance evaluation.

### 6.2 Sidra — NLP and Intelligent Reporting

- Selection and evaluation of pretrained NLP models.
- T5-based feature–opinion–sentiment extraction.
- Conditional DistilBERT sentiment fallback.
- Review text preparation for NLP.
- Extracted feedback validation.
- Feature normalization.
- Structured customer feedback generation.
- NLP integration with Spark.
- NLP inference benchmarking.
- LLM-based report generation.
- Historical report comparison.
- Identification of changing and emerging feedback patterns.

### 6.3 Aya — Storage, Analytics and Dashboard

- MongoDB Atlas setup and integration.
- MongoDB collection design.
- Product and feedback storage integration.
- Idempotent review storage.
- Spark SQL and batch analytics.
- Count-Min Sketch implementation.
- HyperLogLog implementation.
- Approximate versus exact evaluation.
- Analytical result storage.
- Streamlit dashboard development.
- Dashboard integration with stored analytics and reports.

All team members collaborate on component integration, testing, performance evaluation, documentation, and understanding the complete system.

## 7. Technology Stack

| Component | Technology |
|---|---|
| Data source | Amazon Reviews 2023 — Electronics |
| Data preparation | Scala and Apache Spark |
| Review retrieval | Python and Hugging Face Datasets |
| Data processing language | Scala 2.13.18 |
| Spark version | Apache Spark 4.2.0 |
| Java version | Java 21 |
| Build tool | sbt 1.11.7 |
| Kafka producer | Python |
| Message broker | Apache Kafka 3.9.1 |
| Streaming engine | Spark Structured Streaming |
| Metadata enrichment | Spark broadcast stream–static join |
| NLP extraction | Pretrained T5-based model |
| T5 inference | ONNX Runtime |
| Sentiment fallback | Amazon DistilBERT using Spark NLP |
| Probabilistic analytics | Count-Min Sketch and HyperLogLog |
| Database | MongoDB Atlas |
| MongoDB driver | MongoDB Scala Driver 5.13.0 |
| Batch analytics | Spark SQL and DataFrames |
| Intelligent reporting | Large Language Model |
| Dashboard | Streamlit |
| Local infrastructure | Docker Compose |
| Version control | Git and GitHub |

## 8. Configuration and Execution

### 8.1 Default Configuration

| Configuration | Default Value |
|---|---|
| Main Kafka topic | `reviews` |
| Enrichment test topic | `reviews_enrichment_test` |
| Kafka bootstrap server | `127.0.0.1:9092` |
| Default replay rate | 3 reviews per second |
| Kafka message key | `parent_asin` |
| Producer dataset | `data/processed/reviews_selected.jsonl` |
| Static product catalog | `data/processed/products.jsonl` |
| Product join key | `parent_asin` |
| Review unique identifier | `review_id` |
| Feedback unique identifier | `feedback_id` |
| Event-time field | `review_datetime` |
| Spark session timezone | UTC |
| Default streaming sink | `mongodb` |
| Default starting offsets | `latest` |
| MongoDB database | `reviewlens` |
| Default MongoDB review collection | `reviews` |
| MongoDB bulk write group size | 500 documents |
| MongoDB checkpoint | `data/checkpoints/reviews` |
| NLP trigger interval | 1 second |
| NLP inference batch size | 4 |
| NLP maximum processing chunk size | 32 |
| T5 inference threads | 4 |
| Event-time window | 90 days |
| Event-time watermark | 7 days |
| Event-time trigger | 5 seconds |
| Event-time output mode | Update |
| Event-time starting offsets | `earliest` |
| Event-time collection | `review_windows` |

### 8.2 Environment Variables

| Environment Variable | Purpose |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address |
| `KAFKA_TOPIC` | Producer Kafka topic |
| `PRODUCER_DATA_PATH` | Prepared review dataset |
| `PRODUCER_REVIEWS_PER_SECOND` | Producer replay rate |
| `PRODUCTS_DATA_PATH` | Static product catalog |
| `MONGODB_URI` | MongoDB connection URI |
| `MONGODB_COLLECTION` | Target review collection |
| `SPARK_CHECKPOINT_LOCATION` | MongoDB streaming checkpoint |
| `REVIEWLENS_KAFKA_BOOTSTRAP` | Streaming Kafka broker override |
| `REVIEWLENS_KAFKA_START` | Initial streaming offsets |
| `REVIEWLENS_STREAM_SINK` | Streaming execution mode |
| `REVIEWLENS_SPARK_MASTER` | Spark execution configuration |
| `REVIEWLENS_CONSOLE_CHECKPOINT` | Console checkpoint location |
| `REVIEWLENS_NLP_OUTPUT` | Local NLP output root |
| `REVIEWLENS_NLP_TRIGGER` | NLP trigger interval |
| `REVIEWLENS_NLP_MAX_BATCH_ROWS` | Maximum NLP processing chunk size |
| `REVIEWLENS_T5_BATCH_SIZE` | T5 inference batch size |
| `REVIEWLENS_T5_THREADS` | T5 inference thread count |
| `REVIEWLENS_T5_GRAPHS` | T5 model graph directory |
| `REVIEWLENS_T5_TOKENIZER` | T5 tokenizer file |
| `REVIEWLENS_AMAZON_MODEL` | Amazon sentiment model location |
| `REVIEWLENS_FEATURE_ALIASES` | Custom feature normalization aliases |
| `EVENT_TIME_WINDOW` | Window duration override |
| `EVENT_TIME_WATERMARK` | Watermark delay override |
| `EVENT_TIME_STARTING_OFFSETS` | Initial offsets for a new event-time query |
| `EVENT_TIME_COLLECTION` | Window collection override |
| `EVENT_TIME_CHECKPOINT` | Event-time checkpoint override |

The Python producer loads configuration from `.env`.

The Scala streaming application reads environment variables from the process environment.

Credentials and local configuration files must not be committed to the repository.

### 8.3 Streaming Execution Arguments

The streaming application supports:

```text
KafkaStreamConsumer <topic> <sink-mode> <starting-offsets>
```

Supported sink modes:

- `console`
- `mongodb`
- `local-json`

Supported starting offsets:

- `earliest`
- `latest`

Explicit sink and starting-offset arguments take precedence over their corresponding environment variables.

The Kafka broker is resolved from `REVIEWLENS_KAFKA_BOOTSTRAP`, then `KAFKA_BOOTSTRAP_SERVERS`, and finally the default broker address.

### 8.4 Execution Examples

Console testing:

```bash
sbt "runMain reviewlens.streaming.KafkaStreamConsumer reviews_enrichment_test console earliest"
```

MongoDB review storage:

```bash
sbt "runMain reviewlens.streaming.KafkaStreamConsumer reviews_enrichment_test mongodb earliest"
```

Local NLP processing:

```bash
sbt "runMain reviewlens.streaming.KafkaStreamConsumer reviews_enrichment_test local-json earliest"
```

MongoDB mode requires a valid MongoDB connection URI.

Local NLP mode requires the configured NLP model assets and tokenizer.

The static product catalog must be available for all three main execution modes.

Event-time analytics:

```bash
sbt "runMain reviewlens.streaming.EventTimeStream reviews mongodb"
```

The event-time query also supports `console`. MongoDB mode requires `MONGODB_URI`. Use a fresh checkpoint and isolated collection for changed window settings or test replays.

### 8.5 Checkpoint Management

Each execution mode maintains its own checkpoint configuration.

| Mode | Default Checkpoint |
|---|---|
| Console | `data/checkpoints/<topic>_console` |
| MongoDB | `data/checkpoints/reviews` |
| Local NLP | `artifacts/live_nlp/<topic>/checkpoint` |
| Event-time | `data/checkpoints/<topic>_event_time_<sink>` |

The default local NLP batch output directory is:

```text
artifacts/live_nlp/<topic>/batches
```

Existing Spark checkpoints determine recovery offsets when a streaming query is restarted.

The configured starting offsets apply when a new streaming query starts without an existing checkpoint.

Local NLP output is bound to its original checkpoint, Kafka broker, topic, and Spark query identifier.

Already published local NLP batches are not processed again by the local batch writer.

Fresh checkpoint and output locations should be used when testing changed processing logic or output schemas.

## 9. Design Principles

- Maintain a modular Python and Scala codebase.
- Use Scala for Spark-based preparation, streaming, NLP integration, and analytics.
- Use Python for targeted review retrieval and Kafka production.
- Preserve original customer review event time.
- Maintain consistent data schemas across components.
- Use `parent_asin` as the common product reference.
- Use deterministic review and feedback identifiers.
- Separate product metadata, reviews, feedback, analytics, and reports.
- Avoid unnecessary duplication of detailed product metadata.
- Use broadcast joins for small static lookup datasets.
- Validate records before downstream processing.
- Preserve original review text separately from NLP-preprocessed text.
- Reuse NLP models across micro-batches.
- Bound NLP inference batch sizes.
- Preserve failed inference outcomes without inventing sentiment labels.
- Support checkpoint-based streaming recovery.
- Use idempotent database writes.
- Publish complete local NLP batches atomically.
- Separate configuration from implementation.
- Do not commit credentials or large generated datasets.
- Distinguish original Amazon ratings from selected review statistics.
- Evaluate approximate analytics against equivalent exact calculations.
- Generate LLM reports using structured analytical evidence.
- Prioritize a working and measurable end-to-end pipeline.
- Document execution requirements and implementation limitations.

## 10. Implementation and Validation Results

### 10.1 Offline Data Preparation

| Validation Metric | Result |
|---|---:|
| Selected brands | 10 |
| Selected products | 50 |
| Final reviews | 24,336 |
| Unique review identifiers | 24,336 |
| Invalid reviews | 0 |
| Duplicate review identifiers | 0 |
| Out-of-order review records | 0 |
| Reviews without matching products | 0 |

The final dataset passed the implemented schema, chronological ordering, uniqueness, and product coverage checks.

### 10.2 Final Review Distribution

| Brand | Products | Selected Reviews |
|---|---:|---:|
| Amazon Basics | 5 | 2,500 |
| Apple | 5 | 2,123 |
| ASUS | 5 | 2,389 |
| Fintie | 5 | 2,324 |
| Logitech | 5 | 2,500 |
| Samsung | 5 | 2,500 |
| SanDisk | 5 | 2,500 |
| Sony | 5 | 2,500 |
| TP-Link | 5 | 2,500 |
| UGREEN | 5 | 2,500 |
| **Total** | **50** | **24,336** |

### 10.3 Kafka Producer Test

| Metric | Result |
|---|---:|
| Published reviews | 30 |
| Configured replay rate | 3 reviews/sec |
| Observed replay rate | 2.99 reviews/sec |
| Failed message publications | 0 |

### 10.4 Streaming Enrichment Test

| Metric | Result |
|---|---:|
| Loaded product metadata records | 50 |
| Unique product identifiers | 50 |
| Invalid product metadata records | 0 |
| Consumed reviews | 30 |
| Successfully enriched reviews | 30 |
| Unmatched reviews | 0 |
| Enriched review fields | 13 |

The test was completed before combining the metadata enrichment consumer with the NLP streaming implementation.

### 10.5 MongoDB Storage and Replay Test

| Metric | Initial Execution | Replay Execution |
|---|---:|---:|
| Processed reviews | 30 | 30 |
| Matched documents | 0 | 30 |
| Modified documents | 0 | 30 |
| Newly inserted documents | 30 | 0 |

Final MongoDB verification confirmed:

- Total stored reviews: 30.
- Unique review identifiers: 30.
- Duplicate reviews: 0.
- Missing product metadata: 0.
- All expected enriched review fields present.

The test confirms successful Kafka consumption, Spark metadata enrichment, MongoDB storage, and duplicate prevention during repeated processing.

### 10.6 NLP Implementation and Evaluation

The NLP component includes:

- T5-based aspect–opinion–sentiment extraction.
- Conditional Amazon sentiment fallback.
- Feature normalization.
- Grounded opinion validation.
- Deterministic feedback identifiers.
- Inference status tracking.
- Local streaming output.
- Regression test implementations.
- Kafka streaming benchmark implementation.

Detailed NLP model evaluation and benchmarking are documented separately in:

- [NLP Implementation](../tasks/nlp_implementation.md)
- [NLP Evaluation](nlp_evaluation.md)

### 10.7 Combined Consumer Compilation

After combining the product metadata enrichment and NLP streaming implementations, the following compilation checks were completed:

| Validation | Result |
|---|---|
| Main Scala compilation | Passed |
| Main Scala sources compiled | 17 |
| Test Scala compilation | Passed |
| Test Scala sources compiled | 4 |
| Compilation errors | 0 |
| Deprecation warnings | Non-blocking |

Commands:

```bash
sbt compile
sbt "Test / compile"
```

These results confirm compilation compatibility between the combined streaming consumer, NLP implementation, analytics components, and existing test interfaces.

Compilation does not replace runtime integration testing or execution of the NLP regression tests.

### 10.8 Event-Time Streaming Evaluation

The 100-review correctness test produced 50 windows with zero mismatches or duplicate IDs. Restart preserved existing results; replay matched all 50 documents without inserting new ones. A controlled five-event test accepted four reviews and dropped one row targeting an expired window.

| Metric | 3/sec | 10/sec | 50/sec |
|---|---:|---:|---:|
| Actual producer rate | 2.99 | 9.90 | 48.12 |
| Spark throughput (reviews/sec) | 2.94 | 9.17 | 33.38 |
| Average non-empty batch duration (s) | 7.74 | 8.39 | 9.98 |
| Peak state memory (KiB) | 11.29 | 22.02 | 41.13 |
| Expired states removed | 136 | 136 | 136 |
| Reviews | 1,000 | 1,000 | 1,000 |
| Unique window documents | 150 | 150 | 150 |
| Watermark drops | 0 | 0 | 0 |
| Final Kafka backlog | 0 | 0 | 0 |

All clean runs passed aggregate count, uniqueness and rating consistency checks. Throughput excludes empty batches. The interrupted initial 50/sec run was excluded and repeated with isolated resources. These are standalone finite-workload results, not sustained integrated throughput.

## 11. Architecture Status

| Component | Status |
|---|---|
| Product metadata exploration | Completed |
| Targeted review retrieval | Completed |
| Data cleaning and normalization | Completed |
| Final dataset preparation | Completed |
| Dataset and schema validation | Completed |
| Python Kafka producer | Implemented and tested |
| Kafka integration | Implemented and tested |
| Spark Structured Streaming ingestion | Implemented and tested |
| Stream–static metadata enrichment | Implemented and tested |
| MongoDB review storage | Implemented and tested |
| Duplicate-prevention replay testing | Completed |
| Combined streaming consumer | Compilation passed |
| Combined consumer runtime testing | Pending |
| Product catalog storage | Pending |
| NLP component development | Implemented |
| T5 feature–opinion–sentiment extraction | Implemented |
| Conditional sentiment fallback | Implemented |
| Feature normalization | Implemented |
| NLP local JSON streaming | Implemented |
| NLP checkpoint recovery | Implemented |
| NLP metadata propagation | Pending completion and validation |
| NLP MongoDB feedback storage | Pending |
| Event-time windows | Implemented and tested |
| Watermarking | Implemented and tested |
| Window persistence | Implemented and tested |
| Event-time component performance evaluation | Completed |
| Spark SQL analytics | Implementation available; integration pending |
| Count-Min Sketch | Implementation available; integration pending |
| HyperLogLog | Implementation available; integration pending |
| Probabilistic evaluation | Pending complete validation |
| Incremental LLM reporting | Pending |
| Dashboard integration | Pending |
| Full-dataset performance evaluation | Pending |

## 12. Current Limitations and Evaluation Requirements

The offline preparation pipeline has been validated using all 24,336 selected reviews.

Kafka production, Spark metadata enrichment, and MongoDB review storage have been tested using 30 reviews.

The combined streaming consumer has successfully passed main and test source compilation. Its three execution modes require runtime regression testing after the merge.

The local NLP output contract must preserve product metadata before downstream integration is considered complete.

The MongoDB execution mode currently stores enriched reviews without performing NLP inference. Direct NLP feedback storage in MongoDB remains an integration task.

The selected dataset focuses on products with sufficient available customer feedback and does not represent the complete Electronics product population.

Targeted review retrieval is capped per candidate product. Final chronological sampling therefore operates on the retrieved reviews rather than the complete review history of every product.

Exact reproduction of the retrieved dataset has not been independently verified.

Original Amazon ratings, prices, and product information represent historical dataset snapshots.

The historical review distribution is uneven across years. The 90-day window was selected empirically; the seven-day watermark and five-second trigger were not optimized. Micro-batches frequently exceeded the trigger. The event-time benchmarks do not establish maximum sustainable throughput or full-pipeline performance. Exact per-window equality was verified for 100 reviews; the 1,000-review experiments verified totals, uniqueness and rating consistency. Restart with additional new events was not separately tested.

The current replay rate of three reviews per second is an initial configuration rather than a demonstrated maximum sustainable throughput.

The complete system must be evaluated using:

- End-to-end throughput.
- Processing latency.
- Kafka backlog.
- Spark micro-batch processing performance.
- NLP inference performance.
- NLP metadata preservation.
- Event-time window correctness.
- Late-event handling.
- Checkpoint recovery.
- Duplicate prevention.
- CMS and HLL estimation accuracy.
- Memory consumption.
- Execution time.
- Analytical result correctness.
- Report consistency with analytical evidence.

The architecture will continue to be updated as downstream components are integrated, tested, and evaluated.
