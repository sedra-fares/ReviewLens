# ReviewLens — System Architecture

**Version:** 2.0  
**Status:** Core Data Pipeline Implemented — Downstream Integration in Progress

## 1. Project Overview

ReviewLens is an AI-powered customer feedback intelligence platform that processes customer reviews using big data technologies, natural language processing, probabilistic data structures, and large language models.

The system combines offline data preparation, simulated real-time streaming, feature-level sentiment analysis, historical analytics, and incremental report generation.

ReviewLens aims to help users understand customer opinions about products, identify frequently discussed features and complaints, monitor changes in customer feedback over time, and generate meaningful product-level insights.

The system organizes customer feedback according to the following analytical hierarchy:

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
- Product titles.
- Product categories.
- Advertised features.
- Product descriptions and specifications.
- Original Amazon average ratings.
- Original Amazon rating counts.
- Prices and product images.

The `parent_asin` field connects product metadata with customer reviews.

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

The dataset is prepared to provide sufficient customer feedback for product-level and feature-level analysis.

Original Amazon ratings and product information represent historical metadata snapshots.

## 3. Overall System Architecture

ReviewLens follows a hybrid architecture that combines offline batch preparation with real-time stream processing.

```text
Amazon Reviews 2023
        |
        +---------------------------+
        |                           |
 Product Metadata            Customer Reviews
        |                           |
        +-------------+-------------+
                      |
          Scala Spark Data Preparation
                      |
          +-----------+-----------+
          |                       |
    products.jsonl       reviews_selected.jsonl
          |                       |
          |                Python Kafka Producer
          |                       |
          |                     Kafka
          |                       |
          +-----------> Spark Structured Streaming
                              |
                       Review Validation
                              |
                    Stream–Static Metadata Join
                              |
                       Enriched Reviews
                              |
                    +---------+---------+
                    |                   |
              MongoDB Reviews      NLP Processing
                                        |
                              Feature–Opinion–Sentiment
                                     Extraction
                                        |
                               Feature Normalization
                                        |
                              Enriched Customer Feedback
                                        |
                    +-------------------+-------------------+
                    |                   |                   |
              Event-Time             CMS and          MongoDB Feedback
              Aggregations             HLL
                    |                   |                   |
                    +-------------------+-------------------+
                                        |
                              MongoDB Analytics Storage
                                        |
                                 Spark SQL Analytics
                                        |
                              Incremental LLM Reporting
                                        |
                                Streamlit Dashboard
```

The complete product catalog is also intended to be stored in a separate MongoDB collection for product information retrieval and dashboard presentation.

The architecture represents the complete intended system. Downstream NLP, stateful streaming analytics, probabilistic structures, reporting, and dashboard integration are subsequent implementation stages.

## 4. System Components

### 4.1 Offline Data Preparation

**Technology:** Scala and Apache Spark SQL/DataFrames.

The offline preparation stage constructs the final product catalog and customer review dataset.

The preparation workflow includes:

1. Explore the Electronics product metadata.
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
14. Sort the final reviews chronologically.
15. Validate the final product catalog and review dataset.

The final review selection uses systematic chronological sampling for products with more than 500 available cleaned reviews.

Products with between 300 and 500 available cleaned reviews retain all their available reviews.

The preparation stage generates two final datasets:

| File | Purpose |
|---|---|
| `data/processed/products.jsonl` | Complete metadata for the 50 selected products |
| `data/processed/reviews_selected.jsonl` | Final dataset containing 24,336 cleaned reviews |

The product catalog contains 16 fields, while the prepared review schema contains 11 fields.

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
- Supports limiting the number of published reviews for testing.
- Uses Kafka acknowledgements, retries, and idempotent producer configuration.
- Reports message production statistics.

Reviews from different brands and products are published into a shared Kafka topic.

The default replay rate is three reviews per second. Higher replay rates can be evaluated during performance testing.

Kafka provides a buffer between the producer and downstream Spark processing.

**Status:** Implemented and tested.

### 4.3 Spark Structured Streaming

**Technology:** Apache Spark Structured Streaming using Scala.

Spark consumes incoming Kafka review messages and performs validation, metadata enrichment, and downstream processing.

#### Implemented Functionality

- Configurable Kafka bootstrap servers.
- Configurable Kafka topic selection.
- Configurable starting offsets.
- Parsing incoming JSON using the agreed 11-field review schema.
- Conversion of `review_datetime` into Spark `TimestampType`.
- Validation of incoming review records.
- Filtering invalid reviews.
- Loading the static product catalog.
- Validating product metadata before starting the streaming query.
- Broadcast stream–static metadata enrichment.
- Detection of unmatched product references.
- Micro-batch processing using `foreachBatch`.
- Console testing mode.
- MongoDB storage mode.
- Configurable MongoDB collection.
- Checkpoint-based streaming recovery.
- Bulk upserts using `review_id`.
- Micro-batch caching and resource cleanup.

#### Planned Functionality

- Integration with the NLP processing components.
- Event-time windowed aggregations.
- Watermarking for late-arriving events.
- Stateful streaming analytics.
- Integration of probabilistic data structures.
- Storage of streaming analytical results.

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

The left join allows unmatched reviews to be detected explicitly. If a micro-batch contains reviews without matching product metadata, processing fails rather than silently storing incomplete review records.

The complete product metadata is maintained separately to avoid duplicating descriptions, specifications, and images in every review.

**Status:** Implemented and tested.

### 4.5 NLP and Feature-Level Feedback Extraction

**Technologies:** Scala-based NLP integration, pretrained transformer models, and large language models.

The NLP component analyzes enriched customer reviews to extract structured product feedback.

The primary objective is to identify:

- Customer-mentioned product features or aspects.
- Customer opinions about those features.
- Sentiment associated with each opinion.

A pretrained T5-based aspect–opinion–sentiment extraction model is used to extract structured feedback from customer review text.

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

The NLP workflow includes:

1. Prepare review text for model inference.
2. Extract feature–opinion–sentiment relationships using T5.
3. Validate the extracted feedback.
4. Apply the Amazon DistilBERT sentiment model as a conditional fallback when required.
5. Normalize semantically equivalent feature names.
6. Associate each feedback record with its source review and product.
7. Store structured feedback for subsequent analytics.

Feature normalization groups different expressions referring to the same product characteristic.

For example:

```text
battery duration
battery performance
battery backup
        |
        v
Battery Life
```

Advertised product features from the product catalog remain separate from customer-mentioned features extracted from reviews.

The structured feedback is intended to preserve references to the source review, product, brand, product type, extracted feature, opinion, sentiment, and original event time.

**Status:** NLP component development and streaming integration are in progress.

### 4.6 Event-Time Processing

The system preserves the original customer review timestamp throughout the pipeline.

The event-time field is:

```text
review_datetime
```

Spark processes this field as `TimestampType` using UTC.

The prepared review dataset is replayed in chronological order to support historical event-time processing.

The planned stateful streaming component uses:

- Event-time windows.
- Watermarks.
- Windowed aggregations.
- Late-event handling.
- Checkpoint-based state recovery.

The intended analytics include:

- Review activity over time.
- Feature discussion frequencies.
- Sentiment distributions over time.
- Complaint frequency trends.
- Changes in customer feedback across historical periods.

Window duration and watermark delay will be selected based on the historical review distribution and streaming evaluation.

Event time represents the original review creation time, while processing time represents when Spark processes the replayed review.

**Status:** Planned.

### 4.7 Probabilistic Data Structures

The project uses probabilistic data structures to support scalable approximate analytics over customer feedback.

#### Count-Min Sketch (CMS)

Count-Min Sketch estimates the frequency of customer-mentioned features and complaints.

Potential applications include:

- Frequently discussed product features.
- Frequently reported negative feedback.
- Emerging complaint patterns.
- Approximate feature frequencies within product-level or temporal groups.

#### HyperLogLog (HLL)

HyperLogLog estimates the number of distinct customers associated with product feedback.

Potential applications include:

- Distinct customers discussing a product feature.
- Distinct customers reporting a complaint.
- Distinct customers associated with a product or analytical group.

CMS and HLL are intended to support streaming analytics and will be evaluated against equivalent exact Spark calculations.

The evaluation includes:

- Estimation error.
- Relative error.
- Memory usage.
- Execution time.
- Scalability under increasing input volume or cardinality.

The final parameters, grouping strategy, and state management approach will be determined during implementation and evaluation.

**Status:** Development and integration pending completion.

### 4.8 MongoDB Storage

**Technology:** MongoDB Atlas and the MongoDB Scala Driver.

MongoDB provides persistent storage for processed reviews, product metadata, extracted feedback, analytical results, and generated reports.

The system separates different data entities into dedicated collections.

| Collection | Purpose | Status |
|---|---|---|
| `products` | Complete product catalog | Planned |
| `reviews` | Enriched customer reviews | Implemented and tested using an isolated test collection |
| `feedback` | Structured feature–opinion–sentiment records | Planned |
| Streaming analytics collections | Event-time aggregation results | Planned |
| Batch analytics collections | Spark SQL analytical results | Integration in progress |
| Probabilistic evaluation collections | CMS and HLL evaluation results | Planned |
| Report collections | Versioned LLM-generated reports | Planned |

The final names and schemas of downstream analytical collections will be defined during their implementation.

#### Review Storage

Spark writes enriched review records using bulk MongoDB operations.

Each review is identified using its deterministic `review_id`.

The application uses `ReplaceOneModel` with upsert enabled.

This allows existing review documents to be matched and replaced rather than inserting additional copies during repeated processing.

A unique index on `review_id` should be maintained to enforce uniqueness at the database level.

The review storage operation has been tested by replaying the same 30 Kafka messages twice.

The final collection contained exactly 30 unique reviews with no missing product metadata.

#### Product Storage

The complete product catalog is intended to be stored separately using `parent_asin` as the unique product identifier.

This allows the dashboard and analytics components to retrieve detailed product information without duplicating it in review documents.

#### Feedback Storage

Extracted NLP feedback is intended to be stored separately from the base review collection.

This preserves the relationship between a review and its potentially multiple extracted feedback records.

Separating feedback from review documents also prevents review replacement operations from overwriting downstream NLP results.

### 4.9 Spark SQL and Batch Analytics

**Technologies:** Apache Spark SQL and DataFrames.

Spark SQL supports analytical queries over stored reviews, product metadata, and structured customer feedback.

The analytical objectives include:

- Review counts by brand, product type, and product.
- Product coverage statistics.
- Sentiment distributions.
- Frequently discussed product features.
- Positive and negative feedback frequencies.
- Distinct customers discussing product features.
- Historical sentiment and complaint trends.
- Exact calculations for CMS and HLL evaluation.
- Product-level analytical summaries for report generation.

The original Amazon average rating is retrieved from the product catalog rather than recalculated from the selected review sample for product presentation.

Individual customer ratings remain available for analytical processing.

Spark SQL results provide structured evidence for the dashboard and LLM reporting component.

**Status:** Analytics development in progress.

### 4.10 Incremental LLM Reporting

The LLM reporting component generates structured product-level summaries using analytical results and extracted customer feedback.

The reporting workflow is intended to:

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
reviews_selected.jsonl
        |
Python Kafka Producer
        |
Kafka
        |
Spark Structured Streaming
        |
JSON Parsing and Review Validation
        |
Broadcast Join with products.jsonl
        |
Enriched Reviews
        |
        +--> MongoDB Review Storage
        |
        +--> NLP Processing and Streaming Analytics
```

### 5.3 Analytics and Reporting Flow

```text
Structured Customer Feedback
        |
        +--> Event-Time Aggregations
        |
        +--> CMS and HLL
        |
        +--> MongoDB Storage
                  |
             Spark SQL
                  |
          Analytical Results
                  |
          LLM Report Generation
                  |
          Streamlit Dashboard
```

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
- Streaming integration testing.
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
| Sentiment fallback | Amazon DistilBERT model |
| Probabilistic analytics | Count-Min Sketch and HyperLogLog |
| Database | MongoDB Atlas |
| MongoDB driver | MongoDB Scala Driver 5.13.0 |
| Batch analytics | Spark SQL and DataFrames |
| Intelligent reporting | Large Language Model |
| Dashboard | Streamlit |
| Local infrastructure | Docker Compose |
| Version control | Git and GitHub |

## 8. Configuration and Finalized Decisions

| Configuration | Value |
|---|---|
| Main Kafka topic | `reviews` |
| Enrichment test topic | `reviews_enrichment_test` |
| Default replay rate | 3 reviews per second |
| Kafka message key | `parent_asin` |
| Producer dataset | `data/processed/reviews_selected.jsonl` |
| Static product catalog | `data/processed/products.jsonl` |
| Product join key | `parent_asin` |
| Review unique identifier | `review_id` |
| Event-time field | `review_datetime` |
| Spark session timezone | UTC |
| Default streaming sink | MongoDB |
| Default starting offsets | `latest` |
| MongoDB database | `reviewlens` |
| Default MongoDB review collection | `reviews` |
| MongoDB bulk write group size | 500 documents |
| Default checkpoint location | `data/checkpoints/reviews` |

Configuration values are maintained separately from implementation using environment variables and execution arguments.

The Python producer loads configuration from `.env`.

The Scala streaming application reads environment variables from the process environment.

The streaming application supports the following execution arguments:

```text
KafkaStreamConsumer <topic> <sink-mode> <starting-offsets>
```

Supported sink modes:

- `console`
- `mongodb`

Supported starting offsets:

- `earliest`
- `latest`

Existing Spark checkpoints determine recovery offsets when a streaming query is restarted.

Separate Kafka topics, MongoDB collections, and checkpoint locations are used for isolated integration tests.

## 9. Design Principles

- Maintain a modular Python and Scala codebase.
- Use Scala for Spark-based preparation, streaming, and analytics.
- Use Python for targeted review retrieval and Kafka production.
- Preserve the original review event time.
- Maintain consistent data schemas across components.
- Use `parent_asin` as the common product reference.
- Use deterministic review identifiers.
- Separate product metadata, reviews, extracted feedback, and analytical results.
- Avoid unnecessary duplication of product metadata.
- Use broadcast joins for small static lookup datasets.
- Validate data before downstream processing.
- Support checkpoint-based streaming recovery.
- Use idempotent database writes.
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

### 10.2 Kafka Producer Test

| Metric | Result |
|---|---:|
| Published reviews | 30 |
| Configured replay rate | 3 reviews/sec |
| Observed replay rate | 2.99 reviews/sec |
| Failed message publications | 0 |

### 10.3 Streaming Enrichment Test

| Metric | Result |
|---|---:|
| Loaded product metadata records | 50 |
| Unique product identifiers | 50 |
| Invalid product metadata records | 0 |
| Consumed reviews | 30 |
| Successfully enriched reviews | 30 |
| Unmatched reviews | 0 |
| Enriched review fields | 13 |

### 10.4 MongoDB Storage and Replay Test

| Metric | Initial Execution | Replay Execution |
|---|---:|---:|
| Processed reviews | 30 | 30 |
| Matched documents | 0 | 30 |
| Modified documents | 0 | 30 |
| Newly inserted documents | 30 | 0 |

Final MongoDB verification confirmed:

- Total stored reviews: 30.
- Unique review IDs: 30.
- Duplicate reviews: 0.
- Missing product metadata: 0.
- All expected enriched review fields present.

The test confirms successful Kafka consumption, Spark metadata enrichment, MongoDB storage, and duplicate prevention during repeated processing.

## 11. Architecture Status

| Component | Status |
|---|---|
| Product metadata exploration | Completed |
| Targeted review retrieval | Completed |
| Data cleaning and normalization | Completed |
| Final dataset preparation | Completed |
| Dataset and schema validation | Completed |
| Python Kafka producer | Completed |
| Kafka integration | Completed |
| Spark Structured Streaming ingestion | Completed |
| Stream–static metadata enrichment | Completed |
| MongoDB review storage | Implemented and tested |
| Duplicate-prevention replay testing | Completed |
| Product catalog storage | Pending |
| NLP component development | In progress |
| NLP streaming integration | Pending |
| Event-time windows | Pending |
| Watermarking | Pending |
| Spark SQL analytics | In progress |
| Count-Min Sketch | Pending completion |
| HyperLogLog | Pending completion |
| Probabilistic evaluation | Pending |
| Incremental LLM reporting | Pending |
| Dashboard integration | Pending |
| Full-dataset performance evaluation | Pending |

## 12. Current Limitations and Evaluation Requirements

The offline preparation pipeline has been validated using all 24,336 selected reviews.

The Kafka, Spark enrichment, and MongoDB integration tests have been completed using 30 reviews. Full-dataset streaming performance has not yet been evaluated.

The selected dataset focuses on products with sufficient available customer feedback and does not represent the complete Electronics product population.

Targeted review retrieval is capped per candidate product. Final chronological sampling therefore operates on the retrieved reviews rather than the complete review history of every product.

Original Amazon ratings, prices, and product information represent historical dataset snapshots.

The historical review distribution is uneven across years. Event-time window duration and watermark delay must account for this distribution.

The current replay rate of three reviews per second is an initial configuration rather than a demonstrated maximum sustainable throughput.

The complete system must be evaluated using:

- End-to-end throughput.
- Processing latency.
- Kafka backlog.
- Spark micro-batch processing performance.
- NLP inference performance.
- Late-event handling.
- Checkpoint recovery.
- Duplicate prevention.
- CMS and HLL estimation accuracy.
- Memory consumption.
- Execution time.
- Analytical result correctness.

The architecture will continue to be updated as downstream components are implemented, integrated, and evaluated.