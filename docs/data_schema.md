# ReviewLens — Data Schema

**Version:** 2.0  
**Status:** Implemented and Validated  
**Source:** Amazon Reviews 2023 — Electronics Reviews and Product Metadata  
**Format:** JSON Lines (JSONL)

## 1. Overview

This document defines the data schemas used throughout the ReviewLens pipeline, including data preparation, Kafka ingestion, Spark Structured Streaming, metadata enrichment, MongoDB storage, NLP processing and analytics.

The pipeline uses three main data structures:

- **Product Catalog:** 16 fields containing product information and metadata.
- **Review Record:** 11 fields containing cleaned customer review information.
- **Enriched Review Record:** 13 fields containing review information combined with product brand and product type.

The final prepared dataset contains 24,336 reviews associated with 50 products across 10 brands.

## 2. Product Catalog Schema

**File:** `data/processed/products.jsonl`

Each JSONL line represents one selected product.

| Field | JSON Type | Spark Type | Description |
|---|---|---|---|
| `parent_asin` | String | StringType | Unique parent product identifier |
| `brand` | String | StringType | Normalized product brand extracted from metadata |
| `product_title` | String | StringType | Product title from Amazon metadata |
| `product_type` | String | StringType | Normalized product type used for analytics |
| `product_type_original` | String | StringType | Original leaf category from Amazon metadata |
| `main_category` | String | StringType | Main Amazon product category |
| `categories` | Array | ArrayType(StringType) | Original product category hierarchy |
| `advertised_features` | Array | ArrayType(StringType) | Product features advertised in the metadata |
| `description` | Array | ArrayType(StringType) | Product description |
| `specifications` | String | StringType | Product specifications represented as a JSON-encoded string |
| `amazon_average_rating` | Number | DoubleType | Original Amazon average product rating |
| `amazon_rating_number` | Integer | LongType | Original Amazon product rating count |
| `price` | String | StringType | Product price recorded in the source metadata |
| `images` | Object | StructType | Product image URLs and image variants |
| `available_review_count` | Integer | LongType | Number of cleaned targeted reviews available before final sampling |
| `selected_review_count` | Integer | LongType | Number of reviews selected for the final dataset |

### 2.1 Product Images

The `images` field contains a nested structure:

| Nested Field | Spark Type | Description |
|---|---|---|
| `hi_res` | ArrayType(StringType) | High-resolution image URLs |
| `large` | ArrayType(StringType) | Large image URLs |
| `thumb` | ArrayType(StringType) | Thumbnail image URLs |
| `variant` | ArrayType(StringType) | Image variant labels |

### 2.2 Product Metadata Rules

- `parent_asin` uniquely identifies each product.
- `brand` is extracted from the explicit brand attribute in the original product specifications and normalized to lowercase.
- `product_type` represents a standardized product category selected for the project.
- `product_type_original` preserves the original leaf category.
- `amazon_average_rating` preserves the original Amazon rating rather than calculating an average from the selected reviews.
- `amazon_rating_number` represents the original number of product ratings, not necessarily the number of written reviews.
- `selected_review_count` ranges from 300 to 500 reviews per product.
- `available_review_count` must be greater than or equal to `selected_review_count`.
- Optional descriptive metadata may contain null values or empty arrays.

The original Amazon ratings, prices and product information represent historical dataset snapshots rather than live Amazon values.

Advertised product features are kept separate from customer-mentioned features extracted during NLP processing.

## 3. Review Schema

**File:** `data/processed/reviews_selected.jsonl`

Each JSONL line contains one cleaned customer review represented as a JSON object with 11 fields.

| Field | JSON Type | Spark Type | Nullable | Description |
|---|---|---|---|---|
| `review_id` | String | StringType | No | Deterministic SHA-256 review identifier |
| `asin` | String | StringType | No | Reviewed product or product variant identifier |
| `parent_asin` | String | StringType | No | Parent product identifier used for metadata enrichment |
| `user_id` | String | StringType | No | Customer identifier |
| `rating` | Integer | IntegerType | No | Individual customer rating from 1 to 5 |
| `title` | String | StringType | No | Review title; may be empty |
| `text` | String | StringType | No | Customer review text |
| `timestamp` | Integer | LongType | No | Original Unix timestamp in milliseconds |
| `review_datetime` | String | TimestampType* | No | ISO 8601 UTC review datetime |
| `helpful_vote` | Integer | LongType | Yes | Number of helpful votes |
| `verified_purchase` | Boolean | BooleanType | No | Verified purchase flag |

*`review_datetime` is stored as a JSON string and parsed into `TimestampType` during Spark ingestion.*

All 11 fields must be present in the prepared review dataset. Only `helpful_vote` may contain null.

The original review images are excluded because they are not required for text-based review analysis.

## 4. Enriched Review Schema

The enriched review schema is generated by Spark Structured Streaming after parsing and validating incoming Kafka messages.

The streaming application loads the product catalog as a static Spark DataFrame and performs a broadcast stream–static join using `parent_asin`.

The enriched record contains all 11 original review fields and two additional metadata fields.

| Field | Spark Type | Nullable | Description |
|---|---|---|---|
| `parent_asin` | StringType | No | Parent product identifier |
| `review_id` | StringType | No | Unique review identifier |
| `asin` | StringType | No | Reviewed product or variant identifier |
| `user_id` | StringType | No | Customer identifier |
| `rating` | IntegerType | No | Individual customer rating |
| `title` | StringType | No | Review title |
| `text` | StringType | No | Customer review text |
| `timestamp` | LongType | No | Original Unix timestamp in milliseconds |
| `review_datetime` | TimestampType | No | Original review event time in UTC |
| `helpful_vote` | LongType | Yes | Number of helpful votes |
| `verified_purchase` | BooleanType | No | Verified purchase flag |
| `brand` | StringType | No | Product brand obtained from the product catalog |
| `product_type` | StringType | No | Normalized product type obtained from the product catalog |

The nullable column represents the logical data contract. Spark may internally mark columns as nullable after JSON parsing and left joins.

The streaming application explicitly validates that both enrichment fields are present before writing the micro-batch to MongoDB.

## 5. Data Relationships

The relationship between products and reviews is defined using `parent_asin`.

```text
Product Catalog
    parent_asin (unique product identifier)
          |
          | One-to-Many
          |
Review Records
    parent_asin (product reference)
    review_id   (unique review identifier)
```

Each product is associated with multiple customer reviews, while each selected review belongs to exactly one parent product.

The `asin` field identifies the reviewed product or variant, whereas `parent_asin` provides the common identifier used to associate related reviews with their product metadata.

The metadata enrichment operation follows this relationship:

```text
Review Record (11 fields)
          +
Product Metadata (brand, product_type)
          |
          v
Enriched Review Record (13 fields)
```

The complete product metadata is maintained separately to avoid duplicating large product descriptions, specifications and image structures in every review.

## 6. Validation Rules

### 6.1 Review Validation

- **Identifiers:** `asin`, `parent_asin` and `user_id` must be nonempty strings.
- **Review ID:** Must be a unique, 64-character lowercase hexadecimal SHA-256 hash.
- **Rating:** Must be an integer between 1 and 5.
- **Title:** May be empty but must be a string.
- **Text:** Must be a nonempty string after trimming.
- **Whitespace:** Leading and trailing whitespace is removed, and repeated whitespace is collapsed.
- **Timestamp:** Must be a valid, nonnegative Unix timestamp in milliseconds.
- **Datetime:** Must represent the same timestamp in UTC, formatted as `YYYY-MM-DDTHH:MM:SS.sssZ`.
- **Helpful votes:** Must be a nonnegative integer or null.
- **Verified purchase:** Must be a Boolean.
- **Chronological order:** Final review records are sorted by `timestamp`, followed by `review_id`.

### 6.2 Product Catalog Validation

- The final catalog contains exactly 50 unique products.
- The selected products belong to 10 brands.
- Each brand contains exactly five selected products.
- Every product has a valid parent identifier, brand and normalized product type.
- Every selected product has at least 300 available cleaned reviews.
- Each product contributes between 300 and 500 reviews to the final dataset.
- Product metadata identifiers must not contain duplicates.

### 6.3 Referential Integrity

Every selected review must have a matching `parent_asin` in the final product catalog.

The offline preparation pipeline verifies this relationship before exporting the final dataset.

During streaming, the product catalog is validated before the streaming query starts. A left join preserves unmatched reviews so they can be detected explicitly.

If any review does not have matching product metadata, the streaming application stops processing the affected micro-batch rather than silently storing incomplete records.

## 7. Review ID Generation

Each review receives a deterministic SHA-256 identifier based on the following original values:

```text
[user_id, asin, timestamp, text]
```

The Scala data preparation pipeline uses Jackson to serialize the original values into a JSON array representation.

The serialized representation is encoded as UTF-8 and hashed using SHA-256.

The hash is generated before text normalization to preserve the identity of the original review.

Identical original input values produce the same review identifier.

The `review_id` is used for:

- Duplicate detection during data preparation.
- Identifying reviews throughout the streaming pipeline.
- MongoDB upsert operations.
- Associating NLP feedback with its source review.

## 8. Pipeline Usage

### 8.1 Data Preparation

Scala Spark performs product metadata exploration, targeted product selection, review cleaning, validation and final dataset preparation.

The preparation stage generates:

```text
data/processed/products.jsonl
data/processed/reviews_selected.jsonl
```

### 8.2 Kafka Producer

The Python producer reads the final review dataset and publishes one review per Kafka message.

Each message contains the original 11-field review schema.

The `parent_asin` is used as the Kafka message key.

The producer replays reviews at a configurable rate, with an initial default of three reviews per second.

### 8.3 Spark Structured Streaming

Spark performs the following operations:

1. Consume review messages from Kafka.
2. Parse incoming JSON using the predefined review schema.
3. Validate incoming review records.
4. Load and validate the static product catalog.
5. Perform a broadcast stream–static join using `parent_asin`.
6. Add `brand` and `product_type`.
7. Validate metadata completeness.
8. Run NLP and write reviews and feedback to Atlas in MongoDB mode, or display enriched rows in console mode.

The original `review_datetime` is preserved as the event-time field for subsequent windowing and watermarking.

### 8.4 MongoDB Storage

The `reviewlens` database holds separate collections, named `reviews` and `feedback` by default. Each document has a MongoDB-generated `_id`. Review and feedback event timestamps are serialized as UTC strings. The pipeline emits explicit nulls for nullable fields and omits the internal Kafka arrival time.

#### Reviews

The flat review document contains the 13 [enriched review fields](#4-enriched-review-schema) and the following six NLP fields. It can also contain unrelated fields maintained by downstream components.

| Field | Type | Meaning |
|---|---|---|
| `nlp_text` | String | Cleaned text used for inference |
| `extraction_status` | String | `classified` when feedback is present, `inference_failure` when fallback was attempted without a label, otherwise the T5 status |
| `t5_status` | String | `feature_scored`, `insufficient_evidence`, `no_triplets`, `empty_text`, or `inference_failure` |
| `fallback_status` | String | `not_run`, `scored`, or `inference_failure` |
| `fallback_reason` | String or null | `t5_inference_failure`, `targetless_complaint`, `empty_preprocessed_text`, or `no_retained_feature_opinion` |
| `input_truncated` | Boolean | Whether T5 used less than the full cleaned text |

#### Feedback

Each review can contribute zero or more feedback documents. Join them to `reviews` on `review_id`.

| Fields | Type and meaning |
|---|---|
| `feedback_id` | 64-character hexadecimal SHA-256 identifier |
| `review_id`, `parent_asin`, `asin`, `user_id` | String identifiers copied from the review |
| `brand`, `product_type` | Required strings copied from the review's catalog join |
| `event_timestamp` | UTC date-time string copied from `review_datetime` |
| `feedback_type` | `feature` or `general` |
| `feature_raw`, `feature_normalized`, `opinion` | Nonempty strings for feature feedback. Null for general feedback. |
| `feature_start`, `feature_end`, `opinion_start`, `opinion_end` | Zero-based, half-open UTF-16 offsets into `nlp_text` for feature feedback. Null for general feedback. |
| `sentiment` | `positive` or `negative` |
| `sentiment_model`, `model_version` | String model identifier and pinned revision |
| `source_text`, `nlp_text` | Original and cleaned review text |
| `extraction_status` | `classified` |
| `fallback_reason` | Null for feature feedback. For general feedback, `t5_inference_failure`, `targetless_complaint`, or `no_retained_feature_opinion`. |

Feature IDs derive from the review ID, parent ASIN, feature and opinion spans, and polarity. General IDs derive from the review ID and general scope. The same input and extraction produce the same IDs.

The optional local JSON sink stores the enriched review under `review`, the six NLP fields at the top level, and a `feedback` array with the same feedback fields. The operational Atlas sink stores the two document types separately. See [write ordering and indexes](architecture.md#48-mongodb-storage).

### 8.5 NLP Processing and Analytics

The enriched review schema provides the information required for downstream NLP processing and analytics.

- `text` provides the customer review content.
- `review_id` associates extracted feedback with its source review.
- `parent_asin` associates feedback with a specific product.
- `brand` and `product_type` support grouped analysis.
- `review_datetime` supports historical and temporal analysis.

NLP feedback and analytical results are downstream data structures and are maintained separately from the base review documents.

The intended analytical hierarchy is:

```text
Brand
  └── Product Type
        └── Product
              └── Customer-Mentioned Feature
                    └── Customer Opinions and Sentiment
```

## 9. Implementation Files

| File | Responsibility |
|---|---|
| `data_download/download_data.py` | Retrieve targeted customer reviews |
| `src/main/scala/reviewlens/preparation/ExploreMetadata.scala` | Explore product metadata and candidate products |
| `src/main/scala/reviewlens/preparation/PrepareMetadata.scala` | Select products and generate the final datasets |
| `src/main/scala/reviewlens/preparation/CleanData.scala` | Clean and normalize customer reviews |
| `src/main/scala/reviewlens/preparation/ValidateData.scala` | Validate review records and product coverage |
| `producer/producer.py` | Replay prepared reviews into Kafka |
| `src/main/scala/reviewlens/streaming/ReviewSchema.scala` | Define the incoming review schema |
| `src/main/scala/reviewlens/streaming/ReviewValidator.scala` | Validate incoming streaming reviews |
| `src/main/scala/reviewlens/streaming/KafkaStreamConsumer.scala` | Consume, enrich and store streaming reviews |

The streaming validator performs basic validation of incoming records. Full data contract enforcement remains part of the offline preparation and validation process.

## 10. Implementation and Validation Results

### 10.1 Final Dataset Validation

| Metric | Result |
|---|---:|
| Selected brands | 10 |
| Selected products | 50 |
| Products per brand | 5 |
| Final selected reviews | 24,336 |
| Unique review IDs | 24,336 |
| Invalid reviews | 0 |
| Duplicate review IDs | 0 |
| Out-of-order review records | 0 |
| Reviews without matching products | 0 |
| Review schema fields | 11 |
| Product catalog fields | 16 |
| Minimum selected reviews per product | 300 |
| Maximum selected reviews per product | 500 |

The final dataset covers historical reviews from February 2007 to April 2023.

### 10.2 Streaming Enrichment Validation

| Metric | Result |
|---|---:|
| Loaded product metadata records | 50 |
| Unique product identifiers | 50 |
| Invalid product metadata records | 0 |
| Consumed test reviews | 30 |
| Successfully enriched reviews | 30 |
| Unmatched reviews | 0 |
| Enriched review schema fields | 13 |

### 10.3 MongoDB Storage and Replay Validation

The earlier enrichment-only storage test was performed using an isolated MongoDB collection named `reviews_enrichment_test`.

| Metric | Initial Execution | Replay Execution |
|---|---:|---:|
| Processed reviews | 30 | 30 |
| Matched documents | 0 | 30 |
| Modified documents | 0 | 30 |
| Newly inserted documents | 30 | 0 |

The final MongoDB validation confirmed:

- Total stored reviews: 30.
- Unique review IDs: 30.
- Duplicate reviews: 0.
- Missing metadata: 0.
- Stored fields: all 13 expected review fields plus `_id`.

The replay test confirmed that processing the same Kafka messages again did not create additional review documents.

## 11. Current Scope and Limitations

The product catalog, review schema and enriched review schema have been implemented and validated.

The offline dataset validation covers all 24,336 selected reviews. The streaming enrichment, MongoDB storage and replay tests have been completed using a 30-review test dataset.

The [NLP replay and performance results](nlp_evaluation.md#integrated-mongodb-benchmark) document the earlier 30- and 300-review cohorts. Later historical runs validated [NLP storage and reporting](llm_reporting.md#full-historical-production-run-on-13-december-2026) and [event-time windowing](../tasks/event_time_streaming.md#full-historical-dataset-execution) at full dataset scale. The product catalog remains a local JSONL file.

Future changes affecting field names, data types, relationships or validation rules must be reflected in this document.