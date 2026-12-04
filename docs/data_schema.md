# ReviewLens — Review Data Schema

**Version:** 1.0  
**Status:** Defined  
**Source:** Amazon Reviews 2023 — Electronics  
**Format:** JSON Lines (JSONL)

## 1. Overview

This document defines the standard review record used across the ReviewLens pipeline, including data preparation, Kafka, Spark, NLP processing and analytics.

Each JSONL line contains one review represented as a JSON object with 11 fields.

## 2. Review Schema

| Field | JSON Type | Spark Type | Nullable | Description |
|---|---|---|---|---|
| `review_id` | String | StringType | No | Deterministic SHA-256 review identifier |
| `asin` | String | StringType | No | Product identifier |
| `parent_asin` | String | StringType | No | Parent product identifier |
| `user_id` | String | StringType | No | Customer identifier |
| `rating` | Integer | IntegerType | No | Rating from 1 to 5 |
| `title` | String | StringType | No | Review title; may be empty |
| `text` | String | StringType | No | Review text |
| `timestamp` | Integer | LongType | No | Unix timestamp in milliseconds |
| `review_datetime` | String | TimestampType* | No | ISO 8601 UTC review datetime |
| `helpful_vote` | Integer | LongType | Yes | Number of helpful votes |
| `verified_purchase` | Boolean | BooleanType | No | Verified purchase flag |

*`review_datetime` is stored as a JSON string and must be parsed into `TimestampType` during Spark ingestion.*

All 11 fields must be present. Only `helpful_vote` may contain `null`.

## 3. Validation Rules

- **Identifiers:** `asin`, `parent_asin` and `user_id` must be nonempty strings.
- **Review ID:** Must be a unique, 64-character lowercase hexadecimal SHA-256 hash.
- **Rating:** Must be an integer between 1 and 5.
- **Title:** May be empty but must be a string.
- **Text:** Must be a nonempty string after trimming.
- **Whitespace:** Leading/trailing whitespace is removed, and repeated whitespace is collapsed.
- **Timestamp:** Must be a valid, nonnegative Unix timestamp in milliseconds.
- **Datetime:** Must represent the same timestamp in UTC, formatted as `YYYY-MM-DDTHH:MM:SS.sssZ`.
- **Helpful votes:** Must be a nonnegative integer or `null`.
- **Verified purchase:** Must be a Boolean (`true` or `false`).

## 4. Review ID Generation

Each review receives a deterministic SHA-256 identifier based on these original values:

`[user_id, asin, timestamp, text]`

The values are serialized as a JSON array using `json.dumps(..., ensure_ascii=False)`, encoded as UTF-8, and hashed with SHA-256.

The hash is generated **before text normalization**. Identical original input values produce the same identifier.

## 5. Example Processed Review

The following record comes from the cleaned Electronics dataset:

```json
{
  "review_id": "36a365a62ebbb1569671038b28de4c5e0e9eaf55881a7e497b7bf36cb8a5145c",
  "asin": "B07N69T6TM",
  "parent_asin": "B07N69T6TM",
  "user_id": "AFKZENTNBQ7A7V7UXW5JJI6UGRYQ",
  "rating": 1,
  "title": "Didn’t work at all lenses loose/broken.",
  "text": "These didn’t work. Idk if they were damaged in shipping or what, but the lenses were loose or something. I could see half a lens with its edge in the frame and the rest was missing. It looked like it came loose or was broken.",
  "timestamp": 1592678549731,
  "review_datetime": "2020-06-20T18:42:29.731Z",
  "helpful_vote": 0,
  "verified_purchase": true
}
```

## 6. Pipeline Usage

- **Kafka Producer:** Publishes the processed review records as JSON messages using this schema.
- **Spark Structured Streaming:** Parses fields using the specified types and converts `review_datetime` into an event-time timestamp for windowing and watermarking.
- **NLP Processing:** Uses `text` for analysis and `review_id` to associate results with their source review.
- **Storage and Analytics:** Preserve the base fields; additional sentiment, topic or classification fields are downstream enrichments.

The `images` field from the original dataset is intentionally excluded.

### Spark Streaming Implementation

The review schema is implemented in:

- `src/main/scala/reviewlens/streaming/ReviewSchema.scala`

Streaming validation is implemented in:

- `src/main/scala/reviewlens/streaming/ReviewValidator.scala`

Spark parses incoming JSON using from_json and converts
review_datetime into TimestampType using UTC.

Spark JSON parsing may produce nullable columns even when
the agreed schema defines fields as non-nullable.

The streaming validator explicitly checks:
- Non-null required fields.
- Ratings between 1 and 5.
- Nonempty review text.

Invalid records are filtered before downstream processing.

The streaming validator currently implements basic validation.
Full data contract enforcement remains part of the data
preparation and validation process.

## 7. Implementation and Validation

**Processed dataset:** `data/processed/electronics_cleaned.jsonl`

**Cleaning script:** `src/main/scala/reviewlens/preparation/CleanData.scala`

**Validation script:** `src/main/scala/reviewlens/preparation/ValidateData.scala`

The latest local validation confirmed that all **49,991 processed reviews** satisfy the implemented schema checks, with no invalid records.

This document defines Review Schema v1.0. Any future changes affecting field names, data types or validation rules should be reflected here.