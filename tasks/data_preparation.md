# Task: Dataset Exploration and Data Preparation

**Project:** ReviewLens  
**Branch:** `product-metadata-enrichment`  
**Status:** Completed — Dataset preparation and validation successful

## 1. Objective

Prepare a clean, consistent, and product-focused Amazon Electronics dataset for integration with Kafka, Spark Structured Streaming, NLP processing, MongoDB, and downstream analytics.

The dataset is designed to support:

- Brand-level analysis.
- Product-type analysis.
- Product-level analysis.
- Feature-level sentiment analysis.
- Recurring complaint detection.
- Historical customer feedback analysis.

Python is used for targeted review retrieval, while Scala and Apache Spark are used for distributed exploration, cleaning, metadata processing, product selection, review sampling, and validation.

## 2. Data Sources

The project uses two datasets from Amazon Reviews 2023:

### Electronics Reviews

Contains customer reviews, ratings, product identifiers, customer identifiers, timestamps, helpful votes, and verified purchase indicators.

### Electronics Product Metadata

Contains product titles, brands, categories, advertised features, descriptions, specifications, Amazon average ratings, rating counts, prices, and images.

The metadata dataset contains 1,610,012 product records and is stored in Parquet format.

Both datasets are connected through `parent_asin`, which identifies a parent product and its associated variants.

**Source:** https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023

## 3. Dataset Selection Strategy

The preparation pipeline follows a metadata-driven approach, where products are selected first and customer reviews are retrieved afterward.

The selection requirements are:

- Select 10 brands.
- Select five products per brand.
- Maintain diverse product types within each brand.
- Require at least 1,000 Amazon ratings for candidate products.
- Require at least 300 valid written reviews per final product.
- Retain a maximum of 500 reviews per product.
- Preserve original review timestamps.
- Preserve original Amazon average ratings and rating counts.

Amazon rating counts are used as an indicator of potential review availability and are not equivalent to written review counts.

## 4. Data Preparation Workflow

```text
Amazon Electronics Product Metadata
                 |
                 v
        ExploreMetadata.scala
                 |
                 v
   PrepareMetadata.scala (candidates)
                 |
                 v
        100 Candidate Products
                 |
                 v
          download_data.py
                 |
                 v
        47,079 Targeted Reviews
                 |
                 v
           CleanData.scala
                 |
                 v
        47,079 Cleaned Reviews
                 |
                 v
          ValidateData.scala
                 |
                 v
    PrepareMetadata.scala (explore)
                 |
                 v
         75 Eligible Products
                 |
                 v
     PrepareMetadata.scala (final)
                 |
        +--------+--------+
        |                 |
        v                 v
   products.jsonl   reviews_selected.jsonl
    50 products        24,336 reviews
        |                 |
        +--------+--------+
                 |
                 v
          ValidateData.scala
                 |
                 v
       Validated Final Datasets
```

## 5. Implementation Files

| File | Responsibility |
|---|---|
| `data_download/download_data.py` | Retrieve reviews for selected candidate products |
| `ExploreData.scala` | Explore raw review datasets |
| `ExploreMetadata.scala` | Explore product metadata, brands, categories, and product eligibility |
| `CleanData.scala` | Clean and standardize customer reviews |
| `PrepareMetadata.scala` | Select candidate products, analyze review coverage, construct final datasets, and sample reviews |
| `ValidateData.scala` | Validate review quality, schema, uniqueness, chronological order, and product coverage |

All Scala preparation files are located in:

```text
src/main/scala/reviewlens/preparation/
```

### 5.1 ExploreData.scala

Explores raw customer review datasets using Spark DataFrames.

The exploration includes:

- Dataset dimensions and schema.
- Missing values and empty review texts.
- Duplicate reviews.
- Rating distribution.
- Unique customers and products.
- Timestamp validity and historical distribution.
- Most reviewed parent products.

This file is used for investigation and does not modify or export datasets.

### 5.2 ExploreMetadata.scala

Explores product metadata and its relationship with customer reviews.

The exploration includes:

- Metadata structure and data types.
- Missing product information.
- Matching reviews with metadata using `parent_asin`.
- Brand extraction from the `details` JSON field.
- Product-type extraction from the final element of the `categories` array.
- Brand and product-type distributions.
- Candidate product eligibility.

Brand names are normalized using lowercase and whitespace trimming.

Product types are initially extracted from the original Amazon category hierarchy.

This file produces exploration statistics without modifying or exporting datasets.

### 5.3 PrepareMetadata.scala

Constructs the final product-focused dataset through three execution modes.

#### Candidates Mode

Processes raw metadata and selects suitable candidate products.

The process includes:

- Extracting explicit brand information.
- Extracting original product types.
- Filtering products with missing or invalid essential metadata.
- Requiring valid Amazon average ratings between 1 and 5.
- Requiring at least 1,000 Amazon ratings.
- Removing duplicate parent product identifiers.
- Ranking brands by eligible product coverage.
- Selecting 10 brands.
- Selecting 10 candidate products per brand while encouraging product-type diversity.

**Output:** 100 candidate products stored in `product_candidates.jsonl/`.

#### Explore Mode

Joins candidate metadata with cleaned targeted reviews using `parent_asin`.

Calculates:

- Available written reviews per product.
- Unique reviewers per product.
- Earliest and latest review dates.
- Number of active review months.
- Product and brand coverage.

Products with fewer than 300 available written reviews are excluded from final eligibility.

**Result:** 75 eligible products.

#### Final Mode

Constructs the final product catalog and selected review dataset.

The process includes:

- Selecting 50 approved products across 10 brands.
- Maintaining five distinct normalized product types within each brand.
- Normalizing product types based on product titles.
- Preserving original categories as `product_type_original`.
- Storing normalized categories as `product_type`.
- Retaining all available reviews when the count is 500 or fewer.
- Applying deterministic chronological sampling when more than 500 reviews are available.
- Preserving the earliest and latest available reviews during sampling.
- Sorting selected reviews globally by timestamp and review ID.
- Validating product coverage, review counts, and review uniqueness.
- Exporting two separate JSONL datasets.

**Outputs:**

- `products.jsonl`: 50 products.
- `reviews_selected.jsonl`: 24,336 reviews.

### 5.4 download_data.py

Retrieves customer reviews associated with candidate products.

The downloader:

- Loads candidate product identifiers from the Spark-generated candidate dataset.
- Streams Electronics reviews from Hugging Face Parquet files.
- Matches reviews using `parent_asin`.
- Skips reviews with empty text.
- Prevents duplicate retrieval using original review identity fields.
- Collects up to 650 reviews per candidate product.
- Reports retrieval progress and product coverage.

Retrieval was stopped after collecting 47,079 reviews because all 10 brands had sufficient product coverage.

### 5.5 CleanData.scala

Transforms raw targeted reviews into a consistent review schema using Spark DataFrames.

The cleaning process includes:

- Selecting nine relevant original review fields.
- Removing missing or blank essential fields.
- Validating ratings and timestamps.
- Validating helpful votes and verified purchase availability.
- Removing duplicate reviews.
- Generating deterministic review IDs using SHA-256.
- Normalizing Unicode whitespace.
- Replacing missing titles with empty strings.
- Generating ISO 8601 UTC datetimes.
- Preserving original timestamps in milliseconds.
- Sorting reviews chronologically.
- Exporting a single JSONL file.

The review ID is generated from a JSON-serialized combination of:

- Customer ID.
- Product ASIN.
- Original timestamp.
- Original review text.

Review IDs are generated before text normalization to preserve the original review identity.

All 47,079 targeted reviews passed the cleaning rules.

### 5.6 ValidateData.scala

Independently verifies prepared review datasets.

Validation includes:

- Valid JSON objects.
- Exact 11-field review schema.
- Valid review ID format.
- Nonempty essential fields.
- Integer ratings between 1 and 5.
- Valid timestamps.
- Consistency between timestamps and UTC datetimes.
- Valid helpful votes.
- Boolean verified purchase values.
- Normalized text whitespace.
- Unique review IDs.
- Chronological ordering.
- Matching product metadata.
- Brand and product coverage.
- Historical review distribution.

Validation was performed after targeted review cleaning and after final dataset export.

Both validation stages completed successfully.

## 6. Spark Processing Techniques

| Technique | Application |
|---|---|
| Spark DataFrames | Review and metadata processing |
| Spark SQL functions | Filtering, normalization, and transformations |
| Aggregations | Review counts and brand statistics |
| Grouping | Brand, product, rating, and historical distributions |
| Deduplication | Removing duplicate reviews and products |
| User-defined functions | Review identity serialization |
| SHA-256 hashing | Deterministic review ID generation |
| Inner joins | Combining metadata and review statistics |
| Left semi joins | Selecting reviews for approved products |
| Left anti joins | Detecting unmatched reviews |
| Broadcast joins | Efficient matching against small product datasets |
| Window functions | Candidate ranking and chronological sampling |
| RDD transformations | Individual JSON record validation |
| Caching | Reusing intermediate datasets |
| Sorting | Chronological replay preparation |
| Repartitioning | Single-file JSONL export |

The window functions used in offline preparation are batch analytical window functions, separate from event-time windows and watermarks in Spark Structured Streaming.

## 7. Final Dataset Results

### Preparation Results

| Metric | Result |
|---|---:|
| Raw metadata records | 1,610,012 |
| Eligible metadata products | 35,134 |
| Selected brands | 10 |
| Candidate products | 100 |
| Retrieved targeted reviews | 47,079 |
| Reviews removed during cleaning | 0 |
| Cleaned targeted reviews | 47,079 |
| Eligible products after review retrieval | 75 |
| Final selected products | 50 |
| Products per brand | 5 |
| Final selected reviews | 24,336 |
| Minimum reviews per product | 324 |
| Maximum reviews per product | 500 |
| Average reviews per product | 486.72 |
| Final review fields | 11 |
| Final product fields | 16 |

### Brand Distribution

| Brand | Products | Product types within brand | Selected reviews |
|---|---:|---:|---:|
| Amazon Basics | 5 | 5 | 2,500 |
| Apple | 5 | 5 | 2,123 |
| ASUS | 5 | 5 | 2,389 |
| Fintie | 5 | 5 | 2,324 |
| Logitech | 5 | 5 | 2,500 |
| Samsung | 5 | 5 | 2,500 |
| SanDisk | 5 | 5 | 2,500 |
| Sony | 5 | 5 | 2,500 |
| TP-Link | 5 | 5 | 2,500 |
| UGREEN | 5 | 5 | 2,500 |
| **Total** | **50** | — | **24,336** |

### Historical Coverage

| Metric | Result |
|---|---|
| Earliest review | 16 February 2007 |
| Latest review | 17 April 2023 |
| Minimum active review months per product | 20 |
| Maximum active review months per product | 141 |

Original review timestamps are preserved to support historical replay and event-time processing.

## 8. Final Data Schemas

### Review Schema

**File:** `data/processed/reviews_selected.jsonl`

| Field | Data type | Description |
|---|---|---|
| `review_id` | String | Deterministic review identifier |
| `asin` | String | Product or variant identifier |
| `parent_asin` | String | Parent product identifier |
| `user_id` | String | Customer identifier |
| `rating` | Integer | Customer rating from 1 to 5 |
| `title` | String | Review title |
| `text` | String | Customer review content |
| `timestamp` | Long | Original timestamp in milliseconds |
| `review_datetime` | String | ISO 8601 UTC datetime |
| `helpful_vote` | Nullable long | Number of helpful votes |
| `verified_purchase` | Boolean | Verified purchase indicator |

### Product Metadata Schema

**File:** `data/processed/products.jsonl`

| Field | Data type | Description |
|---|---|---|
| `parent_asin` | String | Unique parent product identifier |
| `brand` | String | Normalized brand name |
| `product_title` | String | Original Amazon product title |
| `product_type` | String | Normalized product category |
| `product_type_original` | String | Original Amazon leaf category |
| `main_category` | String | Original Amazon main category |
| `categories` | Array of strings | Full product category hierarchy |
| `advertised_features` | Array of strings | Advertised product features |
| `description` | Array of strings | Original product description |
| `specifications` | JSON string | Product specifications and details |
| `amazon_average_rating` | Double | Original Amazon average rating |
| `amazon_rating_number` | Long | Original Amazon rating count |
| `price` | Nullable string | Price recorded in the metadata |
| `images` | Struct | Product image URL arrays |
| `available_review_count` | Long | Available cleaned reviews |
| `selected_review_count` | Long | Selected reviews |

The original Amazon average rating is preserved rather than recalculated from the selected reviews.

Advertised product features remain separate from customer-extracted features generated by the NLP pipeline.

## 9. Execution Instructions

### 9.1 Configure the Environment

Required tools:

- Python virtual environment.
- Java 21.
- Scala 2.13.18.
- Apache Spark 4.2.0.
- sbt.

```powershell
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pip install -U huggingface_hub
```

Verify Java and compile the Scala project:

```powershell
java -version
sbt compile
```

### 9.2 Download Product Metadata

```powershell
hf download McAuley-Lab/Amazon-Reviews-2023 --repo-type dataset --include "raw_meta_Electronics/*.parquet" --local-dir data/raw --max-workers 4
```

Expected directory:

```text
data/raw/raw_meta_Electronics/
```

### 9.3 Explore Product Metadata

```powershell
sbt "runMain reviewlens.preparation.ExploreMetadata"
```

This step is optional when the approved selection strategy is already established. Exploration functions that compare metadata with existing reviews require the corresponding review dataset.

### 9.4 Generate Candidate Products

```powershell
sbt "runMain reviewlens.preparation.PrepareMetadata candidates"
```

Output:

```text
data/processed/product_candidates.jsonl/
```

### 9.5 Retrieve Targeted Reviews

```powershell
python data_download/download_data.py
```

Output:

```text
data/raw/electronics_targeted.jsonl
```

The current experimental dataset was collected by stopping retrieval after sufficient product coverage was achieved.

### 9.6 Clean Targeted Reviews

```powershell
sbt "runMain reviewlens.preparation.CleanData"
```

Output:

```text
data/processed/electronics_targeted_cleaned.jsonl
```

### 9.7 Explore Eligible Products

```powershell
sbt "runMain reviewlens.preparation.PrepareMetadata explore"
```

Displays actual review availability and historical coverage for candidate products.

### 9.8 Generate Final Datasets

```powershell
sbt "runMain reviewlens.preparation.PrepareMetadata final"
```

Outputs:

```text
data/processed/products.jsonl
data/processed/reviews_selected.jsonl
```

### 9.9 Validate Final Datasets

```powershell
sbt "runMain reviewlens.preparation.ValidateData"
```

The validator is configured to read the final selected reviews and product catalog.

To validate intermediate targeted reviews instead, configure the input paths to use the cleaned targeted review dataset and candidate product metadata.

### 9.10 Verify Exported Record Counts

```powershell
(Get-Content data/processed/products.jsonl |
    Measure-Object -Line).Lines
```

Expected result:

```text
50
```

```powershell
(Get-Content data/processed/reviews_selected.jsonl |
    Measure-Object -Line).Lines
```

Expected result for the current prepared dataset:

```text
24336
```

## 10. Generated Data Files

| Path | Description |
|---|---|
| `data/raw/raw_meta_Electronics/` | Raw metadata Parquet files |
| `data/raw/electronics_targeted.jsonl` | Retrieved targeted reviews |
| `data/processed/product_candidates.jsonl/` | Candidate product metadata |
| `data/processed/scala_targeted_cleaned_output/` | Intermediate Spark cleaning output |
| `data/processed/electronics_targeted_cleaned.jsonl` | Cleaned targeted reviews |
| `data/processed/products.jsonl` | Final product catalog |
| `data/processed/reviews_selected.jsonl` | Final selected reviews |

Generated datasets are excluded from Git version control.

Spark also generates intermediate output directories during JSONL export.

## 11. Final Validation Results

| Validation check | Result |
|---|---:|
| Total reviews | 24,336 |
| Unique valid review IDs | 24,336 |
| Records passing field checks | 24,336 |
| Invalid records | 0 |
| Duplicate review IDs | 0 |
| Out-of-order transitions | 0 |
| Unmatched reviews | 0 |
| Selected brands | 10 |
| Selected products | 50 |
| Products per brand | 5 |

All implemented validation checks passed successfully.

```text
SUCCESS: All validation checks passed.
SUCCESS: Product coverage checks passed.
```

## 12. Integration with the Streaming Pipeline

The preparation pipeline produces two separate datasets.

### reviews_selected.jsonl

Will be consumed by the Python Kafka producer.

Each review will be replayed as an individual Kafka message at a configurable rate while preserving its original timestamp.

### products.jsonl

Will be loaded as a static Spark DataFrame for metadata enrichment.

The planned Spark Structured Streaming pipeline will enrich incoming reviews with brand and normalized product type through a stream–static join using `parent_asin`.

```text
reviews_selected.jsonl
          |
          v
    Python Producer
          |
          v
        Kafka
          |
          v
  Spark Structured Streaming
          |
          +----- products.jsonl
          |      (Static DataFrame)
          |
          v
     Enriched Reviews
          |
          v
   Downstream Processing
```

The product catalog will also support downstream MongoDB storage, product information retrieval, and dashboard filtering.

Streaming enrichment is intentionally performed after Kafka consumption and is not part of the completed offline preparation task.

## 13. Limitations

- The selected dataset is not statistically representative of the entire Amazon Electronics dataset.
- Product selection favors products with sufficient rating counts and written review coverage.
- Amazon rating counts are not equivalent to written review counts.
- Review retrieval follows the source dataset order and was stopped manually.
- Exact dataset reproduction requires retaining the retrieved snapshot or documenting a deterministic retrieval cutoff.
- Product types were manually normalized for the selected products.
- Product variants sharing a parent ASIN may have different characteristics.
- Review coverage varies across products and historical periods.
- Amazon average ratings and prices represent historical metadata rather than current Amazon values.
- Review text may contain HTML formatting artifacts requiring additional NLP preprocessing.
- Review ID validation checks format and uniqueness but does not independently regenerate IDs from raw records.
- Cleaning and validation currently use fixed input paths.
- Single-file JSONL export may require redesign for larger datasets.
- Spark execution through sbt on Java 21 may require JVM module-access options for Kryo serialization.

## 14. Conclusion

The ReviewLens data preparation pipeline successfully implements a metadata-driven, product-focused approach using Python, Scala, and Apache Spark.

The final dataset contains 10 brands, 50 products, and 24,336 validated customer reviews, with an average of 486.72 reviews per product.

The product catalog preserves normalized brands, product types, original Amazon ratings, advertised features, and product specifications.

Both final datasets were successfully exported, and all implemented validation checks passed.

The offline data preparation phase is complete, and the datasets are ready for Kafka replay, Spark stream–static metadata enrichment, and subsequent streaming integration testing.