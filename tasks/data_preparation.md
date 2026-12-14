# Task: Dataset Exploration and Data Preparation

**Project:** ReviewLens  
**Branch:** `product-metadata-enrichment`  
**Status:** Completed and validated

## 1. Objective

Prepare a clean, product-focused Amazon Electronics dataset for Kafka replay, Spark Structured Streaming, NLP processing, MongoDB storage, and downstream analytics.

The dataset supports the following analytical hierarchy:

```text
Brand → Product Type → Product → Feature → Customer Opinions
```

Python is used for targeted review retrieval, while Scala and Apache Spark handle exploration, cleaning, metadata processing, sampling, and validation.

## 2. Data Sources and Selection Strategy

The project uses Amazon Reviews 2023:

- **Electronics Reviews:** Customer reviews, ratings, timestamps, and customer identifiers.
- **Electronics Product Metadata:** 1,610,012 product records containing brands, categories, titles, features, specifications, and Amazon ratings.

Both datasets are connected through `parent_asin`.

Selection requirements:

- 10 brands with five products per brand.
- Diverse product types within each brand.
- At least 1,000 Amazon ratings per candidate product.
- Between 300 and 500 valid written reviews per final product.
- Preserve original timestamps, Amazon average ratings, and rating counts.

Amazon rating counts are used as an indicator of potential review availability, not as written review counts.

**Source:** https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023

## 3. Data Preparation Workflow

```text
Amazon Electronics Metadata
             |
     ExploreMetadata.scala
             |
  PrepareMetadata (candidates)
             |
    100 Candidate Products
             |
      download_data.py
             |
    47,079 Targeted Reviews
             |
       CleanData.scala
             |
    47,079 Cleaned Reviews
             |
   PrepareMetadata (explore)
             |
     75 Eligible Products
             |
    PrepareMetadata (final)
             |
      +------+------+
      |             |
 products.jsonl  reviews_selected.jsonl
  50 products       24,336 reviews
      |             |
      +------+------+
             |
      ValidateData.scala
             |
     Validated Datasets
```

## 4. Implementation

| File | Responsibility |
|---|---|
| `ExploreData.scala` | Explore review structure, quality, and distributions |
| `ExploreMetadata.scala` | Explore metadata, brands, categories, and product eligibility |
| `PrepareMetadata.scala` | Select candidates, analyze coverage, sample reviews, and export final datasets |
| `download_data.py` | Retrieve targeted reviews with duplicate and overwrite protection |
| `CleanData.scala` | Clean reviews and generate deterministic identifiers |
| `ValidateData.scala` | Validate review quality, chronological order, and final product coverage |

Scala preparation files are located in:

```text
src/main/scala/reviewlens/preparation/
```

### Metadata Preparation

`PrepareMetadata.scala` supports three execution modes:

- **Candidates:** Extract and normalize brands, filter invalid metadata, rank eligible brands, and select 100 candidate products.
- **Explore:** Calculate written review counts, unique reviewers, and historical coverage. Identify products with at least 300 reviews.
- **Final:** Select 50 approved products, normalize product types, retain up to 500 reviews per product using deterministic chronological sampling, and export the final datasets.

Original Amazon categories are preserved as `product_type_original`.

### Targeted Review Retrieval

`download_data.py` streams reviews from a pinned Hugging Face dataset revision, matches candidate products using `parent_asin`, excludes empty review text, and prevents duplicate retrieval.

| Configuration | Value |
|---|---:|
| Maximum reviews per candidate | 650 |
| Minimum provisional eligibility | 300 |
| Required products per brand | 5 |
| Maximum total retrieved reviews | 47,079 |

Retrieval may stop earlier if every brand reaches the buffered product coverage target.

The downloader protects existing datasets through an existence check and exclusive file creation using `open("x")`.

### Review Cleaning

`CleanData.scala` performs:

- Essential field, rating, timestamp, and data type validation.
- Duplicate removal and Unicode whitespace normalization.
- Deterministic SHA-256 review ID generation using customer ID, ASIN, original timestamp, and original review text.
- UTC datetime generation while preserving original timestamps.
- Chronological sorting and JSONL export.

### Final Validation

`ValidateData.scala` verifies:

- Exact 11-field review schema and valid field values.
- Unique review IDs and chronological ordering.
- Exactly 10 brands and 50 unique products.
- Exactly five products per brand.
- Between 300 and 500 reviews per product.
- Agreement between catalog review counts and actual review counts.
- Zero unmatched product references.

## 5. Spark Processing Techniques

| Technique | Application |
|---|---|
| DataFrames and Spark SQL | Cleaning and metadata transformations |
| Aggregations | Brand, product, and historical statistics |
| Inner and broadcast joins | Metadata and review matching |
| Left semi joins | Selecting reviews for approved products |
| Left anti joins | Detecting unmatched reviews |
| Window functions | Product ranking and chronological sampling |
| SHA-256 and UDFs | Deterministic review identifiers |
| RDD transformations | Individual JSON record validation |
| Caching and repartitioning | Intermediate processing and JSONL export |

Offline analytical window functions are separate from streaming event-time windows and watermarking.

## 6. Final Dataset Results

| Metric | Result |
|---|---:|
| Raw metadata records | 1,610,012 |
| Eligible metadata products | 35,134 |
| Candidate products | 100 |
| Retrieved targeted reviews | 47,079 |
| Reviews removed during cleaning | 0 |
| Eligible products after retrieval | 75 |
| Final brands | 10 |
| Final products | 50 |
| Final reviews | 24,336 |
| Minimum reviews per product | 324 |
| Maximum reviews per product | 500 |
| Average reviews per product | 486.72 |
| Review fields | 11 |
| Product fields | 16 |

### Brand Distribution

| Brand | Products | Reviews |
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

The selected reviews cover February 2007 to April 2023, with 20–141 active review months per product.

## 7. Generated Datasets

| Path | Description |
|---|---|
| `data/raw/raw_meta_Electronics/` | Raw metadata Parquet files |
| `data/raw/electronics_targeted.jsonl` | Retrieved targeted reviews |
| `data/processed/product_candidates.jsonl/` | Candidate product metadata |
| `data/processed/scala_targeted_cleaned_output/` | Intermediate Spark cleaning output |
| `data/processed/electronics_targeted_cleaned.jsonl` | Cleaned targeted reviews |
| `data/processed/products.jsonl` | Final product catalog |
| `data/processed/reviews_selected.jsonl` | Final chronological review dataset |

Generated datasets and intermediate Spark outputs are excluded from Git.

The review dataset preserves the original 11-field review schema. The product catalog contains 16 fields, including normalized brands, product types, original Amazon ratings, advertised features, specifications, and review counts.

See [Data Schema](../docs/data_schema.md) for complete field definitions.

## 8. Execution Instructions

### Configure the Environment

The following preparation commands use Windows PowerShell and Java 21. They cover the batch data preparation path. For the verified Apple Silicon environment used by the integrated workflow, see the [NLP runtime setup](nlp_implementation.md#runtime-setup).

```powershell
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pip install -U huggingface_hub
java -version
sbt compile
```

### Download Product Metadata

```powershell
hf download McAuley-Lab/Amazon-Reviews-2023 --repo-type dataset --include "raw_meta_Electronics/*.parquet" --local-dir data/raw --max-workers 4
```

### Explore Metadata (Optional)

```powershell
sbt "runMain reviewlens.preparation.ExploreMetadata"
```

### Generate Candidate Products

```powershell
sbt "runMain reviewlens.preparation.PrepareMetadata candidates"
```

### Retrieve Targeted Reviews

```powershell
python data_download/download_data.py
```

Skip retrieval if the existing dataset is available. The downloader raises `FileExistsError` when the raw output file already exists.

### Clean Targeted Reviews

```powershell
sbt "runMain reviewlens.preparation.CleanData"
```

### Explore Eligible Products

```powershell
sbt "runMain reviewlens.preparation.PrepareMetadata explore"
```

### Generate Final Datasets

```powershell
sbt "runMain reviewlens.preparation.PrepareMetadata final"
```

### Validate Final Datasets

```powershell
sbt "runMain reviewlens.preparation.ValidateData"
```

The validator reads the final review dataset and product catalog without modifying either file.

## 9. Testing and Validation

### Final Dataset Validation

| Check | Result |
|---|---:|
| Total reviews | 24,336 |
| Unique valid review IDs | 24,336 |
| Records passing field checks | 24,336 |
| Invalid records | 0 |
| Duplicate review IDs | 0 |
| Out-of-order transitions | 0 |
| Unmatched reviews | 0 |
| Valid products | 50 |
| Catalog review count mismatches | 0 |
| Validation execution time | 51 seconds |

```text
SUCCESS: All validation checks passed.
SUCCESS: Final product coverage validation passed.
SUCCESS: Product coverage checks passed.
```

### Downloader Testing

Python syntax was verified using:

```powershell
python -m py_compile data_download/download_data.py
```

Existing dataset detection and overwrite protection were also tested successfully.

The original raw and prepared datasets remain unchanged.

## 10. Streaming Integration

```text
reviews_selected.jsonl
          |
    Python Producer
          |
        Kafka
          |
  Spark Structured Streaming
          |
          +----- products.jsonl
          |      (Static DataFrame)
          |
     Enriched Reviews
          |
       MongoDB
```

The producer replays reviews at a configurable rate, with a default of three reviews per second.

Spark enriches incoming reviews with `brand` and `product_type` using a broadcast stream–static join on `parent_asin`.

| Integration test | Result |
|---|---:|
| Reviews published to Kafka | 30 |
| Successfully enriched reviews | 30 |
| Unmatched reviews | 0 |
| Enriched review fields | 13 |
| Unique MongoDB reviews | 30 |
| Duplicate documents after replay | 0 |

The later [historical run](../docs/llm_reporting.md#full-historical-production-run-on-13-december-2026) and [event-time validation](event_time_streaming.md#full-historical-dataset-execution) used the full selected dataset. For submission, use the [runtime asset manifest](../docs/runtime-assets.sha256) to compare the prepared files with the team copies.

## 11. Limitations

- The selected dataset is not statistically representative of the entire Amazon Electronics dataset.
- Product selection favors products with sufficient rating and written review coverage.
- Product types were manually normalized.
- Amazon ratings and prices represent historical metadata.
- Review text may contain HTML formatting requiring NLP preprocessing.
- The original retrieval was stopped manually after collecting 47,079 reviews.
- A pinned source revision and retrieval cutoff improve reproducibility, but exact reproduction has not been verified. The original dataset snapshot should be preserved.
- Full retrieval was not repeated after the downloader improvements.
- Fixed input paths and single-file JSONL export may require redesign for larger datasets.
- Java 21 execution through sbt may require JVM module-access options.

## 12. Conclusion

The metadata-driven preparation pipeline successfully produced 50 products across 10 brands and 24,336 validated customer reviews.

Strengthened dataset validation, downloader safety checks, and the 30-review Kafka–Spark–MongoDB integration test passed successfully.

The datasets are ready for NLP integration, event-time processing, analytics, and full-dataset streaming evaluation.