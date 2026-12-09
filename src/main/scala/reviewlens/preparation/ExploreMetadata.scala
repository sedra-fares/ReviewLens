
package reviewlens.preparation

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object ExploreMetadata {

  private val metadataPath =
    "data/raw/raw_meta_Electronics"

  private val reviewsPath =
    "data/processed/electronics_cleaned.jsonl"

  // 1. Explore the original metadata structure
  def exploreStructure(metadata: DataFrame): Unit = {

    println("\n========== METADATA SCHEMA ==========")
    metadata.printSchema()

    println("\n========== PRODUCT COUNTS ==========")

    val total = metadata.count()

    val uniqueProducts = metadata
      .filter(
        col("parent_asin").isNotNull &&
          length(trim(col("parent_asin"))) > 0
      )
      .select("parent_asin")
      .distinct()
      .count()

    println(s"Total metadata records: $total")
    println(s"Unique valid products: $uniqueProducts")
  }

  // 2. Measure review-metadata matching coverage
  def exploreMatching(
                       reviews: DataFrame,
                       metadata: DataFrame
                     ): DataFrame = {

    println("\n========== REVIEW MATCHING ==========")

    val totalReviews = reviews.count()

    val uniqueReviewedProducts = reviews
      .select("parent_asin")
      .distinct()
      .count()

    val productIds = metadata.select("parent_asin")

    val matchedReviews = reviews.join(
      productIds,
      Seq("parent_asin"),
      "left_semi"
    )

    val unmatchedReviews = reviews.join(
      productIds,
      Seq("parent_asin"),
      "left_anti"
    )

    val matchedCount = matchedReviews.count()
    val unmatchedCount = unmatchedReviews.count()

    val coverage =
      if (totalReviews > 0)
        matchedCount.toDouble / totalReviews * 100
      else 0.0

    println(s"Total reviews: $totalReviews")
    println(s"Unique reviewed products: $uniqueReviewedProducts")
    println(s"Matched reviews: $matchedCount")
    println(s"Unmatched reviews: $unmatchedCount")
    println(f"Matching coverage: $coverage%.2f%%")

    // Retain metadata for products appearing in reviews
    val matchedProducts = metadata.join(
      reviews.select("parent_asin").distinct(),
      Seq("parent_asin"),
      "left_semi"
    )

    println(s"Matched products: ${matchedProducts.count()}")

    matchedProducts
  }

  // 3. Explore metadata quality
  def exploreQuality(products: DataFrame): Unit = {

    println("\n========== METADATA QUALITY ==========")

    products.agg(
      count(lit(1)).as("total_products"),

      count_if(
        col("title").isNull ||
          length(trim(col("title"))) === 0
      ).as("missing_title"),

      count_if(
        col("categories").isNull ||
          size(col("categories")) === 0
      ).as("missing_categories"),

      count_if(
        col("features").isNull ||
          size(col("features")) === 0
      ).as("missing_features"),

      count_if(
        col("details").isNull ||
          length(trim(col("details"))) === 0
      ).as("missing_details"),

      count_if(
        col("average_rating").isNull
      ).as("missing_rating"),

      count_if(
        col("rating_number").isNull
      ).as("missing_rating_number")

    ).show(truncate = false)
  }

  // 4. Explore possible brands and product types
  def exploreDistribution(
                           reviews: DataFrame,
                           products: DataFrame
                         ): Unit = {

    val candidates = products

      .withColumn(
        "brand_raw",
        trim(get_json_object(col("details"), "$.Brand"))
      )

      .withColumn(
        "manufacturer_raw",
        trim(get_json_object(
          col("details"),
          "$.Manufacturer"
        ))
      )

      .withColumn(
        "product_type_candidate",
        try_element_at(col("categories"), lit(-1))
      )

      .withColumn(
        "brand_candidate",
        when(
          col("brand_raw").isNotNull &&
            length(col("brand_raw")) > 0,
          lower(col("brand_raw"))
        ).otherwise(lit("unknown"))
      )

    println("\n========== BRAND AVAILABILITY ==========")

    candidates.agg(
      count(lit(1)).as("total_products"),

      count_if(
        col("brand_raw").isNotNull &&
          length(col("brand_raw")) > 0
      ).as("has_explicit_brand"),

      count_if(
        col("manufacturer_raw").isNotNull &&
          length(col("manufacturer_raw")) > 0
      ).as("has_manufacturer"),

      count_if(
        col("brand_candidate") === "unknown"
      ).as("missing_explicit_brand")

    ).show(truncate = false)

    val joined = reviews.join(
      candidates.select(
        "parent_asin",
        "brand_candidate",
        "product_type_candidate"
      ),
      Seq("parent_asin"),
      "inner"
    )

    println("\n========== TOP 20 BRAND CANDIDATES ==========")

    joined
      .filter(col("brand_candidate") =!= "unknown")
      .groupBy("brand_candidate")
      .agg(
        count(lit(1)).as("review_count"),
        countDistinct("parent_asin").as("product_count"),
        countDistinct("product_type_candidate")
          .as("product_type_count")
      )
      .orderBy(desc("review_count"), asc("brand_candidate"))
      .show(20, truncate = false)

    println("\n========== TOP 20 PRODUCT TYPES ==========")

    joined
      .groupBy("product_type_candidate")
      .agg(
        count(lit(1)).as("review_count"),
        countDistinct("parent_asin").as("product_count")
      )
      .orderBy(desc("review_count"))
      .show(20, truncate = false)

    println("\n========== BRAND EXTRACTION SAMPLES ==========")

    candidates.select(
      "parent_asin",
      "title",
      "brand_raw",
      "manufacturer_raw",
      "store",
      "product_type_candidate"
    ).show(15, truncate = 60)
  }


  def exploreCandidateProducts(metadata: DataFrame): Unit = {

    val candidates = metadata
      .withColumn(
        "brand_raw",
        trim(get_json_object(col("details"), "$.Brand"))
      )
      .withColumn(
        "brand",
        lower(col("brand_raw"))
      )
      .withColumn(
        "product_type",
        try_element_at(col("categories"), lit(-1))
      )
      .filter(
        col("parent_asin").isNotNull &&
          col("brand").isNotNull &&
          length(col("brand")) > 0 &&
          !col("brand").isin(
            "unknown", "generic", "unbranded", "n/a", "none"
          ) &&
          col("title").isNotNull &&
          length(trim(col("title"))) > 0 &&
          col("product_type").isNotNull &&
          length(trim(col("product_type"))) > 0 &&
          col("average_rating").between(1.0, 5.0) &&
          col("rating_number") >= 1000
      )
      .select(
        col("parent_asin"),
        col("brand"),
        col("title"),
        col("product_type"),
        col("average_rating"),
        col("rating_number")
      )
      .cache()

    try {

      println("\n========== CANDIDATE PRODUCTS ==========")

      println(
        s"Total candidate products: ${candidates.count()}"
      )

      val brandSummary = candidates
        .groupBy("brand")
        .agg(
          countDistinct("parent_asin")
            .as("product_count"),

          countDistinct("product_type")
            .as("product_type_count"),

          sum("rating_number")
            .as("total_rating_count")
        )
        .filter(
          col("product_count") >= 5 &&
            col("product_type_count") >= 2
        )
        .orderBy(
          desc("product_count"),
          desc("total_rating_count"),
          asc("brand")
        )

      println("\n========== TOP 20 SUITABLE BRANDS ==========")

      brandSummary.show(20, truncate = false)

      val topBrandCandidates = brandSummary
        .limit(20)
        .select("brand")

      println("\n========== SAMPLE CANDIDATE PRODUCTS ==========")

      candidates
        .join(topBrandCandidates, Seq("brand"), "inner")
        .orderBy(desc("rating_number"))
        .show(30, truncate = 60)

    } finally {
      candidates.unpersist()
    }
  }



  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ReviewLens - Metadata Exploration")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val metadata = spark.read.parquet(metadataPath)

      exploreCandidateProducts(metadata)

    } finally {
      spark.stop()
    }
  }

}
