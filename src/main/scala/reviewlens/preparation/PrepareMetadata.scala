
package reviewlens.preparation

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

import java.nio.file.{Files, Paths, StandardCopyOption}

object PrepareMetadata {

  // =========================================================
  // Configuration
  // =========================================================

  private val metadataPath =
    "data/raw/raw_meta_Electronics"

  private val candidatesPath =
    "data/processed/product_candidates.jsonl"

  private val cleanedReviewsPath =
    "data/processed/electronics_targeted_cleaned.jsonl"

  private val finalProductsPath =
    "data/processed/products.jsonl"

  private val finalReviewsPath =
    "data/processed/reviews_selected.jsonl"

  private val numberOfBrands = 10
  private val candidatesPerBrand = 10
  private val productsPerBrand = 5

  private val minimumRatings = 1000
  private val minimumReviews = 300
  private val maximumReviews = 500

  // =========================================================
  // STAGE 1: Clean and prepare product metadata
  // =========================================================

  def cleanMetadata(metadata: DataFrame): DataFrame = {

    metadata

      // Extract the explicit brand from the details JSON.
      // Normalize brand names to avoid case-sensitive duplicates.
      .withColumn(
        "brand",
        lower(trim(get_json_object(col("details"), "$.Brand")))
      )

      // Use the last category as the initial product type.
      // try_element_at safely handles empty category arrays.
      .withColumn(
        "product_type",
        trim(try_element_at(col("categories"), lit(-1)))
      )

      // Keep products with valid identifiers and titles.
      .filter(
        col("parent_asin").isNotNull &&
          length(trim(col("parent_asin"))) > 0 &&
          col("title").isNotNull &&
          length(trim(col("title"))) > 0
      )

      // Exclude missing or generic brand names.
      .filter(
        col("brand").isNotNull &&
          length(col("brand")) > 0 &&
          !col("brand").isin(
            "unknown",
            "generic",
            "unbranded",
            "n/a",
            "none"
          )
      )

      // Require a meaningful initial category.
      .filter(
        col("product_type").isNotNull &&
          length(col("product_type")) > 0
      )

      // Select products with valid Amazon ratings and
      // sufficient rating activity.
      // Rating count is not the same as written review count.
      .filter(
        col("average_rating").between(1.0, 5.0) &&
          col("rating_number") >= minimumRatings
      )

      // Keep the metadata fields required by ReviewLens.
      .select(
        trim(col("parent_asin")).as("parent_asin"),
        col("brand"),
        trim(col("title")).as("product_title"),
        col("product_type"),
        col("main_category"),
        col("categories"),
        col("features").as("advertised_features"),
        col("description"),
        col("details").as("specifications"),
        col("average_rating").as("amazon_average_rating"),
        col("rating_number").as("amazon_rating_number"),
        col("price"),
        col("images")
      )

      // Each parent ASIN represents one catalog entry.
      .dropDuplicates("parent_asin")
  }

  // =========================================================
  // STAGE 2: Select the top 10 eligible brands
  // =========================================================

  def selectTopBrands(products: DataFrame): DataFrame = {

    products

      // Calculate product and category coverage per brand.
      .groupBy("brand")
      .agg(
        countDistinct("parent_asin").as("product_count"),
        countDistinct("product_type").as("type_count"),
        sum("amazon_rating_number").as("total_rating_count")
      )

      // Require sufficient products and category diversity.
      .filter(
        col("product_count") >= candidatesPerBrand &&
          col("type_count") >= 2
      )

      // Rank brands by eligible product coverage.
      // Rating count is used as a secondary ranking criterion.
      .orderBy(
        col("product_count").desc,
        col("total_rating_count").desc,
        col("brand").asc
      )

      .limit(numberOfBrands)
  }

  // =========================================================
  // STAGE 3: Select 10 candidate products per brand
  // =========================================================

  def selectCandidateProducts(
                               products: DataFrame,
                               topBrands: DataFrame
                             ): DataFrame = {

    // Keep products belonging to the selected brands.
    val brandProducts = products.join(
      broadcast(topBrands.select("brand")),
      Seq("brand"),
      "inner"
    )

    // Rank products within each brand and product type.
    // Products with more Amazon ratings receive priority.
    val typeWindow = Window
      .partitionBy("brand", "product_type")
      .orderBy(
        col("amazon_rating_number").desc,
        col("parent_asin").asc
      )

    val rankedByType = brandProducts.withColumn(
      "type_rank",
      row_number().over(typeWindow)
    )

    // Prioritize the highest-ranked product from each type.
    // This encourages product diversity within each brand.
    val brandWindow = Window
      .partitionBy("brand")
      .orderBy(
        col("type_rank").asc,
        col("amazon_rating_number").desc,
        col("parent_asin").asc
      )

    rankedByType
      .withColumn(
        "candidate_rank",
        row_number().over(brandWindow)
      )
      .filter(
        col("candidate_rank") <= candidatesPerBrand
      )
      .drop("type_rank")
  }

  // =========================================================
  // STAGE 4: Validate the candidate dataset
  // =========================================================

  def validateCandidates(candidates: DataFrame): Unit = {

    val expectedProducts =
      numberOfBrands * candidatesPerBrand

    val totalProducts = candidates.count()

    val totalBrands = candidates
      .select("brand")
      .distinct()
      .count()

    val uniqueProducts = candidates
      .select("parent_asin")
      .distinct()
      .count()

    require(
      totalBrands == numberOfBrands,
      "Incorrect number of candidate brands"
    )

    require(
      totalProducts == expectedProducts,
      "Incorrect number of candidate products"
    )

    require(
      uniqueProducts == expectedProducts,
      "Duplicate candidate products detected"
    )

    require(
      candidates
        .groupBy("brand")
        .count()
        .filter(col("count") =!= candidatesPerBrand)
        .count() == 0,
      "Incorrect candidate coverage per brand"
    )

    println("\n===== Candidate Product Coverage =====")

    candidates
      .groupBy("brand")
      .agg(
        count(lit(1)).as("products"),
        countDistinct("product_type").as("product_types")
      )
      .orderBy("brand")
      .show(numberOfBrands, truncate = false)

    println("\n===== Candidate Products =====")

    candidates
      .select(
        "brand",
        "parent_asin",
        "product_title",
        "product_type",
        "amazon_average_rating",
        "amazon_rating_number",
        "candidate_rank"
      )
      .orderBy("brand", "candidate_rank")
      .show(expectedProducts, truncate = false)

    println(s"Total candidate brands: $totalBrands")
    println(s"Total candidate products: $totalProducts")
    println(s"Unique candidate products: $uniqueProducts")

    println("\nSUCCESS: Candidate validation passed.")
  }

  // =========================================================
  // MODE 1: Prepare and save candidate products
  // =========================================================

  def prepareCandidates(spark: SparkSession): Unit = {

    println("\nReading Amazon product metadata...")

    val metadata = spark.read.parquet(metadataPath)

    // Cache intermediate datasets because they are reused.
    val products = cleanMetadata(metadata).cache()

    println(s"Eligible metadata products: ${products.count()}")

    val topBrands = selectTopBrands(products).cache()

    println("\n===== Selected Brands =====")
    topBrands.show(numberOfBrands, truncate = false)

    val candidates = selectCandidateProducts(
      products,
      topBrands
    ).cache()

    try {

      validateCandidates(candidates)

      // Spark writes a directory containing one JSON part file.
      // The Python downloader reads this candidate directory.
      candidates
        .orderBy("brand", "candidate_rank")
        .coalesce(1)
        .write
        .mode("overwrite")
        .json(candidatesPath)

      println(s"\nCandidates saved to: $candidatesPath")

    } finally {

      candidates.unpersist()
      topBrands.unpersist()
      products.unpersist()
    }
  }

  // =========================================================
  // MODE 2: Explore eligible products after review retrieval
  // =========================================================

  def exploreEligibleProducts(spark: SparkSession): Unit = {

    val candidates = spark.read.json(candidatesPath)

    val reviews = spark.read.json(cleanedReviewsPath)

    // Calculate written review coverage and temporal statistics.
    val reviewStats = reviews
      .groupBy("parent_asin")
      .agg(
        count(lit(1)).as("review_count"),

        countDistinct("user_id")
          .as("unique_reviewers"),

        min("review_datetime")
          .as("first_review"),

        max("review_datetime")
          .as("last_review"),

        countDistinct(
          date_format(
            timestamp_millis(col("timestamp")),
            "yyyy-MM"
          )
        ).as("active_months")
      )

    // Join metadata with the actual written review statistics.
    // Only products with at least 300 reviews are eligible.
    val eligibleProducts = candidates
      .join(reviewStats, Seq("parent_asin"), "inner")
      .filter(col("review_count") >= minimumReviews)

    println("\n===== Eligible Products =====")

    eligibleProducts
      .select(
        "brand",
        "parent_asin",
        "product_title",
        "product_type",
        "review_count",
        "unique_reviewers",
        "active_months",
        "first_review",
        "last_review"
      )
      .orderBy(
        col("brand").asc,
        col("review_count").desc,
        col("parent_asin").asc
      )
      .show(100, truncate = false)

    println(
      s"Total eligible products: ${eligibleProducts.count()}"
    )
  }

  // =========================================================
  // STAGE 5: Define the manually approved final products
  // =========================================================

  def finalProductSelection(spark: SparkSession): DataFrame = {

    import spark.implicits._

    // These products were selected after inspecting:
    // - Brand identity
    // - Product titles
    // - Written review counts
    // - Historical coverage
    // - Product diversity
    //
    // Each entry contains:
    // parent_asin and normalized product type.
    //
    // The original Amazon category is preserved separately.

    Seq(

      // Amazon Basics
      ("B00DS4G2AW", "Laptop Sleeves"),
      ("B00HEEOQBO", "Hard Drive Cases"),
      ("B00O1RTQJE", "Ethernet Cables"),
      ("B077W8JVFY", "Camera Tripods"),
      ("B0BGNG1294", "HDMI Cables"),

      // Apple
      ("B089SRK8VQ", "Smartphones"),
      ("B008ALA6DW", "Ethernet Adapters"),
      ("B0C235B94P", "Wireless Earbuds"),
      ("B074PWW6NS", "Tablets"),
      ("B0097BEDOC", "MP3 Players"),

      // ASUS
      ("B099Q9B6JV", "WiFi Adapters"),
      ("B0B9HYYT23", "Monitors"),
      ("B0B9SXHRFZ", "Routers"),
      ("B0CB1PRH8C", "Bluetooth Adapters"),
      ("B081V6W99V", "Laptops"),

      // Fintie
      ("B01LXOT3DN", "Remote Control Cases"),
      ("B06XRTFG29", "Tablet Cases"),
      ("B0781VC53L", "Stylus Accessories"),
      ("B07T6XMZQZ", "E-reader Cases"),
      ("B08L7BSNVN", "Keyboard Cases"),

      // Logitech
      ("B003VAHYQY", "Game Controllers"),
      ("B091JB6HQ7", "Computer Speakers"),
      ("B072JW9LT8", "Wireless USB Receivers"),
      ("B07FP8VLXS", "Keyboards"),
      ("B0BS1615YC", "Computer Headsets"),

      // Samsung
      ("B08KG14KCT", "Internal SSDs"),
      ("B08KXFRDZW", "Smart TVs"),
      ("B09JF83P1H", "Wireless Earbuds"),
      ("B09SJ9192T", "Monitors"),
      ("B0BLD1HN66", "Smartwatches"),

      // SanDisk
      ("B08CLNX58K", "MicroSD Cards"),
      ("B09GL247NY", "Internal SSDs"),
      ("B0B299XX2N", "MP3 Players"),
      ("B0BCFFR6TD", "External SSDs"),
      ("B0BSFT117F", "USB Flash Drives"),

      // Sony
      ("B00PKTU83U", "On-Ear Headphones"),
      ("B01DUF3UVC", "Boomboxes"),
      ("B07CQMZVZ6", "Wired Over-Ear Headphones"),
      ("B08DBDSVBC", "Wireless Over-Ear Headphones"),
      ("B094Y1K678", "Portable Bluetooth Speakers"),

      // TP-Link
      ("B09RS2KZK4", "WiFi Adapters"),
      ("B0B6DPD19Z", "Mesh WiFi Systems"),
      ("B0BS2TMK39", "WiFi Extenders"),
      ("B0BVJ4DHFQ", "Bluetooth Adapters"),
      ("B0BZLBL1L9", "Network Switches"),

      // UGREEN
      ("B01LPJSV96", "Tablet Stands"),
      ("B077SMC7TN", "Ethernet Adapters"),
      ("B0819W2H7V", "RCA Audio Cables"),
      ("B0BBMN8HMM", "Memory Card Readers"),
      ("B0B4FPB2ZK", "Drive Enclosures")

    ).toDF(
      "parent_asin",
      "normalized_product_type"
    )
  }

  // =========================================================
  // STAGE 6: Select 300-500 reviews per product
  // =========================================================

  def selectFinalReviews(
                          reviews: DataFrame,
                          selectedProducts: DataFrame
                        ): DataFrame = {

    // A left semi join keeps only reviews belonging to the
    // selected products without adding metadata columns.
    //
    // This preserves the original 11-column review schema.
    val matchedReviews = reviews.join(
      broadcast(selectedProducts.select("parent_asin")),
      Seq("parent_asin"),
      "left_semi"
    )

    // Window used to count reviews per product.
    val productWindow =
      Window.partitionBy("parent_asin")

    // Window used to rank reviews chronologically per product.
    // review_id provides deterministic ordering for equal times.
    val chronologicalWindow = Window
      .partitionBy("parent_asin")
      .orderBy(
        col("timestamp").asc,
        col("review_id").asc
      )

    val ranked = matchedReviews
      .withColumn(
        "available_count",
        count(lit(1)).over(productWindow)
      )
      .withColumn(
        "review_rank",
        row_number().over(chronologicalWindow)
      )

    // Deterministic systematic sampling.
    //
    // If a product has <= 500 reviews, keep all of them.
    //
    // Otherwise, distribute exactly 500 selected reviews
    // across the chronological sequence.
    //
    // This formula includes the first and last reviews.
    val sampled = ranked.filter(

      col("available_count") <= maximumReviews ||

        (
          col("review_rank") === 1 ||

            floor(
              (col("review_rank") - 1) *
                (maximumReviews - 1).toDouble /
                greatest(
                  col("available_count") - 1,
                  lit(1)
                )
            ) >

              floor(
                (col("review_rank") - 2) *
                  (maximumReviews - 1).toDouble /
                  greatest(
                    col("available_count") - 1,
                    lit(1)
                  )
              )
          )
    )

    // Remove temporary sampling columns.
    // Restore the agreed review schema and column order.
    sampled
      .select(
        "review_id",
        "asin",
        "parent_asin",
        "user_id",
        "rating",
        "title",
        "text",
        "timestamp",
        "review_datetime",
        "helpful_vote",
        "verified_purchase"
      )

      // Globally sort all products' reviews by event time.
      // Important for historical Kafka replay and watermarking.
      .orderBy(
        col("timestamp").asc,
        col("review_id").asc
      )
  }

  // =========================================================
  // STAGE 7: Export a single JSONL file
  // =========================================================

  def exportJsonl(
                   data: DataFrame,
                   outputPath: String,
                   sortColumns: Seq[String]
                 ): Unit = {

    val temporaryPath =
      outputPath + "_spark_output"

    // Spark normally produces a directory of part files.
    //
    // Repartition to one partition and explicitly sort it
    // before writing to preserve the required file order.
    data
      .repartition(1)
      .sortWithinPartitions(
        sortColumns.map(name => col(name).asc): _*
      )

      // Convert every DataFrame row into one JSON string.
      // Preserve fields containing null values.
      .select(
        to_json(
          struct(data.columns.map(col): _*),
          Map("ignoreNullFields" -> "false")
        ).as("value")
      )

      .write
      .mode("overwrite")
      .text(temporaryPath)

    val outputDirectory = Paths.get(temporaryPath)

    val files = Files.list(outputDirectory)

    try {

      // Locate the single Spark-generated part file.
      val partFile = files
        .filter(path =>
          path.getFileName.toString.startsWith("part-")
        )
        .findFirst()
        .orElseThrow(() =>
          new IllegalStateException(
            "Spark output part file not found"
          )
        )

      // Copy it to the actual JSONL file used by the pipeline.
      Files.copy(
        partFile,
        Paths.get(outputPath),
        StandardCopyOption.REPLACE_EXISTING
      )

      println(s"JSONL exported to: $outputPath")

    } finally {
      files.close()
    }
  }

  // =========================================================
  // STAGE 8: Validate the final product catalog
  // =========================================================

  def validateFinalProducts(
                             selectedProducts: DataFrame
                           ): Unit = {

    val expectedProducts =
      numberOfBrands * productsPerBrand

    require(
      selectedProducts.count() == expectedProducts,
      "Expected exactly 50 products"
    )

    require(
      selectedProducts
        .select("parent_asin")
        .distinct()
        .count() == expectedProducts,
      "Duplicate products detected"
    )

    require(
      selectedProducts
        .select("brand")
        .distinct()
        .count() == numberOfBrands,
      "Expected exactly 10 brands"
    )

    require(
      selectedProducts
        .groupBy("brand")
        .count()
        .filter(col("count") =!= productsPerBrand)
        .count() == 0,
      "Expected five products per brand"
    )

    require(
      selectedProducts
        .filter(
          col("available_review_count") < minimumReviews
        )
        .count() == 0,
      "Insufficient reviews for selected products"
    )

    require(
      selectedProducts
        .filter(
          col("product_type").isNull ||
            length(trim(col("product_type"))) === 0
        )
        .count() == 0,
      "Missing normalized product type"
    )

    println("\nSUCCESS: Final product validation passed.")
  }

  // =========================================================
  // STAGE 9: Validate final review selection
  // =========================================================

  def validateFinalReviews(
                            selectedReviews: DataFrame,
                            finalProducts: DataFrame
                          ): Unit = {

    // Every product must have between 300 and 500 reviews.
    require(
      finalProducts
        .filter(
          col("selected_review_count").isNull ||
            col("selected_review_count") < minimumReviews ||
            col("selected_review_count") > maximumReviews
        )
        .count() == 0,
      "Invalid selected review coverage"
    )

    // Each product must retain exactly min(available, 500).
    require(
      finalProducts
        .filter(
          col("selected_review_count") =!=
            least(
              col("available_review_count"),
              lit(maximumReviews)
            )
        )
        .count() == 0,
      "Incorrect sampling count"
    )

    val totalReviews = selectedReviews.count()

    // Ensure that review IDs remain unique after selection.
    require(
      selectedReviews
        .select("review_id")
        .distinct()
        .count() == totalReviews,
      "Duplicate review IDs detected"
    )

    // Ensure that every selected review has a catalog entry.
    val unmatchedReviews = selectedReviews.join(
      finalProducts.select("parent_asin"),
      Seq("parent_asin"),
      "left_anti"
    ).count()

    require(
      unmatchedReviews == 0,
      "Reviews without matching product metadata"
    )

    // Preserve the original Kafka review schema.
    require(
      selectedReviews.columns.length == 11,
      "Incorrect review schema"
    )

    // Verify that catalog counts match the review dataset.
    val catalogReviewCount = finalProducts
      .agg(sum("selected_review_count"))
      .first()
      .getLong(0)

    require(
      catalogReviewCount == totalReviews,
      "Product catalog and review counts do not match"
    )

    println("\nSUCCESS: Final review validation passed.")
  }

  // =========================================================
  // STAGE 10: Display final dataset statistics
  // =========================================================

  def showFinalSummary(
                        finalProducts: DataFrame,
                        selectedReviews: DataFrame
                      ): Unit = {

    println("\n===== Final Product Coverage =====")

    finalProducts
      .select(
        "brand",
        "parent_asin",
        "product_type",
        "available_review_count",
        "selected_review_count"
      )
      .orderBy("brand", "product_type")
      .show(50, truncate = false)

    println("\n===== Final Brand Coverage =====")

    finalProducts
      .groupBy("brand")
      .agg(
        count(lit(1)).as("products"),

        countDistinct("product_type")
          .as("product_types"),

        sum("available_review_count")
          .as("available_reviews"),

        sum("selected_review_count")
          .as("selected_reviews")
      )
      .orderBy("brand")
      .show(numberOfBrands, truncate = false)

    println("\n===== Final Historical Coverage =====")

    selectedReviews
      .agg(
        min("review_datetime").as("earliest_review"),
        max("review_datetime").as("latest_review")
      )
      .show(truncate = false)

    println("\n===== Historical Coverage per Product =====")

    selectedReviews
      .groupBy("parent_asin")
      .agg(
        countDistinct(
          date_format(
            timestamp_millis(col("timestamp")),
            "yyyy-MM"
          )
        ).as("active_months"),

        min("review_datetime").as("first_review"),
        max("review_datetime").as("last_review")
      )
      .join(
        finalProducts.select("parent_asin", "brand"),
        Seq("parent_asin"),
        "inner"
      )
      .orderBy("brand", "parent_asin")
      .show(50, truncate = false)

    println("\n===== Selected Reviews per Year =====")

    selectedReviews
      .withColumn(
        "year",
        year(timestamp_millis(col("timestamp")))
      )
      .groupBy("year")
      .agg(
        count(lit(1)).as("review_count")
      )
      .orderBy("year")
      .show(50, truncate = false)

    println("\n===== Final Dataset Summary =====")

    println(
      s"Brands: ${
        finalProducts.select("brand").distinct().count()
      }"
    )

    println(s"Products: ${finalProducts.count()}")
    println(s"Selected reviews: ${selectedReviews.count()}")
    println(s"Review columns: ${selectedReviews.columns.length}")
    println(s"Product columns: ${finalProducts.columns.length}")
  }

  // =========================================================
  // MODE 3: Prepare the final datasets
  // =========================================================

  def prepareFinalDataset(spark: SparkSession): Unit = {

    println("\nReading candidate metadata and cleaned reviews...")

    val candidates = spark.read.json(candidatesPath)

    val reviews = spark.read.json(cleanedReviewsPath)

    val selection = finalProductSelection(spark)

    // Calculate the actual available written review counts.
    val availableCounts = reviews
      .groupBy("parent_asin")
      .agg(
        count(lit(1)).as("available_review_count")
      )

    // Select the approved products using parent_asin.
    //
    // Preserve the original Amazon category and introduce
    // the normalized category used by ReviewLens.
    val selectedProducts = candidates
      .join(
        broadcast(selection),
        Seq("parent_asin"),
        "inner"
      )
      .withColumnRenamed(
        "product_type",
        "product_type_original"
      )
      .withColumnRenamed(
        "normalized_product_type",
        "product_type"
      )
      .drop("candidate_rank")
      .join(
        availableCounts,
        Seq("parent_asin"),
        "inner"
      )
      .cache()

    validateFinalProducts(selectedProducts)

    // Select the final reviews without enriching them yet.
    // Metadata enrichment will happen during streaming.
    val selectedReviews = selectFinalReviews(
      reviews,
      selectedProducts
    ).cache()

    // Calculate the final selected review count per product.
    val selectedCounts = selectedReviews
      .groupBy("parent_asin")
      .agg(
        count(lit(1)).as("selected_review_count")
      )

    // Add selected review counts to the product catalog.
    val finalProducts = selectedProducts
      .join(
        selectedCounts,
        Seq("parent_asin"),
        "left"
      )
      .cache()

    try {

      validateFinalReviews(
        selectedReviews,
        finalProducts
      )

      showFinalSummary(
        finalProducts,
        selectedReviews
      )

      // Export the final static product catalog.
      exportJsonl(
        finalProducts,
        finalProductsPath,
        Seq("brand", "parent_asin")
      )

      // Export the final chronological streaming input.
      exportJsonl(
        selectedReviews,
        finalReviewsPath,
        Seq("timestamp", "review_id")
      )

      println("\nSUCCESS: Final datasets prepared.")

    } finally {

      finalProducts.unpersist()
      selectedReviews.unpersist()
      selectedProducts.unpersist()
    }
  }

  // =========================================================
  // MAIN: Select the execution mode
  // =========================================================

  def main(args: Array[String]): Unit = {

    // Default mode is final preparation.
    val mode = args.headOption
      .getOrElse("final")
      .toLowerCase

    val spark = SparkSession.builder()
      .appName(s"ReviewLens - Metadata Preparation ($mode)")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {

      mode match {

        // Prepare 100 candidate products from raw metadata.
        case "candidates" =>
          prepareCandidates(spark)

          // Explore products with sufficient written reviews.
        case "explore" =>
          exploreEligibleProducts(spark)

          // Prepare the final product and review datasets.
        case "final" =>
          prepareFinalDataset(spark)

          // Reject unsupported execution modes.
        case _ =>
          throw new IllegalArgumentException(
            "Invalid mode. Use: candidates, explore, or final"
          )
      }

    } finally {

      // Release Spark resources after execution.
      spark.stop()
    }
  }
}
