import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.util.Locale

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DecimalType

/** Sales analysis of the unmodified Kaggle CSV. Run from the project root. */
object SalesAnalysis {
  private val sourceColumns = Seq("Transaction ID", "Date", "Product Category", "Product Name",
    "Units Sold", "Unit Price", "Total Revenue", "Region", "Payment Method")

  private def write(path: Path, value: String): Unit =
    Files.write(path, value.getBytes(StandardCharsets.UTF_8))

  private def capture(body: => Unit): String = {
    val buffer = new ByteArrayOutputStream()
    val stream = new PrintStream(buffer, true, "UTF-8")
    try scala.Console.withOut(stream)(body) finally stream.close()
    buffer.toString("UTF-8")
  }

  /** Spark writes CSV directories; this keeps the requested single CSV filenames. */
  private def saveCsv(df: DataFrame, destination: Path): Unit = {
    val temp = destination.resolveSibling(destination.getFileName.toString + ".spark-tmp")
    if (Files.exists(temp)) {
      val walk = Files.walk(temp)
      try walk.sorted(java.util.Comparator.reverseOrder[Path]()).forEach(p => Files.deleteIfExists(p))
      finally walk.close()
    }
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(temp.toString)
    val files = Files.list(temp)
    val part = try files.filter(p => p.getFileName.toString.startsWith("part-") &&
      p.getFileName.toString.endsWith(".csv")).findFirst().orElseThrow(() =>
      new IllegalStateException("Spark did not produce a CSV part file")) finally files.close()
    Files.move(part, destination, StandardCopyOption.REPLACE_EXISTING)
    val walk = Files.walk(temp)
    try walk.sorted(java.util.Comparator.reverseOrder[Path]()).forEach(p => Files.deleteIfExists(p))
    finally walk.close()
  }

  private def table(df: DataFrame, rows: Int = 50): String =
    capture { df.show(rows, truncate = false) }

  private def fmtMs(nanos: Long): String =
    String.format(Locale.ROOT, "%.3f", Double.box(nanos / 1000000.0))

  def main(args: Array[String]): Unit = {
    val root = Paths.get(args.headOption.getOrElse(".")).toAbsolutePath.normalize()
    val data = root.resolve("data/sales_dataset.csv")
    val results = root.resolve("results")
    Files.createDirectories(results)
    require(Files.isRegularFile(data), s"Missing Kaggle CSV: $data")

    val spark = SparkSession.builder().appName("Sales DataFrame and RDD Analysis")
      .master("local[2]")
      .config("spark.ui.enabled", "true")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      println(s"Spark version: ${spark.version}")
      println(s"Scala version: ${scala.util.Properties.versionNumberString}")
      println(s"Java version: ${System.getProperty("java.version")}")
      println(s"Master: ${spark.sparkContext.master}")
      println(s"Spark UI: ${spark.sparkContext.uiWebUrl.getOrElse("unavailable")}")
      println("Driver: this SalesAnalysis JVM; local executor tasks run in the Spark local runtime.")
      write(results.resolve("spark_ui_url.txt"), spark.sparkContext.uiWebUrl.getOrElse("unavailable") + "\n")

      val raw = spark.read.option("header", "true").option("inferSchema", "false")
        .option("mode", "FAILFAST").csv(data.toString)
      require(raw.columns.toSeq == sourceColumns,
        s"Unexpected source columns: ${raw.columns.mkString(", ")}")
      val rawCount = raw.count()
      val overview = new StringBuilder
      overview.append(s"Kaggle source rows: $rawCount\n")
      overview.append(s"Source column count: ${raw.columns.length}\n")
      overview.append(s"Source columns: ${raw.columns.mkString(", ")}\n")
      overview.append("Raw schema and data types:\n").append(capture { raw.printSchema() })
      overview.append("First 10 source records:\n").append(table(raw, 10))
      write(results.resolve("dataset_overview.txt"), overview.toString)
      println(overview.toString)

      // Keep raw strings for faithful source quality checks. Invalid casts become null.
      val checked = raw.select(
        trim(col("Transaction ID")).as("transaction_id"),
        trim(col("Product Name")).as("product_name"),
        trim(col("Product Category")).as("category"),
        trim(col("Region")).as("sales_region"),
        trim(col("Units Sold")).as("quantity_text"),
        trim(col("Unit Price")).as("unit_price_text"),
        trim(col("Date")).as("date_text")
      ).withColumn("quantity_sold", col("quantity_text").cast("integer"))
        .withColumn("unit_price", col("unit_price_text").cast(DecimalType(18, 2)))
        .withColumn("transaction_date", to_date(col("date_text"), "yyyy-MM-dd"))

      val missing = sourceColumns.map { name =>
        val n = raw.filter(col(name).isNull || length(trim(col(name))) === 0).count()
        s"$name: $n"
      }
      val invalidQuantity = checked.filter(col("quantity_text").isNotNull &&
        length(col("quantity_text")) > 0 &&
        (col("quantity_sold").isNull || col("quantity_sold") <= 0)).count()
      val invalidPrice = checked.filter(col("unit_price_text").isNotNull &&
        length(col("unit_price_text")) > 0 &&
        (col("unit_price").isNull || col("unit_price") <= 0)).count()
      val invalidDate = checked.filter(col("date_text").isNotNull &&
        length(col("date_text")) > 0 && col("transaction_date").isNull).count()
      val duplicateIds = checked.groupBy("transaction_id").count()
        .filter(col("transaction_id").isNotNull && col("count") > 1)
      val duplicateGroups = duplicateIds.count()
      val duplicateExtraRows = duplicateIds.agg(coalesce(sum(col("count") - 1), lit(0L))).first().getLong(0)

      val valid = checked.filter(
        col("transaction_id").isNotNull && length(col("transaction_id")) > 0 &&
        col("product_name").isNotNull && length(col("product_name")) > 0 &&
        col("category").isNotNull && length(col("category")) > 0 &&
        col("sales_region").isNotNull && length(col("sales_region")) > 0 &&
        col("quantity_sold") > 0 && col("unit_price") > 0 &&
        col("transaction_date").isNotNull)
      // IDs are expected to be unique. Deterministic ordering resolves duplicates if present.
      val ranked = valid.withColumn("id_rank", row_number().over(
        Window.partitionBy("transaction_id")
          .orderBy(col("transaction_date"), col("product_name"), col("sales_region"))))
      val cleaned = ranked.filter(col("id_rank") === 1).select(
        col("transaction_id"), col("product_name"), col("category"), col("sales_region"),
        col("quantity_sold"), col("unit_price"), col("transaction_date"))
        .withColumn("sales_amount", (col("quantity_sold") * col("unit_price")).cast(DecimalType(20, 2)))
        .cache()
      val cleanCount = cleaned.count()
      val quality = new StringBuilder
      quality.append(s"Rows before cleaning: $rawCount\nRows after cleaning: $cleanCount\n")
      quality.append("Missing or null source fields (blank and null combined):\n")
      quality.append(missing.mkString("\n")).append("\n")
      quality.append(s"Invalid nonblank quantities (non-numeric or <= 0): $invalidQuantity\n")
      quality.append(s"Invalid nonblank prices (non-numeric or <= 0): $invalidPrice\n")
      quality.append(s"Invalid nonblank dates: $invalidDate\n")
      quality.append(s"Duplicate transaction ID groups: $duplicateGroups\n")
      quality.append(s"Extra rows in duplicate ID groups: $duplicateExtraRows\n")
      quality.append("Cleaning: trim required fields, parse integer/decimal/date, reject invalid or incomplete rows, retain one deterministic row per ID. Original CSV preserved.\n")
      quality.append("Region is a sales region, not a store location. The source does not identify individual stores.\n")
      quality.append("Source currency is unspecified; no INR conversion was made.\n")
      write(results.resolve("data_quality_report.txt"), quality.toString)
      println(quality.toString)

      val transactionSales = cleaned.orderBy("transaction_id")
      val categoryRevenue = cleaned.groupBy("category")
        .agg(sum("sales_amount").cast(DecimalType(22, 2)).as("revenue"),
          sum("quantity_sold").as("units_sold"), count(lit(1)).as("transactions"))
        .orderBy(desc("revenue"), asc("category"))
      val topProducts = cleaned.groupBy("product_name")
        .agg(sum("quantity_sold").as("units_sold"),
          sum("sales_amount").cast(DecimalType(22, 2)).as("revenue"))
        .sort(desc("units_sold"), asc("product_name")).limit(5)
      val regionRevenue = cleaned.groupBy("sales_region")
        .agg(sum("sales_amount").cast(DecimalType(22, 2)).as("revenue"),
          count(lit(1)).as("transactions"))
        .orderBy(desc("revenue"), asc("sales_region"))
      val highValue = cleaned.filter(col("sales_amount") > lit(10000))
        .orderBy(desc("sales_amount"), asc("transaction_id"))

      saveCsv(transactionSales, results.resolve("transaction_sales.csv"))
      saveCsv(categoryRevenue, results.resolve("category_revenue.csv"))
      saveCsv(topProducts, results.resolve("top_5_products.csv"))
      saveCsv(regionRevenue, results.resolve("location_wise_revenue.csv"))
      saveCsv(highValue, results.resolve("high_value_transactions.csv"))

      val dataframeText = new StringBuilder
      dataframeText.append(s"Cleaned transaction count: ${cleaned.count()}\n")
      dataframeText.append("Cleaned typed schema:\n").append(capture { cleaned.printSchema() })
      dataframeText.append("Transaction sales (first 20):\n").append(table(transactionSales, 20))
      dataframeText.append("Category revenue:\n").append(table(categoryRevenue))
      dataframeText.append("Top five products by units sold:\n").append(table(topProducts))
      dataframeText.append("Revenue by source sales region (not physical store):\n").append(table(regionRevenue))
      dataframeText.append(s"Transactions with amount > 10000 in source currency: ${highValue.count()}\n")
      dataframeText.append(table(highValue, 20))
      dataframeText.append("Source currency unspecified; this is not verified as a ₹10,000 threshold.\n")
      dataframeText.append("Example select/filter: positive sales in Electronics:\n")
      dataframeText.append(table(cleaned.select("transaction_id", "category", "sales_amount")
        .filter(col("category") === "Electronics" && col("sales_amount") > 0).orderBy("transaction_id"), 10))
      write(results.resolve("dataframe_results.txt"), dataframeText.toString)
      println(dataframeText.toString)

      val plan = "explain(true):\n" + capture { categoryRevenue.explain(true) } +
        "\nexplain(formatted):\n" + capture { categoryRevenue.explain("formatted") }
      write(results.resolve("execution_plan.txt"), plan)
      println(plan)

      // Same category-revenue operation, same cleaned rows, actual actions timed.
      def dataframeRun(): Seq[(String, BigDecimal)] = categoryRevenue
        .select("category", "revenue").collect().toSeq
        .map(r => (r.getString(0), BigDecimal(r.getDecimal(1)))).sortBy(_._1)
      def rddRun(): Seq[(String, BigDecimal)] = cleaned.select("category", "sales_amount")
        .rdd.map(r => (r.getString(0), BigDecimal(r.getDecimal(1))))
        .reduceByKey(_ + _).collect().toSeq.sortBy(_._1)
      dataframeRun(); rddRun() // warm up both paths, excluded from measurements
      val rows = scala.collection.mutable.ArrayBuffer.empty[(String, Int, String, Int)]
      var dfResult = Seq.empty[(String, BigDecimal)]
      var rddResult = Seq.empty[(String, BigDecimal)]
      for (run <- 1 to 3) {
        val startDf = System.nanoTime()
        dfResult = dataframeRun()
        rows += (("DataFrame", run, fmtMs(System.nanoTime() - startDf), cleanCount.toInt))
        val startRdd = System.nanoTime()
        rddResult = rddRun()
        rows += (("RDD", run, fmtMs(System.nanoTime() - startRdd), cleanCount.toInt))
      }
      require(dfResult == rddResult, "RDD and DataFrame category totals differ")
      val header = "approach,run,elapsed_ms,input_rows\n"
      val csv = header + rows.map { case (kind, run, ms, n) => s"$kind,$run,$ms,$n" }.mkString("\n") + "\n"
      write(results.resolve("performance_comparison.csv"), csv)
      val resultLines = dfResult.map { case (category, amount) => s"$category,$amount" }.mkString("\n") + "\n"
      write(results.resolve("dataframe_results.txt"), dataframeText.toString +
        "Category revenue benchmark result (category, amount):\n" + resultLines)
      write(results.resolve("rdd_results.txt"), "RDD category revenue (category, amount):\n" + resultLines)
      println("RDD and DataFrame category revenue results match exactly.")
      println(csv)

      // Evidence of lazy evaluation: the transformation creates no job in its job group.
      val group = "lazy-evaluation-demonstration"
      spark.sparkContext.setJobGroup(group, "Lazy evaluation: Electronics revenue")
      val lazyQuery = cleaned.filter(col("category") === "Electronics")
        .groupBy("category").agg(sum("sales_amount").as("revenue"))
      val before = spark.sparkContext.statusTracker.getJobIdsForGroup(group).length
      val lazyRows = lazyQuery.collect()
      val after = spark.sparkContext.statusTracker.getJobIdsForGroup(group).length
      spark.sparkContext.clearJobGroup()
      val lazyText = s"Jobs after defining transformations, before collect(): $before\n" +
        s"Jobs after collect() action: $after\n" +
        s"Electronics result: ${lazyRows.mkString(", ")}\n"
      write(results.resolve("lazy_evaluation.txt"), lazyText)
      println(lazyText)

      println("All analysis files written successfully.")
      val holdSeconds = sys.env.get("SPARK_UI_HOLD_SECONDS").flatMap(s =>
        scala.util.Try(s.toInt).toOption).getOrElse(0)
      if (holdSeconds > 0) {
        println(s"Holding Spark UI for $holdSeconds seconds for genuine screenshots.")
        Thread.sleep(holdSeconds.toLong * 1000)
      }
    } finally spark.stop()
  }
}
