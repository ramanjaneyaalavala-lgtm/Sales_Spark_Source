# Sales Data Processing and Business Intelligence Using Spark DataFrames

## Introduction and problem

This Scala project reads a public Kaggle sales CSV with Apache Spark, validates it, calculates line item sales, and compares category revenue using DataFrames and RDDs. It also records Spark query plans, a lazy evaluation check, actual timing measurements, and screenshots of the live Spark web UI. The original CSV is preserved byte for byte.

The assignment scenario describes several **physical stores** and a **₹10,000** threshold. The selected Kaggle source is an **online marketplace** dataset. It has a geographic **Region**, but no store identifier or store location. Its metadata does not state a currency. Accordingly, this project reports region revenue and a numeric threshold of 10,000 **in unspecified source currency**. It does not claim store revenue or rupee results. The dataset has no cost of goods field, so profitability cannot be calculated; revenue is reported instead.

## Objectives

1. Load the original CSV as a DataFrame and inspect rows, columns, schema, and types.
2. Count missing, invalid, and duplicate values; clean required fields without changing the source.
3. Calculate line item amount as `quantity_sold * unit_price`, then aggregate by category, product, and sales region.
4. Filter transactions above 10,000 in source units.
5. Compare category revenue calculated through Spark DataFrame and RDD paths on the same cleaned rows.
6. Examine Spark jobs, DAG, physical plans, and lazy evaluation using actual run evidence.

## Kaggle dataset and provenance

| Item | Value |
|---|---|
| Dataset | [Online Sales Dataset - Popular Marketplace Data](https://www.kaggle.com/datasets/shreyanshverma27/online-sales-dataset-popular-marketplace-data) |
| Kaggle creator | ShreyanshVerma27 |
| Download | [Kaggle dataset API](https://www.kaggle.com/api/v1/datasets/download/shreyanshverma27/online-sales-dataset-popular-marketplace-data) |
| Original file | `Online Sales Data.csv` in the Kaggle ZIP |
| Source version | 1, per saved Kaggle API metadata |
| License | CC0: Public Domain, per saved Kaggle API metadata |
| Source SHA-256 | `f444f7e0360a50655b150a0272e5c15fd84a662a7e81ea9a1f3b5bab91a0c6ce` |
| Saved source | [`data/sales_dataset.csv`](data/sales_dataset.csv) and [`data/kaggle_metadata.json`](data/kaggle_metadata.json) |

The CSV contains 240 transactions and nine source columns. Kaggle describes each row as a transaction and `Region` as the geographic region where it occurred. It does not describe physical stores or a currency. Public Kaggle provenance does not by itself establish that the transactions are from a real business; the project does not make that claim.

### Attribute mapping

| Assignment concept | Actual CSV field | Analysis field | Note |
|---|---|---|---|
| Transaction ID | `Transaction ID` | `transaction_id` | Unique in this file |
| Product Name | `Product Name` | `product_name` | Direct |
| Category | `Product Category` | `category` | Direct |
| Store Location | none | none | `Region` is analyzed separately as `sales_region` |
| Quantity Sold | `Units Sold` | `quantity_sold` | Parsed as integer |
| Unit Price | `Unit Price` | `unit_price` | Parsed as decimal(18,2) |
| Transaction Date | `Date` | `transaction_date` | Parsed as `yyyy-MM-dd` |

The other source fields, `Total Revenue` and `Payment Method`, remain in the original CSV. Calculated sales use quantity and unit price as the assignment requests.

## Software and hardware

Tested on macOS arm64 with Amazon Corretto Java 11.0.30, Scala 2.12.18, Apache Spark 3.5.7, two local Spark worker threads (`local[2]`), and a 2 GB Java heap. An IntelliJ IDEA Scala project can import `build.sbt`. The test machine had no installed `spark-submit` or sbt command; the run used the locally available Coursier launcher to fetch Spark jars from Maven Central and invoked the Scala compiler and the main class directly. The source is still a standard sbt project.

## Project architecture and implementation

`SalesAnalysis` creates one `SparkSession`. The main JVM is the driver; `local[2]` executes Spark tasks in the local runtime. Spark reads the CSV with headers and all source fields initially as strings. The code checks the expected source column names explicitly, trims required fields, parses integer/decimal/date types, rejects incomplete or invalid rows, and deterministically retains one row per transaction ID. The source remains unchanged. The cleaned DataFrame is cached after its first action.

The source demonstrates `select`, `filter`, `withColumn`, `groupBy`, `agg`, `orderBy`, `sort`, `count`, `show`, and `printSchema`. It writes one ordinary, headered CSV per analytical output. Spark's generated `part-*.csv` is moved to the requested filename after each write.

The app uses `explain(true)` and `explain("formatted")` on the category revenue query. [`results/execution_plan.txt`](results/execution_plan.txt) contains parsed, analyzed, optimized, and physical plans. The physical plan shows an `InMemoryTableScan`, partial and final `HashAggregate`, an `Exchange`, and `AdaptiveSparkPlan`. The CSV scan's `ReadSchema` includes only fields used by the analysis, which is evidence of projection pruning. The plan reports `PushedFilters: []` for this CSV scan; this run does not demonstrate filter pushdown.

The [detailed query plan screenshot](screenshots/query_plan_detailed.png) displays the beginning of the actual `explain("formatted")` physical plan and its operator details. The complete 195-line formatted output is saved separately in [`results/query_plan_formatted.txt`](results/query_plan_formatted.txt). The [Spark SQL UI plan screenshot](screenshots/dataframe_execution.png) shows the expanded Details panel from the live application.

### Lazy evaluation and Spark UI

The app defines an Electronics filter and aggregation as transformations, then checks its Spark job group. It records **0 jobs before `collect()`** and **2 job IDs after `collect()`** in [`results/lazy_evaluation.txt`](results/lazy_evaluation.txt). Transformations build a logical plan; an action starts execution. Catalyst analyzes and optimizes the DataFrame query, while Spark chooses the physical plan and builds stages/tasks. The captured DAG shows the stage dependencies. The local UI was available at `http://localhost:4040` during the run and closes when the Spark application stops; the screenshots remain in `screenshots/`.

## Actual execution results

Compilation succeeded and the full Spark application ran. Results below come from the saved outputs; no values are coded into the Scala analysis.

| Check | Actual result |
|---|---:|
| Original / cleaned rows | 240 / 240 |
| Source columns | 9 |
| Missing required/source values | 0 in every column |
| Invalid quantities, prices, dates | 0, 0, 0 |
| Duplicate transaction IDs | 0 groups |
| Total calculated sales | 80,567.85 source units |
| Transactions above 10,000 source units | 0 |

Category revenue, descending:

| Category | Revenue | Units |
|---|---:|---:|
| Electronics | 34,982.41 | 66 |
| Home Appliances | 18,646.16 | 59 |
| Sports | 14,326.52 | 88 |
| Clothing | 8,128.93 | 145 |
| Beauty Products | 2,621.90 | 46 |
| Books | 1,861.93 | 114 |

Top five products by quantity, with alphabetical tie breaking:

| Product | Units | Revenue |
|---|---:|---:|
| Hanes ComfortSoft T-Shirt | 10 | 99.90 |
| The Catcher in the Rye by J.D. Salinger | 7 | 88.93 |
| Gap Essential Crewneck T-Shirt | 6 | 119.94 |
| Nike Air Force 1 | 6 | 539.94 |
| Spalding NBA Street Basketball | 6 | 149.94 |

Sales region revenue: North America 36,844.34; Asia 22,455.45; Europe 21,268.06. All three regions have 80 rows. These are transaction regions, not verified store locations.

## RDD and DataFrame comparison

Both paths aggregate **the same cleaned 240 rows** by category and produce exactly equal totals. The DataFrame path uses a schema, column expressions, and Spark SQL aggregation; Catalyst can optimize its logical plan. The RDD path maps `Row` objects into `(category, BigDecimal)` pairs and calls `reduceByKey`, giving explicit low level control but less declarative query optimization. The RDD conversion and Scala objects also have overhead, although memory use was not separately measured.

After one untimed warm up of each path, three timed actions produced these milliseconds on this local machine:

| Run | DataFrame | RDD |
|---:|---:|---:|
| 1 | 69.991 | 22.624 |
| 2 | 54.903 | 18.475 |
| 3 | 55.223 | 17.976 |
| Median | 55.223 | 18.475 |

The RDD action was faster in these tiny local runs. The test is too small and includes Spark scheduling overhead, so it does not establish a general performance winner. The raw timing evidence is [`results/performance_comparison.csv`](results/performance_comparison.csv); both result sets are saved in `results/`.

## Files and evidence

| Path | Contents |
|---|---|
| `data/sales_dataset.csv` | Original Kaggle CSV |
| `data/kaggle_metadata.json` | Kaggle API metadata |
| `src/main/scala/SalesAnalysis.scala` | Full Scala implementation |
| `build.sbt` | Scala/Spark dependency versions |
| `tools/run.sh` | Reproducible local compile and run command |
| `results/dataset_overview.txt` | First 10 rows, source schema, count, columns |
| `results/data_quality_report.txt` | Missing, invalid, duplicate, before/after counts |
| `results/transaction_sales.csv` | All 240 calculated line item amounts |
| `results/category_revenue.csv` | Grouped category totals |
| `results/top_5_products.csv` | Five products by units sold |
| `results/location_wise_revenue.csv` | Revenue by source sales region |
| `results/high_value_transactions.csv` | Header only because zero rows satisfy the numeric filter |
| `results/rdd_results.txt`, `results/dataframe_results.txt` | Actual analytical tables and comparison results |
| `results/performance_comparison.csv` | Six measured runs |
| `results/execution_plan.txt` | Actual Spark `explain` output |
| `results/query_plan_formatted.txt` | Complete formatted physical plan extracted from that output |
| `results/lazy_evaluation.txt` | Job count before/after action |
| `results/complete_execution_log.txt` | Full stdout/stderr from the Spark run |
| `screenshots/spark_ui.png`, `screenshots/dag_visualization.png`, `screenshots/dataframe_execution.png` | Genuine live Spark UI captures |
| `screenshots/query_plan_detailed.png` | Readable screenshot of the saved formatted Spark physical plan |
| `screenshots/console_execution.png`, `screenshots/dataset_output.png`, `screenshots/schema_output.png`, `screenshots/data_quality.png`, `screenshots/category_revenue.png`, `screenshots/top_products.png`, `screenshots/location_revenue.png`, `screenshots/rdd_comparison.png`, `screenshots/execution_plan.png` | Browser screenshots of the unedited saved run text |

The UI screenshots were captured during the `SPARK_UI_HOLD_SECONDS=240` period. The other screenshots show text files generated by the same run; they are not screenshots of an IDE terminal.

## Run again

From this project directory, with Java 11 and Coursier (`cs`) available:

```bash
./tools/run.sh
```

The script downloads official Maven dependencies on the first run, compiles `SalesAnalysis.scala`, runs it, and writes the complete log and CSV results. On this tested machine it discovers Coursier at `/Users/ram/.metals/cs`. To inspect the live UI, run:

```bash
SPARK_UI_HOLD_SECONDS=240 ./tools/run.sh
```

While it is holding, open `http://localhost:4040/jobs/` and `http://localhost:4040/SQL/`. `tools/capture_spark_ui.py` is an optional screenshot helper for a headless Chrome instance with DevTools port 9222; the saved screenshots are already included.

## Conclusion and limitations

The project completed the DataFrame and RDD computations with matching category totals, saved every requested analytical output, and preserved live Spark UI and DAG evidence. It cannot measure store level performance or product profit from this source, and its numeric high value filter is not a validated INR threshold. A source with store IDs, currency, and cost data would be needed to answer those business questions literally.
