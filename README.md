# Sales Spark Source Code

Scala 2.12.18 and Apache Spark 3.5.7 source for the sales DataFrame assignment. The code loads a public Kaggle CSV, checks data quality, calculates transaction sales and grouped revenue, compares RDD and DataFrame category totals, records measured execution times, and writes Spark query plans.

## Dataset

[Online Sales Dataset - Popular Marketplace Data](https://www.kaggle.com/datasets/shreyanshverma27/online-sales-dataset-popular-marketplace-data) by ShreyanshVerma27. The source has transaction ID, product, category, quantity, unit price, date, and region. It has no physical store location, cost field, or stated currency. The code reports sales region rather than store revenue and treats 10,000 as a threshold in unspecified source units.

The original CSV is downloaded on the first run using Kaggle's public dataset endpoint. It is stored at `data/sales_dataset.csv` and is ignored by Git. The program does not create sample records.

## Run

Install Java 11 and [Coursier](https://get-coursier.io/) (`cs` command), then run:

```bash
./tools/run.sh
```

The script downloads the Kaggle CSV if absent, fetches Spark and Scala jars from Maven Central, compiles `src/main/scala/SalesAnalysis.scala`, and runs the application. Results appear in `results/`. For an extended live Spark UI period:

```bash
SPARK_UI_HOLD_SECONDS=240 ./tools/run.sh
```

The Spark UI is available at `http://localhost:4040` while the application runs. IntelliJ IDEA can import `build.sbt` for editing. The Scala source was compiled and executed on macOS arm64 with Java 11.0.30; the full run had 240 input and cleaned rows.

## Complete project files

The executed assignment is now preserved in [`complete_project/`](complete_project/). This folder contains the original Kaggle CSV and metadata, Scala source, build file, every analytical CSV and report, full execution log, query plans, screenshots, compiled classes, and the original local run script. No file from that project was replaced during upload.

The separate [`validation_run/`](validation_run/) folder preserves the outputs and compiled classes from the source-only repository's independent rerun. Its result timings differ from the original run because they were measured again. The original version of this source repository's README and ignore rules are saved in [`docs/`](docs/).

For the complete assignment, start with [`complete_project/README.md`](complete_project/README.md). The full evidence repository is also retained privately as a backup.
