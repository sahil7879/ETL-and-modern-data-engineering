# Module 5 - Apache Spark and PySpark Fundamentals (Azure Databricks)

**Modern Data Engineering | Day 2 | Participant Lab Guide**

## 1. Overview and training flow

Day 2 sequence: **Module 6 Databricks introduction → Module 4 Python → Module 5 PySpark → revisit advanced Module 6 Delta Lake/medallion concepts**. This guide assumes the Module 6 workspace, compute and Unity Catalog volume demonstration has been completed, and Module 4 has created the notebook datasets. Keep the original module numbers.

Python/Pandas processes data on one machine. As the retailer grows from small branch feeds to millions of transactions, a distributed Spark engine can divide work into partitions. Spark is not automatically faster on tiny data; its advantage is scalable computation. We translate the Module 4 rules into Spark DataFrame expressions and validate the same results.

~~~text
Unity Catalog volume                    Databricks managed Spark
  branch_orders.csv ---> raw + type conversion ---> lookup + quality
  customers.json -------------------------------> accept / reject
  oracle_orders.csv ---> explicit schema -------> completed aggregate
  api_targets.json ----> explode nested JSON ---> target join
                                                  |
                                          Parquet + verification
                                                  |
                                         Module 6 Delta Lake revisit
~~~

### Environment and prerequisites

| Component | Configuration |
|---|---|
| Workspace | Existing Azure Databricks workspace from Module 6 |
| Compute | Approved serverless or existing UC-compatible all-purpose compute, current LTS runtime |
| Notebook | Python notebook created manually in Workspace |
| SparkSession | Databricks supplies `spark`; no local Spark/JVM installation |
| Storage | Same Unity Catalog volume and participant ROOT as Module 4 |
| Data | Module 4 branch CSV + customers JSON + Oracle snapshot + nested targets JSON |
| Result | Parquet in a Module 5 participant folder, with exact reconciliation |

Azure Free Trial and Azure Databricks trial are distinct. Microsoft's current Azure Databricks trial setup requires an eligible subscription that is not an Azure Free Trial subscription. Verify compute and permissions before class; do not upgrade automatically. An authorised training workspace is the alternative if a participant cannot provision one. The managed volume needs suitable Unity Catalog permissions. No additional VM, custom cluster, DBFS root, Java installation or PySpark pip installation required. Serverless uses Spark Connect, so RDD APIs, SparkContext and DataFrame cache/persist operations are not supported. Required labs use DataFrame/SQL APIs; RDD and caching are conceptual or explicitly optional for supported classic compute. Notebook Python UDFs are optional if the workspace policy does not support them. See current serverless limitation documentation at the end.

### Notebook operation

1. Open the workspace from Module 6A and choose Workspace > your training folder > Create/New > Notebook. Name it **Module_05_Apache_Spark_and_PySpark**, select Python, and create it.
2. From the compute selector, choose the existing approved compute. Do not install Spark or create a second cluster. Verify the same catalog, schema, volume and participant ID used in Module 4.
3. Click the first empty cell, paste only Cell 1's code from this guide, run with Shift+Enter. Inspect the result. Click + Code below it to add Cell 2, then proceed one at a time. Do not run all until the Module 4 inputs and configuration are checked.
4. Create all later cells manually using their numbered headings; module5 directories and output Parquet are created by the code. In Catalog Explorer, inspect the volume folder and outputs after each relevant lab. No notebook file import is needed.

Each Python block is one cell. Run in order, using Shift+Enter. `display` renders DataFrames, `show` prints a text table, `printSchema` shows types. Do not run shell setup or call `spark.stop()` on the Databricks-managed session. Use the attached environment's Spark version. In cluster mode Databricks manages executors/driver; serverless abstracts backend resources. Preserve earlier volume data and write only to the Module 5 output.

## Lab 1 - Spark architecture, notebook session and compute

### Scenario

The retailer wants to parallelise data processing. First understand what Spark does and how it differs from the notebook runtime.

~~~text
Python notebook / client
        |  DataFrame expressions and actions
SparkSession -> planning and scheduling (driver/server)
        |
Managed compute / cluster manager allocates execution resources
        |
     Executor A            Executor B
   Task / partition      Task / partition
        \                   /
           Unity Catalog storage
~~~

| Component | Role in a sales pipeline |
|---|---|
| SparkSession | Entry point for DataFrames and Spark SQL. The platform creates it. |
| Driver | Coordinates job, plans tasks and gathers small results; separate Python client may exist in Spark Connect. |
| Cluster manager | Allocates resources; Databricks manages this abstraction. |
| Executor | Runs tasks and keeps data/shuffle blocks; managed serverless internals are not normally exposed. |
| Partition | Logical chunk of data; not necessarily an input file. |
| Task / stage / job | Work on one partition; staged groups of tasks; computation triggered by an action. |

### Cell 1 - Verify managed Spark and catalog

~~~python
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, StringType
from pyspark.sql.window import Window
from decimal import Decimal
from pathlib import Path
import re

print("Spark version:", spark.version)
display(spark.sql("SELECT current_catalog() AS catalog, current_schema() AS schema"))
display(spark.range(1, 6))
print("Count:", spark.range(1, 6).count())
~~~

Expected five rows (1–5). `spark.range` builds a DataFrame without a manual list, end exclusive; `count` executes Spark work. Databricks manages Spark configuration; do not install pyspark into the notebook, create a local master, or manually stop the shared session. The actual version may vary with runtime; the required API calls are compatible with current supported Databricks Spark runtimes. For safe conversion we use Databricks SQL `try_cast` expressions rather than require the newer Column.try_cast method.

### Cell 2 - Configure the same volume as Module 4

~~~python
CATALOG = spark.sql("SELECT current_catalog()").first()[0]  # match Module 4
SCHEMA = "retail_training"                              # match Module 4
VOLUME = "training_files"                              # match Module 4
PARTICIPANT = "participant01"                          # match Module 4 assigned ID
for value in (CATALOG, SCHEMA, VOLUME, PARTICIPANT):
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", value):
        raise ValueError("Invalid assigned name")
if CATALOG in {"hive_metastore", "system", "samples"}:
    raise ValueError("Choose your writable Unity Catalog catalog")
ROOT = Path(f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{PARTICIPANT}/retail_training")
M4 = ROOT / "module4"
M5 = ROOT / "module5"
M5_INPUT = M5 / "input"
M5_OUTPUT = M5 / "output"
for directory in (M5_INPUT, M5_OUTPUT):
    directory.mkdir(parents=True, exist_ok=True)
for file in [M4 / "input/branch_orders.csv", M4 / "input/customers.json",
             M4 / "output/oracle_orders.csv", M4 / "output/api_targets.json",
             M4 / "output/branch_clean.csv", M4 / "output/branch_rejected.csv"]:
    if not file.is_file():
        raise FileNotFoundError(f"Complete Module 4 or correct ROOT: {file}")
print("Module 4 source:", M4)
print("Module 5 output:", M5_OUTPUT)
~~~

The paths are persistent governed volume objects accessible to Spark and Python. `Path` builds paths; `str(path)` provides a Spark-compatible file location. Use the exact same root/participant name as Module 4. No local file copy from Azure VM or DBFS mount is necessary. Never use a driver-only path as a distributed source.

## Lab 2 - Data preparation and RDD/DataFrame programming model

### Scenario

The branch file has duplicate order ID 301 with two source records. In Module 4 we retained the first valid record. DataFrames have no guaranteed physical row ordering, so do not use monotonically_increasing_id to approximate the source file order. For the tiny teaching fixture, preserve the ordinal explicitly. Production feeds should have a stable source sequence or event metadata rather than serially number large files.

### Cell 3 - Create numbered branch source

~~~python
import csv

raw_fields = ["order_id", "customer_id", "amount", "status"]
with (M4 / "input/branch_orders.csv").open(encoding="utf-8", newline="") as source:
    reader = csv.DictReader(source)
    if reader.fieldnames != raw_fields:
        raise ValueError("Unexpected header")
    numbered = []
    for n, row in enumerate(reader, start=1):
        if None in row or any(row[k] is None for k in raw_fields):
            raise ValueError("Malformed source record")
        numbered.append({"source_record_no": n, **row})
with (M5_INPUT / "branch_numbered.csv").open("w", encoding="utf-8", newline="") as fh:
    writer = csv.DictWriter(fh, fieldnames=["source_record_no", *raw_fields])
    writer.writeheader()
    writer.writerows(numbered)
print("Numbered rows:", len(numbered))
assert len(numbered) == 10
~~~

Expected ten rows; record numbers 1 and 6 both have order 301. This step writes a small derived file, never alters Module 4 input. On large data this serial fixture preparation is not suitable.

### Cell 4 - Compare distributed collection concepts

An RDD (Resilient Distributed Dataset) is a low-level immutable distributed collection with lineage. A DataFrame is a distributed collection of named, typed columns, with declarative operations the optimizer can inspect. In modern ETL prefer DataFrames. RDDs are not supported in Spark Connect/serverless; the main exercise uses DataFrames everywhere.

~~~python
sample_rows = [("Delhi", 1200), ("Delhi", 800), ("Mumbai", 1500), ("Delhi", 2000)]
sample_df = spark.createDataFrame(sample_rows, "city string, amount int")
sample_df.printSchema()
display(sample_df)
display(sample_df.groupBy("city").agg(F.sum("amount").alias("revenue")).orderBy("city"))
print("Count:", sample_df.count())
~~~

Expected four completed order rows, Delhi 4000, Mumbai 1500. `createDataFrame` uses a tiny Python collection and explicit schema; never collect huge driver-side lists just to distribute them. groupBy/agg is declarative, rather than executing a Python loop.

### Cell 5 - Optional RDD trainer demo (classic dedicated compute only)

Default False. Do not enable on serverless or restricted standard access mode. This never requires provisioning an additional cluster; if not available, discuss what the code would do and proceed.

~~~python
RUN_CLASSIC_RDD_DEMO = False
if RUN_CLASSIC_RDD_DEMO:
    rdd = spark.sparkContext.parallelize(sample_rows, 2)
    print("RDD partitions:", rdd.getNumPartitions())
    print("RDD count:", rdd.count())
    print("City totals:", sorted(rdd.reduceByKey(lambda a, b: a + b).collect()))
else:
    print("RDD demonstration skipped: serverless-compatible DataFrame path used.")
~~~

`parallelize` creates two partitions; `reduceByKey` combines values and may shuffle; `collect` returns the tiny two-row result to the driver. The equivalent DataFrame code ran in the previous cell. DataFrames also support filtering, sorting, SQL, storage formats and query optimisation. Avoid RDD dependencies in future Databricks notebooks.

## Lab 3 - Read CSV and nested JSON with explicit schemas

### Scenario

Ingesting raw CSV may infer identifiers as integers or amount as string because one row contains "abc". A declared schema makes source contracts predictable. For untrusted branch data preserve raw text and cast during validation; for the already validated Oracle snapshot use typed date/decimal columns.

### Cell 6 - Compare default, inferred and explicit CSV schema

~~~python
branch_path = str(M4 / "input/branch_orders.csv")
raw_default = spark.read.option("header", True).csv(branch_path)
raw_default.printSchema()
raw_default.show(truncate=False)
inferred = spark.read.option("header", True).option("inferSchema", True).csv(branch_path)
inferred.printSchema()

raw_schema = StructType([
    StructField("source_record_no", LongType(), True),
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("amount", StringType(), True),
    StructField("status", StringType(), True)])
raw = (spark.read.schema(raw_schema).option("header", True).option("enforceSchema", False)
       .option("mode", "FAILFAST").csv(str(M5_INPUT / "branch_numbered.csv")))
raw.printSchema()
display(raw.orderBy("source_record_no"))
print("Raw count:", raw.count())
~~~

| API / option | Explanation |
|---|---|
| spark.read.csv | CSV data source; reads files or directories. |
| header=True | Interpret first record as column names. |
| inferSchema=True | Inspect values for likely types; extra work and may differ between batches. |
| StructType / StructField | Define column names, data types and nullability. |
| LongType / StringType | 64-bit integer / text. |
| schema | Apply explicit contract. |
| enforceSchema=False | Check header field names against schema position rather than ignore source header. |
| FAILFAST | Fail on parser-detected malformed input. Not a complete quality contract. |

Expected ten numbered records; raw amount remains string so invalid text can be retained for quarantine. Inference result may vary. Spark's CSV parser behaviour can depend on malformed record and column pruning; source width was checked by the tiny file preparer. Never use parser settings alone to validate positive amount or customer reference.

### Cell 7 - Typed Oracle CSV and JSON reference data

~~~python
def read_oracle():
    return (spark.read.schema("order_id long, customer_id long, order_date date, amount decimal(10,2), status string, city string")
            .option("header", True).option("enforceSchema", False).option("mode", "FAILFAST")
            .option("dateFormat", "yyyy-MM-dd").csv(str(M4 / "output/oracle_orders.csv")))

orders = read_oracle()
orders.printSchema()
display(orders.orderBy("order_id"))
customers = (spark.read.schema("customer_id long, city string").option("multiLine", True)
             .option("mode", "FAILFAST").json(str(M4 / "input/customers.json")))
payload = (spark.read.schema("currency string, targets array<struct<city:string,target_inr:string>>")
           .option("multiLine", True).option("mode", "FAILFAST")
           .json(str(M4 / "output/api_targets.json")))
customers.printSchema()
payload.printSchema()
display(customers.orderBy("customer_id"))
display(payload)
target_raw = (payload.select("currency", F.explode("targets").alias("target"))
              .select("currency", F.col("target.city").alias("city"), F.col("target.target_inr").alias("target_raw")))
targets_preview = target_raw.withColumn("target_inr", F.expr("try_cast(target_raw AS DECIMAL(10,2))"))
display(targets_preview.orderBy("city"))
print("Oracle:", orders.count(), "Customers:", customers.count(), "Targets:", targets_preview.count())
~~~

Expected 6 Oracle rows, 4 customers, 1 response row and 3 targets. `decimal(10,2)` represents 10 total digits, two fractional; `dateFormat` defines date parsing; `multiLine=True` loads pretty-printed JSON documents / arrays; `array<struct<...>>` is nested schema; `explode` turns an array into rows; `col("target.city")` reads nested field; `alias` renames expression. SQL `try_cast` returns null on invalid supported casts rather than raising; a cast can round extra fractional digits, so validate format before accepting money. For very large JSON feeds use newline-delimited JSON or a splittable format.

## Lab 4 - Transformations, actions, lazy evaluation and Spark SQL

### Scenario

The retail manager needs completed orders exceeding INR 1000 and a city-level sales report. Use known validated Oracle data to focus on transformations.

### Cell 8 - Transform and inspect the plan

~~~python
completed = (orders.filter(F.col("status") == "COMPLETED")
             .select("order_id", "customer_id", "order_date", "amount", "city")
             .withColumn("order_month", F.date_format("order_date", "yyyy-MM")))
expensive = completed.where(F.col("amount") > 1000).orderBy(F.desc("amount"))
expensive.explain(mode="formatted")
display(expensive)
print("Expensive completed count:", expensive.count())
report = completed.groupBy("city").agg(
    F.count("*").alias("completed_orders"), F.sum("amount").alias("revenue"),
    F.avg("amount").alias("average_order"), F.max("amount").alias("max_order"))
display(report.orderBy("city"))
~~~

Expected order IDs 105, 103, 101, count 3; Delhi 3 completed / 4000, Mumbai 1 / 1500. `filter` / `where` are WHERE; `select` is projection; `withColumn` adds or replaces a column in a new DataFrame; `date_format` produces monthly string; `orderBy` and `desc` sort; `groupBy().agg()` is GROUP BY; F.count("*") counts all rows while count(column) skips nulls; sum, avg, max operate over groups. `explain` displays plan without returning the result dataset; lazy Spark builds transformation plans until an action requests work. Metadata discovery/inference can still occur before actions. Display, show, count, first, collect and write trigger computation. Never use collect on large datasets.

### Cell 9 - Same result using Spark SQL

~~~python
orders.createOrReplaceTempView("orders_m5")
sql_report = spark.sql("""
SELECT city, COUNT(*) AS completed_orders, SUM(amount) AS revenue
FROM orders_m5 WHERE status = 'COMPLETED'
GROUP BY city ORDER BY city
""")
display(sql_report)
oracle_baseline = completed.agg(F.count("*").alias("n"), F.sum("amount").alias("revenue")).first()
print(oracle_baseline)
assert (oracle_baseline["n"], oracle_baseline["revenue"]) == (4, Decimal("5500.00"))
~~~

The temporary view is session-scoped and does not create an Oracle or Unity Catalog table. Spark SQL and DataFrame operations share the structured engine. Challenge: group by status and predict CANCELLED 1 / 600, PENDING 1 / 500, COMPLETED 4 / 5500.

## Lab 5 - Quality validation, deterministic duplicate handling and joins

### Scenario

The same branch data from Module 4 contains invalid amounts, missing values, an unknown customer, unsupported status and duplicate ID. Preserve raw fields, produce explicit rejection reasons and compare with Python output. Do not overwrite previous module files. A left join keeps unknown customer rows for quarantine; inner join would silently lose them.

### Cell 10 - Explore nulls, invalid conversions and duplicates

~~~python
display(raw.select(*[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in raw_fields]))
parsed_preview = raw.withColumn("parsed_amount", F.expr("try_cast(trim(amount) AS DECIMAL(10,2))"))
display(parsed_preview.filter(F.col("parsed_amount").isNull()))
display(raw.groupBy("order_id").count().filter(F.col("count") > 1))
null_example = spark.createDataFrame([(1, None), (2, "Delhi")], "id int, city string")
display(null_example.na.fill({"city": "UNKNOWN"}))
display(null_example.na.drop(subset=["city"]))
~~~

Expected one raw missing amount, two converted null amounts (abc, blank); duplicate 301 count 2. Negative amount can parse but violates the business rule. `isNull/isNotNull` explicitly handle null; `when().otherwise` is CASE WHEN; `trim` removes padding; `na.fill/drop` impute/drop only with approved rule. Blank financial amounts must not silently become zero. An expression comparing null can yield unknown, hence explicit Boolean null handling.

### Cell 11 - Validate customer and source identities; apply rules

~~~python
if customers.filter(F.col("customer_id").isNull() | (F.col("customer_id") <= 0) |
                    F.col("city").isNull() | (F.trim("city") == "")).limit(1).count():
    raise ValueError("Invalid customer reference")
if customers.groupBy("customer_id").count().filter(F.col("count") > 1).limit(1).count():
    raise ValueError("Duplicate customer reference")
if raw.filter(F.col("source_record_no").isNull() | (F.col("source_record_no") <= 0)).limit(1).count():
    raise ValueError("Invalid source identity")
if raw.groupBy("source_record_no").count().filter(F.col("count") > 1).limit(1).count():
    raise ValueError("Duplicate source identity")

parsed = (raw.withColumn("order_key", F.expr("try_cast(trim(order_id) AS BIGINT)"))
          .withColumn("customer_key", F.expr("try_cast(trim(customer_id) AS BIGINT)"))
          .withColumn("amount_value", F.expr("try_cast(trim(amount) AS DECIMAL(10,2))"))
          .withColumn("status_value", F.upper(F.trim("status"))))
lookup = customers.select(F.col("customer_id").alias("customer_key"), F.col("city").alias("lookup_city"))
enriched = parsed.join(lookup, "customer_key", "left")
id_ok = (F.trim("order_id").rlike(r"^[0-9]+$") & F.trim("customer_id").rlike(r"^[0-9]+$") &
         F.col("order_key").isNotNull() & (F.col("order_key") > 0) &
         F.col("customer_key").isNotNull() & (F.col("customer_key") > 0))
amount_ok = (F.trim("amount").rlike(r"^[0-9]+(\.[0-9]{1,2})?$") &
             F.col("amount_value").isNotNull() & (F.col("amount_value") > 0))
status_ok = F.col("status_value").isin("COMPLETED", "PENDING", "CANCELLED")
classified = enriched.withColumn("reason",
    F.when(~F.coalesce(id_ok, F.lit(False)), "INVALID_ID")
     .when(~F.coalesce(amount_ok, F.lit(False)), "INVALID_AMOUNT")
     .when(~F.coalesce(status_ok, F.lit(False)), "INVALID_STATUS")
     .when(F.col("lookup_city").isNull(), "UNKNOWN_CUSTOMER")
     .otherwise(F.lit(None).cast("string")))
display(classified.select("source_record_no", "order_id", "amount", "status", "reason").orderBy("source_record_no"))
~~~

The regex ensures the full ID/currency string complies with the Module 4 plain-number contract before accepting it. `BIGINT` and `DECIMAL(10,2)` match the range rules. `upper(trim())` normalises statuses; `isin` checks allowed values; `join(..., "left")` preserves all facts; `F.coalesce(condition, F.lit(False))` handles null validity expressions; `~`, `&`, `|` combine Column expressions (NOT/AND/OR, not Python and/or). Reference duplicates must fail: joining a nonunique dimension can multiply revenue. At this stage duplicate order IDs have not yet been ranked.

### Cell 12 - Route by first valid source record and reconcile

~~~python
invalid = classified.filter(F.col("reason").isNotNull())
eligible = classified.filter(F.col("reason").isNull())
rank_window = Window.partitionBy("order_key").orderBy("source_record_no")
ranked = eligible.withColumn("duplicate_rank", F.row_number().over(rank_window))
duplicates = ranked.filter(F.col("duplicate_rank") > 1).withColumn("reason", F.lit("DUPLICATE_ORDER_ID"))
reject_cols = ["source_record_no", "order_id", "customer_id", "amount", "status", "reason"]
rejects = invalid.select(*reject_cols).unionByName(duplicates.select(*reject_cols))
clean = ranked.filter(F.col("duplicate_rank") == 1).select(
    "source_record_no", F.col("order_key").alias("order_id"),
    F.col("customer_key").alias("customer_id"), F.col("amount_value").alias("amount"),
    F.col("status_value").alias("status"), F.col("lookup_city").alias("city"))

n_raw, n_clean, n_reject = raw.count(), clean.count(), rejects.count()
total = clean.filter(F.col("status") == "COMPLETED").agg(F.sum("amount").alias("revenue")).first()["revenue"]
if n_raw != n_clean + n_reject or clean.select("order_id").distinct().count() != n_clean:
    raise RuntimeError("Routing or uniqueness reconciliation failed")
display(clean.orderBy("source_record_no"))
display(rejects.orderBy("source_record_no"))
display(rejects.groupBy("reason").count().orderBy("reason"))
print(n_raw, n_clean, n_reject, total)
assert (n_raw, n_clean, n_reject, total) == (10, 4, 6, Decimal("1700.00"))
~~~

| Source record | Order | Expected decision |
|---:|---:|---|
| 1 | 301 | ACCEPT |
| 2 | 302 | ACCEPT |
| 3 | 303 | INVALID_AMOUNT |
| 4 | 304 | UNKNOWN_CUSTOMER |
| 5 | 305 | INVALID_AMOUNT |
| 6 | 301 | DUPLICATE_ORDER_ID |
| 7 | 306 | INVALID_AMOUNT |
| 8 | 307 | INVALID_STATUS |
| 9 | 308 | ACCEPT |
| 10 | 309 | ACCEPT |

`Window.partitionBy().orderBy()` defines deterministic per-key order; `row_number().over` ranks eligible rows, keeping first valid source occurrence; `unionByName` corresponds to UNION ALL with matching column names; distinct checks accepted uniqueness. Arbitrary `dropDuplicates` does not guarantee the correct retained row, nor keep rejects. In real data decide whether first or latest event is the correct winner. Serverless does not support DataFrame cache/persist; these tiny datasets are intentionally recalculated without cache.

### Cell 13 - Verify parity with Module 4 and publish Parquet

~~~python
expected_clean = (spark.read.schema("source_record_no long, order_id long, customer_id long, amount decimal(10,2), status string")
                  .option("header", True).option("enforceSchema", False)
                  .csv(str(M4 / "output/branch_clean.csv")))
expected_reject = (spark.read.schema("source_record_no long, order_id string, customer_id string, amount string, status string, reason string")
                   .option("header", True).option("enforceSchema", False)
                   .csv(str(M4 / "output/branch_rejected.csv")))
clean_fields = ["source_record_no", "order_id", "customer_id", "amount", "status"]
reject_fields = ["source_record_no", "order_id", "reason"]
def assert_same_rows(left, right, fields):
    a, b = left.select(*fields), right.select(*fields)
    if a.exceptAll(b).limit(1).count() or b.exceptAll(a).limit(1).count():
        raise RuntimeError("DataFrame row parity failed")
assert_same_rows(clean, expected_clean, clean_fields)
assert_same_rows(rejects, expected_reject, reject_fields)
clean.write.mode("overwrite").parquet(str(M5_OUTPUT / "branch_clean"))
rejects.write.mode("overwrite").parquet(str(M5_OUTPUT / "branch_rejected"))
print("PASS: Module 4 vs Module 5 exact clean and reject-decision parity")
~~~

`exceptAll` compares row multisets by column position and preserves duplicate multiplicity. We compare typed accepted rows and rejection identities/reasons (raw whitespace handling may differ by CSV reader). `write.mode("overwrite").parquet` writes only the designated Module 5 lab output folders. It does not overwrite Module 4. Parquet stores types; later we read them back. Overwrite is not a transactional publication guarantee.

### Cell 14 - Intentional schema mismatch

~~~python
bad_header_path = M5_INPUT / "wrong_header.csv"
bad_header_path.write_text("order_number,customer_id,amount,status\n301,1,1200,COMPLETED\n", encoding="utf-8")
try:
    wrong = (spark.read.schema("order_id long, customer_id long, amount decimal(10,2), status string")
             .option("header", True).option("enforceSchema", False).option("mode", "FAILFAST")
             .csv(str(bad_header_path)))
    wrong.show()
except Exception as exc:
    print("Expected header conflict:", type(exc).__name__, str(exc)[:500])
else:
    raise AssertionError("Expected header mismatch; inspect parser settings")
~~~

Expected header mismatch (order_number vs order_id). Verify actual error is the header conflict, not a storage/compute outage. In production stop and notify source owner; do not deliberately bypass schema enforcement. Exception caught to continue the notebook.

## Lab 6 - Actual sales versus city planning targets

### Scenario

The report must keep Pune's target despite no completed orders. Aggregate at city grain before joining to avoid multiplying target revenue per transaction; reject unknown source cities. This replicates Module 4 report based on original Oracle snapshot, separate from branch data.

| Join | Rows retained / example |
|---|---|
| inner | Matching facts and references only. |
| left / right | Preserve all left / right records, attach matching values. |
| full_outer | Both datasets, including unmatched keys. |
| left_semi | Left records that have a reference match without right fields. |
| left_anti | Left records without a reference match; quality rule. |

### Cell 15 - Validate source and target contracts

~~~python
invalid_orders = orders.filter(
    F.col("order_id").isNull() | (F.col("order_id") <= 0) |
    F.col("customer_id").isNull() | (F.col("customer_id") <= 0) |
    F.col("order_date").isNull() | F.col("amount").isNull() | (F.col("amount") <= 0) |
    ~F.coalesce(F.col("status").isin("COMPLETED", "PENDING", "CANCELLED"), F.lit(False)) |
    F.col("city").isNull() | (F.trim("city") == ""))
if invalid_orders.limit(1).count() or orders.count() == 0:
    raise ValueError("Invalid Oracle snapshot")
if orders.groupBy("order_id").count().filter(F.col("count") > 1).limit(1).count():
    raise ValueError("Duplicate original order key")
if payload.count() != 1 or payload.filter(F.col("currency") == "INR").count() != 1:
    raise ValueError("Expected one INR planning response")
valid_target = (F.col("city").isNotNull() & (F.trim("city") != "") &
                (F.col("city") == F.trim("city")) & F.trim("target_raw").rlike(r"^[0-9]+(\.[0-9]{1,2})?$") &
                F.col("target_inr").isNotNull() & (F.col("target_inr") > 0))
if targets_preview.count() == 0 or targets_preview.filter(~F.coalesce(valid_target, F.lit(False))).limit(1).count():
    raise ValueError("Invalid target")
if targets_preview.groupBy("city").count().filter(F.col("count") > 1).limit(1).count():
    raise ValueError("Duplicate target city")
targets = targets_preview.select("city", "target_inr")
if orders.select("city").distinct().join(targets, "city", "left_anti").limit(1).count():
    raise ValueError("Unmatched source city")
print("PASS: source and planning target contracts")
~~~

### Cell 16 - Aggregate and join

~~~python
actual = orders.filter(F.col("status") == "COMPLETED").groupBy("city").agg(
    F.count("*").alias("completed_orders"), F.sum("amount").alias("revenue_inr"))
target_report = (targets.join(actual, "city", "left")
                 .withColumn("completed_orders", F.coalesce("completed_orders", F.lit(0).cast("long")))
                 .withColumn("revenue_inr", F.coalesce("revenue_inr", F.lit(0).cast("decimal(20,2)")))
                 .withColumn("variance_inr", F.col("revenue_inr") - F.col("target_inr"))
                 .select("city", "completed_orders", "revenue_inr", "target_inr", "variance_inr"))
display(target_report.orderBy("city"))
totals = target_report.agg(F.sum("completed_orders").alias("n"), F.sum("revenue_inr").alias("rev")).first()
if (orders.count(), totals["n"], totals["rev"], target_report.count()) != (6, 4, Decimal("5500.00"), 3):
    raise RuntimeError("Original Oracle benchmark mismatch")
target_report.write.mode("overwrite").parquet(str(M5_OUTPUT / "city_targets"))
~~~

| City | Completed | Actual INR | Target INR | Variance INR |
|---|---:|---:|---:|---:|
| Delhi | 3 | 4000.00 | 4500.00 | -500.00 |
| Mumbai | 1 | 1500.00 | 1800.00 | -300.00 |
| Pune | 0 | 0.00 | 1000.00 | -1000.00 |

`left_anti` checks missing targets; `groupBy` reduces data to reporting grain; `F.coalesce` substitutes zero only for missing aggregates (not corrupt financial records), using explicit decimal type. `variance_inr` = actual minus target. Challenge: compute target attainment percentage using a defined rounding rule. Original source 5500 is not branch 1700 or combined Module 3 5800.

## Lab 7 - Built-in Spark functions versus UDFs

### Scenario

Classify order tiers: SMALL below 1000, MEDIUM 1000 to below 2000, LARGE from 2000, UNKNOWN for null. Prefer native expressions that the Spark optimiser understands. Python UDFs can express custom logic, but incur serialization/evaluation overhead and may be restricted by compute policy.

### Cell 17 - Native expressions (required)

~~~python
tiers = orders.withColumn("tier_builtin", F.when(F.col("amount").isNull(), "UNKNOWN")
                         .when(F.col("amount") < 1000, "SMALL")
                         .when(F.col("amount") < 2000, "MEDIUM").otherwise("LARGE"))
display(tiers.select("order_id", "amount", "tier_builtin").orderBy("order_id"))
tiers.select("tier_builtin").explain(mode="formatted")
~~~

### Cell 18 - Python scalar UDF (optional, approved supported compute)

~~~python
RUN_PYTHON_UDF = False  # trainer can enable on compatible compute, no new cluster
if RUN_PYTHON_UDF:
    def tier_function(amount):
        if amount is None:
            return "UNKNOWN"
        if amount < Decimal("1000"):
            return "SMALL"
        if amount < Decimal("2000"):
            return "MEDIUM"
        return "LARGE"
    tier_udf = F.udf(tier_function, StringType(), useArrow=False)
    compare = tiers.withColumn("tier_udf", tier_udf("amount"))
    display(compare.select("order_id", "tier_builtin", "tier_udf").orderBy("order_id"))
    assert compare.filter(~F.col("tier_builtin").eqNullSafe(F.col("tier_udf"))).count() == 0
    compare.select("tier_udf").explain(mode="formatted")
else:
    print("Optional Python UDF skipped; native logic complete.")
~~~

Expected SMALL 102,104,106; MEDIUM 101,103; LARGE 105. If enabled, UDF has identical results, usually requires a Python evaluation node in plan. `F.udf` wraps Python function with declared output type; `useArrow=False` keeps standard row UDF; `eqNullSafe` handles null equality. On current serverless PySpark UDFs are isolated and policy-dependent. If unsupported, keep native exercise; do not provision compute just for this demo. Avoid using UDFs for API calls or writes because tasks may retry. Six rows illustrate semantics, not performance.

## Lab 8 - Partitions, shuffle, skew and performance

### Scenario

The retailer processes thousands of records per batch. We generate 12,000 rows using Spark instead of loading a large driver-side Python list. This is small enough to demonstrate execution plans without benchmarking or spending unnecessarily.

~~~text
Narrow operation:                    Wide operation:
P1 -> filter -> P1                  P1 ----+----> Delhi group
P2 -> filter -> P2                  P2 ----+----> Mumbai group
P3 -> filter -> P3                  P3 ----+----> Pune group
No required redistribution                 Shuffle (Exchange)
~~~

Narrow operations typically execute on each partition; wide operations regroup data across partitions and may involve network/disk I/O. On serverless the backend manages resources, so use `explain` and query profile rather than SparkContext or `.rdd.getNumPartitions()`. Serverless does not expose the classic Spark UI or cache APIs.

### Cell 19 - Observe repartitioning and shuffle plans

~~~python
sales = (spark.range(0, 12000, numPartitions=2)
         .withColumn("city", F.when(F.col("id") % 3 == 0, "Delhi")
                     .when(F.col("id") % 3 == 1, "Mumbai").otherwise("Pune"))
         .withColumn("amount", F.lit(100)))
narrow = sales.filter(F.col("amount") > 50).select("id", "city")
narrow.explain(mode="formatted")
distributed = sales.repartition(4, "city")
distributed.explain(mode="formatted")
display(distributed.withColumn("partition_id", F.spark_partition_id()).groupBy("partition_id").count())
reduced = distributed.coalesce(2)
reduced.explain(mode="formatted")
wide = sales.groupBy("city").agg(F.count("*").alias("orders"), F.sum("amount").alias("revenue"))
wide.explain(mode="formatted")
display(wide.orderBy("city"))
~~~

Expected 4000 records and revenue 400000 per city. Partition distribution and physical operator names depend on runtime/AQE, not fixed partition numbers. `spark.range(..., numPartitions=2)` requests partitioned generation; `%` assigns city labels; `repartition(4,"city")` requests hash shuffle, `coalesce(2)` asks for fewer partitions; `spark_partition_id` captures a diagnostic partition identifier, not a stable business key. `Exchange` may appear for shuffle/broadcast; managed Photon plans and adaptive optimisation can use different operator names. Do not change restricted Spark config settings in serverless.

### Cell 20 - Data skew and small lookup joins

~~~python
skewed = (sales.withColumn("city", F.when(F.col("id") < 11400, "Delhi").otherwise("Mumbai"))
          .repartition(4, "city"))
display(skewed.groupBy("city").count())
display(skewed.withColumn("partition_id", F.spark_partition_id()).groupBy("partition_id").count())
facts = (spark.range(0, 12000, numPartitions=2)
         .withColumn("customer_id", (F.col("id") % 4 + 1).cast("long"))
         .withColumn("amount", F.lit(100)))
regular = facts.join(customers, "customer_id", "inner")
broadcast_lookup = facts.join(F.broadcast(customers), "customer_id", "inner")
regular.explain(mode="formatted")
broadcast_lookup.explain(mode="formatted")
print("Join counts:", regular.count(), broadcast_lookup.count())
display(broadcast_lookup.groupBy("city").agg(F.sum("amount").alias("revenue")).orderBy("city"))
~~~

Expected skew Delhi 11400, Mumbai 600; both join results count 12000; Delhi total 600000, Mumbai and Pune each 300000. An optimizer may already choose broadcast for the regular join, so do not expect distinct plans. `F.broadcast` is a join strategy hint for a genuinely small DataFrame, not a SparkContext broadcast variable. It can avoid a shuffle on both sides, but broadcasting large dimensions can exhaust memory. `repartition` doesn't fix severe key skew by itself. AQE may use runtime statistics to coalesce partitions and adjust join strategies.

### Caching (conceptual; no cache/persist calls on serverless)

On compatible classic compute, `df.cache()` marks a reusable dataset, an action materialises it, and `df.unpersist()` releases it. Cache is useful only if reused and consumes resources. Serverless does not support these DataFrame cache/persist API calls; prefer managed optimisation, query profile and durable table/file materialisation when appropriate. Here the small demo is not cached. Avoid unnecessary actions, huge collect, one-partition processing, and high-cardinality storage partition keys. Inspect the query profile on serverless or Spark UI on supported classic compute to identify shuffle/spill/skew; do not assume an exact number of executors or task timings.

## Lab 9 - Read, write and inspect Parquet

### Scenario

CSV is a row-oriented text format. Parquet stores column chunks and schema metadata, enabling typed reads, compression and column pruning. We will read the curated branch and target datasets, partition by low-cardinality status, and compare round-trip data before producing a tiny report. Parquet alone does not supply table transaction history; Delta Lake revisit in Module 6 adds this.

### Cell 21 - Read back and partition output

~~~python
clean_read = spark.read.parquet(str(M5_OUTPUT / "branch_clean"))
rejects_read = spark.read.parquet(str(M5_OUTPUT / "branch_rejected"))
targets_read = spark.read.parquet(str(M5_OUTPUT / "city_targets"))
clean_read.printSchema()
display(clean_read.orderBy("source_record_no"))
display(targets_read.orderBy("city"))
assert clean_read.count() == 4 and rejects_read.count() == 6
assert {r["source_record_no"] for r in clean_read.select("source_record_no").collect()} == {1,2,9,10}
assert {r["source_record_no"] for r in rejects_read.select("source_record_no").collect()} == {3,4,5,6,7,8}

(clean_read.write.mode("overwrite").partitionBy("status").option("compression", "snappy")
 .parquet(str(M5_OUTPUT / "branch_partitioned")))
roundtrip = spark.read.parquet(str(M5_OUTPUT / "branch_partitioned"))
all_clean_fields = ["source_record_no", "order_id", "customer_id", "amount", "status", "city"]
assert_same_rows(clean_read, roundtrip, all_clean_fields)
roundtrip.printSchema()
display(roundtrip.filter(F.col("status") == "COMPLETED"))
roundtrip.filter(F.col("status") == "COMPLETED").explain(mode="formatted")
~~~

Expected 4 clean and 6 reject, exact round-trip parity. `read.parquet` reads files and stored schema; `partitionBy` on writer creates storage folders by status, different from repartition in execution and Window.partitionBy ranking. Partition pruning may avoid irrelevant subfolders; inspect plan. `snappy` chooses general-purpose compression. `collect` is used only for four/six known IDs. Use filtering and aggregate checks for large data instead.

### Cell 22 - Produce and inspect the branch city report

~~~python
branch_report = roundtrip.filter(F.col("status") == "COMPLETED").groupBy("city").agg(
    F.count("*").alias("completed_orders"), F.sum("amount").alias("revenue_inr"))
display(branch_report.orderBy("city"))
assert branch_report.agg(F.sum("revenue_inr").alias("total")).first()["total"] == Decimal("1700.00")
branch_report.write.mode("overwrite").parquet(str(M5_OUTPUT / "branch_city_sales"))
(branch_report.orderBy("city").coalesce(1).write.mode("overwrite").option("header", True)
 .csv(str(M5_OUTPUT / "branch_city_sales_csv")))
print("Partitions:", sorted(p.name for p in (M5_OUTPUT / "branch_partitioned").iterdir() if p.is_dir()))
for p in sorted((M5_OUTPUT / "branch_city_sales_csv").glob("part-*.csv")):
    print(p.name, "\n", p.read_text(encoding="utf-8"))
~~~

Expected Delhi 1 / 1200.00, Mumbai 1 / 500.00, total 1700.00. Status subdirectories are status=COMPLETED, status=PENDING and status=CANCELLED. Spark output is a directory containing part files, not one fixed filename; for a tiny human-readable CSV only, `coalesce(1)` requests one output partition. Avoid it for large data. Catalog Explorer can inspect directories. Parquet files are binary, so read with Spark instead of printing raw bytes. Storage partitioning on high-cardinality keys like unique order ID can create excessive small files; use workload-appropriate partitioning and table-managed layout. A filesystem _SUCCESS marker alone does not prove data quality. Plain Parquet overwrites aren't ACID transactions; use Delta for reliable table updates in the advanced Module 6 exercises.

## 2. Troubleshooting

| Symptom | Resolution |
|---|---|
| No Spark session / attach failure | Verify existing approved compute and workspace access; no manual Spark installation. |
| RDD / SparkContext / cache unsupported | Leave optional classic-only demonstrations disabled; use DataFrames and query profile. |
| Module 4 input absent | Run Module 4 first and use identical ROOT. |
| Permission denied | Check catalog/schema/volume privileges and assigned participant folder. |
| Wrong header error | Intentional mismatch cell should fail; otherwise inspect source file and contract. |
| Null amount after try_cast | Inspect raw data and route invalid record, never blindly replace money with zero. |
| Extra joined rows | Verify lookup key uniqueness and grain. |
| Different duplicate survival | Verify source_record_no and window ordering. |
| UDF blocked | Keep native required solution; no new compute just for optional demonstration. |
| Plan / partition IDs differ | AQE, hashing, managed runtime and Photon can alter plans; verify results. |
| Parquet missing | Successfully execute Labs 5 and 6 before Lab 9. |
| Compute quota / credits exhausted | Do not upgrade automatically; use organiser-approved workspace or reschedule. |

## 3. Final verification and compute lifecycle

| Checkpoint | Expected |
|---|---|
| Spark session | Databricks-managed `spark` available; count 5 |
| Source files | Branch 10, Oracle 6, customer 4, targets 3 |
| RDD/DataFrame | Native DataFrame totals Delhi 4000, Mumbai 1500; RDD optional |
| Branch validation | 4 accepted / 6 rejected; exact Module 4 row and decision parity |
| Branch completed revenue | 1700.00 |
| Original Oracle actual vs target | 4 completed, 5500.00; three city rows |
| Schema mismatch | Expected caught error |
| UDF | Native tiers correct; optional UDF parity |
| Performance | 12000 balanced rows; 12000 matching join results |
| Parquet round-trip | Exact clean rows; same revenue and partition storage |

Keep Module 4 input/output and Module 5 Parquet in the assigned volume for later modules. Notebook variables/temp views disappear on session restart, durable volume files persist. If pausing, detach/terminate classic compute or end serverless work as appropriate. Do not call spark.stop() or delete participant storage. Azure VM/Oracle not needed for this module; stop/deallocate it if not using it for other activities. Review trial credits and avoid running unnecessary resources. Next revisit Module 6 Delta tables, ACID/history and medallion architecture with these curated outputs, then continue to data modelling and orchestration.

References: [Azure Databricks Spark](https://learn.microsoft.com/azure/databricks/spark/), [Databricks serverless limitations](https://learn.microsoft.com/azure/databricks/compute/serverless/limitations), [Python UDFs](https://learn.microsoft.com/azure/databricks/udf/python), [Unity Catalog volume files](https://learn.microsoft.com/azure/databricks/volumes/volume-files), [try_cast](https://learn.microsoft.com/azure/databricks/sql/language-manual/functions/try_cast), [Spark programming guide](https://spark.apache.org/docs/latest/rdd-programming-guide.html), [PySpark DataFrame API](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/dataframe.html), [Spark CSV](https://spark.apache.org/docs/latest/sql-data-sources-csv.html), [Spark Parquet](https://spark.apache.org/docs/latest/sql-data-sources-parquet.html), [Spark SQL performance](https://spark.apache.org/docs/latest/sql-performance-tuning.html), [Azure Databricks trial](https://learn.microsoft.com/azure/databricks/getting-started/free-trial).
