# PySpark: Complete Learning and Reference Guide

**ETL and Modern Data Engineering | Beginner to advanced reference library**  
**Audience:** Python developers and analysts familiar with Pandas, NumPy, scikit-learn and Matplotlib.  
**Edition:** December 2026 | Azure Databricks and Apache Spark.

## How to use this library

Read Chapters 1–12 in order on your first pass. Afterwards, use the index to jump to relevant recipes. Core examples use a standalone synthetic retail dataset; they do not alter Module 4–6 lab files. The optional storage, ML and streaming examples require additional permissions or environment support. Run Python code blocks in separate notebook cells in order.

| Chapter | Topics |
|---|---|
| 1 | Why Spark, architecture, Pandas vs Spark |
| 2 | SparkSession, Spark Connect, first notebook |
| 3 | DataFrames, schemas, data types and columns |
| 4 | Transformations, actions, built-in functions |
| 5 | Data cleaning, casting, nulls and validation |
| 6 | Aggregations, grouping, distinct, pivot |
| 7 | Joins, unions and data grain |
| 8 | Window functions, deduplication and ranking |
| 9 | Nested JSON, arrays, structs and maps |
| 10 | DataFrame API vs Spark SQL |
| 11 | Read/write files, Unity Catalog and managed Delta tables |
| 12 | End-to-end retail pipeline and tests |
| 13 | Optimization, execution plans, partitions, shuffle, AQE |
| 14 | Incremental processing and Delta MERGE |
| 15 | Structured Streaming |
| 16 | Pandas, visualization, ML |
| 17 | Production engineering, troubleshooting and cheat sheet |
| 18 | Practice and reference links |

---

# 1. Why do we need Apache Spark?

Imagine a retailer with 30 stores. Initially a daily CSV contains 500 rows, and Pandas handles it comfortably on a laptop. Years later, 2,000 stores generate hundreds of millions of order lines, payment events, inventory updates and customer interactions. The organization needs a scalable, repeatable way to reconcile data without exhausting the memory of one machine.

**Apache Spark** is a distributed data processing engine. **PySpark** is its Python API. You describe operations in Python, while Spark schedules computation across available processing resources. A distributed engine can split a large task across machines as well as CPU cores.

Spark is not a database or a cloud storage service. It reads data from databases, cloud object storage and tables, processes it, and writes results. On Azure Databricks, Spark is managed alongside Delta Lake, Unity Catalog and orchestration tools.

| Tool | Responsibility | Best use |
|---|---|---|
| Pandas | In-memory DataFrame analytics | Small and medium local data, exploration |
| NumPy | Vectorized arrays and numerical computation | Local mathematics and simulations |
| PySpark | Distributed processing and transformation | Large joins, ETL, lakehouse workloads |
| scikit-learn | Local machine learning | Data and models that fit on a machine |
| Spark MLlib | Distributed feature engineering and supported ML algorithms | Large-scale ML workloads |
| Matplotlib | Local visualization | Plot small or aggregated results |
| DuckDB / Polars | Efficient single-node analytics | Data manageable on one machine |
| SQL warehouse | Governed analytical queries | Interactive BI and SQL workloads |

Spark has scheduling, serialization, networking and infrastructure overhead. It is not automatically faster for a 1,000-row file. Choose it when workload scale, platform integration, collaboration or data pipeline reliability justify it.

## 1.1 Real-world use cases

- Retail: consolidate store feeds and calculate revenue, detect duplicates and reconcile refunds.
- Banking: match transaction and settlement records with appropriate privacy controls.
- Logistics: enrich package events with delivery and warehouse details.
- Telecom: process large network event datasets.
- E-commerce: generate features for recommendation and fraud-detection systems.

## 1.2 Spark architecture

```text
Python notebook or application
       |  DataFrame expressions / SQL
       v
SparkSession or Spark Connect client
       |
       v
Driver / remote Spark server
  analyzes, optimizes and coordinates execution
       |
       v
Managed compute / cluster manager
   Executor A     Executor B     Executor C
   partitions     partitions     partitions
          \            |           /
         Cloud storage / source / target data
```

| Term | Explanation |
|---|---|
| Application | Spark workload with a driver and its execution resources |
| Driver | Plans, coordinates execution and receives small results |
| Executor | Runs tasks and stores intermediate data where applicable |
| Partition | Logical chunk of distributed data; not necessarily a file |
| Job | Work submitted to obtain a result; an action may cause multiple jobs |
| Stage | Group of tasks separated by dependencies such as shuffle |
| Task | A unit of computation over a partition in a stage |
| Cluster manager | Allocates execution resources; Databricks manages this abstraction |

For revenue by city, Spark scans different partitions, often performs partial aggregation locally, redistributes partial results by city and combines them. This redistribution is called **shuffle**; it can involve memory, networking and disk.

## 1.3 RDD, DataFrame, Dataset and Spark SQL

- RDD (Resilient Distributed Dataset): lower-level immutable distributed collection, with lineage for recovery. Learn the concept, but prefer DataFrames for structured ETL.
- DataFrame: distributed table-like object with named, typed columns that Spark can optimize.
- Dataset: typed structured-data interface available on the JVM in Scala/Java; Python primarily uses DataFrames.
- Spark SQL: declarative SQL interface to the same underlying structured engine.

Databricks serverless uses Spark Connect and does not support SparkContext/RDD APIs or user-controlled DataFrame caching. The core guide avoids these features.

# 2. Getting started

## 2.1 Azure Databricks

Use the workspace and approved compute from Module 6A. Create a Python notebook named PySpark_Reference_Practice. Attach approved serverless or compatible classic compute. Databricks supplies the SparkSession; do not install PySpark, Java or start a local cluster inside the notebook.

**Core cell 1 — inspect the runtime**

```python
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window
from decimal import Decimal

print("Spark version:", spark.version)
spark.range(1, 6).show()
```

- F is the conventional alias for the built-in functions, e.g. F.sum and F.col.
- T exposes schema types such as T.StringType and T.DecimalType.
- Window describes ordered groups for analytic calculations.
- Decimal is exact Python decimal arithmetic, appropriate for currency values.
- spark is the platform-provided SparkSession, the entry point for DataFrame and SQL APIs.
- range creates a distributed range excluding the end value; show executes and displays a small result.

Expected result: IDs 1 through 5. Do not call spark.stop() on the managed notebook session.

## 2.2 Local Apache Spark (optional)

Use the official installation guide for the chosen release. Create an isolated Python environment and install the matching PySpark release with a supported Python and Java version for classic Spark. Spark Connect clients instead connect to a compatible remote Spark service. Do not assume arbitrary newest Java/Python versions are compatible.

```python
# OPTIONAL: on a separate local classic Spark installation, NOT Databricks.
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ReferencePractice")
    .master("local[2]")
    .getOrCreate()
)
```

local[2] uses two local execution threads; it is not a multi-machine cluster. Keep the imports from Core cell 1. Stop only a local session you own when finished. On Spark Connect, a Python client sends logical plans to a remote execution service; name resolution can occur later than in classic Spark. Prefer public APIs, not private JVM attributes.

# 3. DataFrames, data types and schema

## 3.1 Running example: retail orders

We simulate ten incoming rows, including one correction, three invalid amounts and an unmatched customer.

**Core cell 2 — create the raw and lookup DataFrames**

```python
raw_rows = [
    (1, "101", "C01", "1200.00", " completed ", "2026-12-01"),
    (2, "102", "C02", "850.00", "COMPLETED", "2026-12-01"),
    (3, "103", "C03", "600.00", "CANCELLED", "2026-12-01"),
    (4, "104", "C04", "1500.00", "COMPLETED", "2026-12-02"),
    (5, "105", "C01", "300.00", "COMPLETED", "2026-12-02"),
    (6, "106", "C99", "500.00", "COMPLETED", "2026-12-02"),
    (7, "101", "C01", "1250.00", "COMPLETED", "2026-12-01"),
    (8, "107", "C02", "abc", "COMPLETED", "2026-12-02"),
    (9, "108", "C03", "-50.00", "COMPLETED", "2026-12-02"),
    (10, "109", "C04", None, "COMPLETED", "2026-12-02"),
]
raw_schema = T.StructType([
    T.StructField("source_seq", T.LongType(), False),
    T.StructField("order_id_raw", T.StringType(), True),
    T.StructField("customer_id", T.StringType(), True),
    T.StructField("amount_raw", T.StringType(), True),
    T.StructField("status_raw", T.StringType(), True),
    T.StructField("order_date_raw", T.StringType(), True),
])
raw = spark.createDataFrame(raw_rows, schema=raw_schema)
customers = spark.createDataFrame(
    [
        ("C01", "Delhi", "Retail"),
        ("C02", "Mumbai", "Retail"),
        ("C03", "Delhi", "Corporate"),
        ("C04", "Pune", "Retail"),
    ],
    "customer_id string, city string, segment string"
)
raw.printSchema()
raw.orderBy("source_seq").show(truncate=False)
customers.show()
```

### Explanation

1. A list of tuples holds our tiny fixture. Never pull millions of records into a Python list to create a distributed DataFrame.
2. StructType describes the complete schema, and each StructField names a column, its type and nullability.
3. False for source_seq specifies a non-null contract for in-memory data; the source sequence will tell us which duplicate is newer.
4. Invalid source text can be preserved when amount_raw and date_raw are strings. Convert later and quarantine failures.
5. createDataFrame accepts the data and schema. The customers schema uses a compact SQL DDL-style string alternative.
6. printSchema shows field types; orderBy explicitly requests ordering because Spark DataFrames have no guaranteed physical row order.
7. show(truncate=False) displays values without truncating text.

## 3.2 Spark data types

| Type | Example / use |
|---|---|
| StringType | "C01"; preserve leading-zero identifiers |
| IntegerType / LongType | 101; 32/64-bit integer |
| DoubleType | 0.987; approximate floating-point calculations |
| DecimalType(12,2) | 1250.00; exact fixed precision and scale for financial data |
| BooleanType | true/false |
| DateType | 2026-12-01 |
| TimestampType | 2026-12-01 09:30:00; consider session timezone |
| ArrayType(StringType()) | List of tags |
| StructType | Nested fields such as address.city |
| MapType | Key-value attributes |
| BinaryType | Raw bytes |

Decimal precision is the total number of digits; scale is the number of fractional digits. Decimal(12,2) can store ten whole digits and two fractional digits. Aggregate decimal types may widen. Null represents missing or unknown, separate from floating NaN and empty strings. A schema is not a complete business-quality contract.

## 3.3 Column expressions

```python
selected = raw.select(
    F.col("order_id_raw").alias("order_id"),
    F.upper(F.trim(F.col("status_raw"))).alias("status"),
    F.lit("branch_csv").alias("source_system")
)
selected.show(3, truncate=False)
```

F.col creates a symbolic Column reference, not a local array. F.trim removes surrounding spaces; F.upper normalizes case; F.lit creates a constant for every row; alias supplies an output name. select creates a projection of expressions. Unlike Pandas, these operations represent work that Spark will execute.

Use & (AND), | (OR), ~ (NOT) with parentheses on Column expressions rather than native Python and/or/not or an if statement testing a Column.

# 4. Fundamental operations

## 4.1 Lazy transformations vs actions

```python
plan = raw.select("source_seq", "order_id_raw", "status_raw")
plan = plan.filter(F.col("source_seq") <= 3)
plan.explain()
plan.show()
```

select and filter generally build a plan. explain displays the plan; show requests rows and triggers work. Spark DataFrames are immutable: assignment to plan returns a new logical result instead of modifying raw.

| Transformations (build result plan) | Actions (request execution/result) |
|---|---|
| select, filter, withColumn, drop | show, count, first |
| groupBy().agg(), join, unionByName | collect, take, toPandas |
| orderBy, distinct, repartition | write.save, saveAsTable |
| explode, window calculations | Databricks display requests results |

Metadata and schema inference may access sources before an action; lazy evaluation is not a guarantee that every planning API is free.

## 4.2 Pandas-to-PySpark cookbook

| Pandas | PySpark |
|---|---|
| df[["id","amount"]] | df.select("id","amount") |
| df[df.amount > 100] | df.filter(F.col("amount") > 100) |
| df.assign(total=df.qty*df.price) | df.withColumn("total", F.col("qty") * F.col("price")) |
| df.rename(columns={"a":"b"}) | df.withColumnRenamed("a","b") |
| df.drop(columns=["x"]) | df.drop("x") |
| df.dropna(subset=["x"]) | df.na.drop(subset=["x"]) |
| df.fillna({"x":0}) | df.na.fill({"x":0}) |
| df.groupby("city").amount.sum() | df.groupBy("city").agg(F.sum("amount")) |
| pd.merge(a,b,on="id") | a.join(b,"id","inner") |
| pd.concat([a,b]) | a.unionByName(b) |
| df.sort_values("amount") | df.orderBy(F.col("amount").desc()) |
| df.head(5) | df.show(5) or df.take(5) |
| df.shape[0] | df.count() (distributed work) |

Standard Spark DataFrames do not offer Pandas row indexing. Pandas API on Spark looks familiar, but the operations still have distributed execution characteristics.

## 4.3 Filter, add, rename and sort

```python
practice = (
    raw
    .filter((F.col("source_seq") >= 2) & (F.col("source_seq") <= 5))
    .withColumn("normalized_status", F.upper(F.trim("status_raw")))
    .withColumn("is_completed", F.col("normalized_status") == "COMPLETED")
    .select("source_seq", "order_id_raw", "normalized_status", "is_completed")
    .orderBy(F.col("source_seq").desc())
)
practice.show()
```

filter retains sequence 2–5. withColumn adds or replaces a field using an expression evaluated across rows. Equality returns a Boolean Column. select projects required fields, orderBy requests descending global sorting. Expected sequence 5,4,3,2; sequence 3 has is_completed=false. Avoid global sort unless order is actually needed.

## 4.4 Built-in functions reference

| Function | Purpose |
|---|---|
| F.trim, F.lower, F.upper | Normalize strings |
| F.regexp_replace("phone","[^0-9]","") | Remove characters matching regex |
| F.substring("code",1,3) | Extract characters; position is 1-based |
| F.concat_ws("-","city","code") | Concatenate with separator |
| F.length("name") | String length |
| F.round("amount",2) | Round numeric expression |
| F.abs("change") | Absolute magnitude |
| F.when(condition,value).otherwise(other) | Conditional expression |
| F.coalesce("preferred","fallback") | First non-null value |
| F.current_timestamp() | Query evaluation timestamp |
| F.date_add("order_date",7) | Add seven days |
| F.datediff("delivered","ordered") | Calendar day difference |
| F.year("date"), F.month("date") | Calendar components |
| F.to_date("text","yyyy-MM-dd") | Parse known date format; malformed text may error under ANSI |
| F.expr("quantity * price") | SQL string as Column expression |

Prefer these built-ins over Python UDFs, since they are visible to the optimizer.

# 5. Cleaning, conversion and data quality

**Core cell 3 — validate each record**

```python
typed = (
    raw
    .withColumn("order_id", F.expr("try_cast(order_id_raw AS BIGINT)"))
    .withColumn("customer_id", F.upper(F.trim("customer_id")))
    .withColumn("amount", F.expr("try_cast(amount_raw AS DECIMAL(12,2))"))
    .withColumn("order_date", F.expr("try_cast(order_date_raw AS DATE)"))
    .withColumn("status", F.upper(F.trim("status_raw")))
)
classified = typed.withColumn(
    "reject_reason",
    F.when(F.col("order_id").isNull(), F.lit("INVALID_ID"))
     .when(F.col("customer_id").isNull() | (F.col("customer_id") == ""),
           F.lit("MISSING_CUSTOMER"))
     .when(F.col("amount").isNull(), F.lit("INVALID_OR_MISSING_AMOUNT"))
     .when(F.col("amount") <= 0, F.lit("NON_POSITIVE_AMOUNT"))
     .when(F.col("order_date").isNull(), F.lit("INVALID_DATE"))
     .when(F.col("status").isNull() |
           ~F.col("status").isin("COMPLETED", "CANCELLED"),
           F.lit("INVALID_STATUS"))
     .otherwise(F.lit(None).cast("string"))
)
valid = classified.filter(F.col("reject_reason").isNull())
invalid = classified.filter(F.col("reject_reason").isNotNull())
invalid.select("source_seq", "amount_raw", "reject_reason").orderBy("source_seq").show()
print("Valid:", valid.count(), "Invalid:", invalid.count())
```

- try_cast attempts conversion and returns null on malformed values such as abc instead of crashing. Databricks supports this SQL expression. Upstream PySpark 4.0+ also exposes Column.try_cast; the SQL expression works without relying on that Python method.
- trim/upper standardize IDs and statuses. Decimal handles currency with a declared scale.
- isNull/isNotNull test nulls correctly; ordinary SQL equality with null produces unknown.
- when clauses evaluate the first matching condition. We retain a single reject reason; a production pipeline could collect all failures.
- isin tests allowed categories; ~ negates the condition.
- otherwise supplies a typed null reason for valid rows.
- Two filters split accepted and quarantined records rather than discarding invalid data silently.

Expected: order 107 (abc), 108 (negative), 109 (missing) are rejected. 7 accepted source records and 3 invalid. Unknown customer C99 is checked later. Negative amounts may be legitimate refunds in other business contexts; this fixture excludes them.

## 5.1 Null profiling and missing values

```python
raw.select(
    *[
        F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in raw.columns
    ]
).show()
```

The list comprehension creates one aggregate expression per column, * unpacks the list, and sum counts 1 for each null. Expected amount_raw=1, all other columns=0. On an empty dataset sums can be null.

- df.na.drop(subset=["required"]) removes rows with missing required values.
- df.na.fill({"city":"UNKNOWN"}) fills with an explicitly meaningful default.
- F.coalesce("actual","estimate") returns the first non-null expression.
- F.isnan("measurement") detects floating NaN, not null.
- F.col("a").eqNullSafe(F.col("b")) expresses null-safe equality.

Never replace missing financial amounts with zero unless zero is the defined business meaning.

# 6. Grouping and aggregation

**Core cell 4 — aggregate valid source records, before deduplication**

```python
status_summary = (
    valid.groupBy("status")
    .agg(
        F.count("*").alias("record_count"),
        F.sum("amount").alias("amount_total"),
        F.avg("amount").alias("average_amount"),
        F.min("amount").alias("minimum"),
        F.max("amount").alias("maximum")
    )
    .orderBy("status")
)
status_summary.show()
```

groupBy defines groups, and agg applies aggregate functions over each group. count("*") counts all rows; count("amount") excludes null values. sum, avg, min and max ignore null inputs; an all-null group can return null. orderBy sorts the small output.

Expected CANCELLED: 1 row, 600.00; COMPLETED: 6 rows, 5600.00. This is not final revenue: it includes the old correction and the unmatched order. Business grain and validation matter.

```python
valid.select("status").distinct().show()
valid.agg(F.countDistinct("order_id").alias("distinct_orders")).show()

valid.groupBy("customer_id").pivot(
    "status", ["COMPLETED", "CANCELLED"]
).agg(F.sum("amount")).show()
```

distinct removes duplicate projected rows; countDistinct counts unique non-null values. Pivot spreads category values into columns. Explicit categories stabilize the schema and avoid discovering every possible category. Missing combinations may produce null. Expect six distinct order IDs before deduplication.

| Other aggregation functions | Purpose |
|---|---|
| F.approx_count_distinct("id") | Approximate cardinality for large datasets |
| F.stddev("amount") | Sample standard deviation |
| F.percentile_approx("amount", 0.5) | Approximate median |
| F.collect_set("status") | Unique values per group; beware large collections |
| F.collect_list("status") | List including duplicates; order not guaranteed after shuffle |

# 7. Joins, unions and data grain

Before joining, define the **grain**: one row per what? The customer dimension should contain one current record per customer_id. Multiple matches for a key may multiply fact rows, inflating revenue.

**Core cell 5 — verify customer uniqueness and demonstrate join types**

```python
duplicate_customer_keys = (
    customers.groupBy("customer_id").count()
    .filter(F.col("count") > 1)
)
assert duplicate_customer_keys.count() == 0

valid.join(customers, on="customer_id", how="inner").show(5)
valid.join(customers, on="customer_id", how="left").show(7)
unmatched_before_dedup = valid.join(customers, "customer_id", "left_anti")
unmatched_before_dedup.select("order_id", "customer_id").show()
```

The groupBy count detects duplicate lookup keys, and assert stops the lesson if unexpected duplicates exist. With a same-named join key, Spark produces one shared key column. inner keeps matched rows, left preserves unmatched on the left with missing right fields, and left_anti returns only unmatched left records. Expected orphan: 106, C99.

| Join | When to use |
|---|---|
| inner | Keep orders with known customer |
| left | Keep all orders; lookup columns null on missing matches |
| right | Preserve all rows from right |
| full / full_outer | Compare two lists, retain unmatched on both sides |
| left_semi | Only left rows with a matching key; no right fields |
| left_anti | Missing lookup keys or unmatched source records |
| cross | Cartesian product, only for deliberately bounded data |

### Aliases and explicit join conditions

```python
o = valid.alias("o")
c = customers.alias("c")
enriched_demo = o.join(
    c, F.col("o.customer_id") == F.col("c.customer_id"), "left"
).select("o.order_id", "o.amount", "c.city")
enriched_demo.show()
```

Aliases resolve ambiguity when both inputs contain columns with the same name. The equality expression is explicit, even when keys have different names. Select only the fields needed. Ordinary equality does not match null to null.

## 7.1 Union and schema alignment

```python
feed_a = spark.createDataFrame([(201, "Delhi")], "id int, city string")
feed_b = spark.createDataFrame([("Mumbai", 202)], "city string, id int")
combined = feed_a.unionByName(feed_b)
combined.orderBy("id").show()
```

unionByName matches columns by name and retains all records, including duplicates. Plain union matches by position; compatible types may silently result in incorrect alignment. allowMissingColumns=True can populate absent fields with null. Use it only with a documented schema evolution policy. Expected 201/Delhi and 202/Mumbai.

# 8. Windows and deterministic deduplication

GROUP BY reduces multiple rows to one per grouping key. A window calculation computes over a group while retaining individual rows. Here the second order 101 is a correction.

**Core cell 6 — choose the newest valid record per order**

```python
latest_window = Window.partitionBy("order_id").orderBy(
    F.col("source_seq").desc()
)
ranked = valid.withColumn(
    "row_number", F.row_number().over(latest_window)
)
latest = ranked.filter(F.col("row_number") == 1).drop("row_number")
superseded = ranked.filter(F.col("row_number") > 1)

latest.select("order_id", "source_seq", "amount").orderBy("order_id").show()
superseded.select("order_id", "source_seq", "amount").show()
print("Latest:", latest.count())
```

Window.partitionBy defines a logical group per order, not physical file partitions. orderBy ranks newest source sequences first. row_number numbers rows within the group; keep 1 and audit older records. Expected 6 unique orders; order 101 is 1250.00 with sequence 7. Superseded record 1 has 1200.00. In production use a trustworthy source sequence or timestamp and a stable tie-breaker. dropDuplicates(["order_id"]) does not specify which duplicate survives.

## 8.1 Enrich, calculate running totals and ranking

**Core cell 7 — create Silver and completed orders**

```python
orphans = latest.join(customers, "customer_id", "left_anti")
silver = (
    latest.join(customers, "customer_id", "inner")
    .select("order_id", "source_seq", "customer_id", "city", "segment",
            "order_date", "status", "amount")
)
completed = silver.filter(F.col("status") == "COMPLETED")

running_window = (
    Window.partitionBy("city")
    .orderBy("order_date", "order_id")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)
previous_window = Window.partitionBy("city").orderBy("order_date", "order_id")
value_window = Window.partitionBy("city").orderBy(F.col("amount").desc())

completed.withColumn(
    "running_revenue", F.sum("amount").over(running_window)
).withColumn(
    "previous_amount", F.lag("amount", 1).over(previous_window)
).withColumn(
    "amount_rank", F.dense_rank().over(value_window)
).orderBy("city", "order_date", "order_id").show()
```

The anti join keeps order 106 for follow-up. The inner join yields five matched unique business orders, including one cancellation. Filter produces four completed orders. The running window includes rows from the beginning of each city up to the current row, using date and ID for stable order. lag retrieves the previous value (null first); dense_rank assigns equal amounts equal ranks without gaps. Expected Delhi running totals 1250, then 1550.

| Window function | Behavior |
|---|---|
| row_number | 1,2,3; requires complete ordering for deterministic ties |
| rank | 1,1,3 for tied first values |
| dense_rank | 1,1,2 for tied first values |
| lag / lead | Previous / next value |
| sum / avg over | Running or rolling aggregate |
| first_value / last_value | First / last value within specified frame |

For a three-record moving average, use rowsBetween(-2, 0). A row-count frame does not necessarily represent three calendar days; a time-based requirement needs a suitable time range strategy and date grain.

# 9. Nested JSON, arrays, structs and maps

APIs often return nested records. Consider orders containing multiple product lines.

```python
nested = spark.createDataFrame(
    [
        (201, ("Delhi", "110001"), [("SKU-A", 2), ("SKU-B", 1)]),
        (202, ("Mumbai", "400001"), [("SKU-A", 3)]),
        (203, ("Pune", "411001"), []),
    ],
    "order_id int, address struct<city:string,pin:string>, "
    "items array<struct<sku:string,qty:int>>"
)
lines = nested.select(
    "order_id",
    F.col("address.city").alias("city"),
    F.explode_outer("items").alias("item")
).select(
    "order_id", "city", F.col("item.sku").alias("sku"),
    F.col("item.qty").alias("quantity")
)
lines.orderBy("order_id", "sku").show()
```

address is a struct; dot notation accesses its fields. items is an array of structs. explode_outer returns one row per item and preserves an empty/null array as a null item row. Ordinary explode drops empty/null arrays. Expected four rows, including order 203 with null SKU and quantity. The grain changes from order to order line; summing order-level amounts after flattening would overcount.

```python
events = spark.createDataFrame(
    [('{"event":"purchase","order_id":101,"tags":["online","promo"]}',)],
    "payload string"
)
event_schema = "event string, order_id long, tags array<string>"
parsed = events.withColumn("data", F.from_json("payload", event_schema))
parsed.select("data.event", "data.order_id", "data.tags").show(truncate=False)
```

from_json parses a string using the expected schema. Malformed input can produce null fields or parser errors depending on options; preserve raw payloads and validate required fields. to_json performs the inverse for supported complex columns.

More recipes:

- F.size("items") returns array size.
- F.array_contains("tags","promo") tests membership.
- F.transform("items", lambda x: x["qty"] * 2) builds a higher-order expression for each element, not a Python row loop.
- F.element_at("attributes", F.lit("region")) retrieves a map value.

# 10. Spark SQL vs the DataFrame API

DataFrame operations and SQL use Spark's structured query engine. SQL is natural for analysts; PySpark supports parameterized reusable pipeline transformations. Equivalent plans are not inherently faster simply because one uses SQL.

**Core cell 8 — final Gold city report**

```python
gold = (
    completed.groupBy("city")
    .agg(
        F.count("*").alias("completed_orders"),
        F.sum("amount").alias("revenue")
    )
    .orderBy("city")
)
gold.show()

silver.createOrReplaceTempView("pyspark_reference_silver")
sql_gold = spark.sql("""
    SELECT city, COUNT(*) AS completed_orders, SUM(amount) AS revenue
    FROM pyspark_reference_silver
    WHERE status = 'COMPLETED'
    GROUP BY city
    ORDER BY city
""")
sql_gold.show()
```

createOrReplaceTempView registers a name in the current session; it does not create durable storage. spark.sql submits SQL and returns a DataFrame for SELECT. The SQL query filters completed orders and groups by city, equivalent to the preceding DataFrame code.

| City | Completed orders | Revenue (INR) |
|---|---:|---:|
| Delhi | 2 | 1550.00 |
| Mumbai | 1 | 850.00 |
| Pune | 1 | 1500.00 |
| Total | 4 | 3900.00 |

# 11. Data sources, formats and Unity Catalog

## 11.1 File formats and other sources

| Format | Best fit | Notes |
|---|---|---|
| CSV | Exchange with simple systems | Text parsing, headers, delimiters, no robust embedded types |
| JSON | APIs and nested data | Newline-delimited or multiline documents |
| Parquet | Columnar analytics | Typed columns, compression, pruning; no table transaction log by itself |
| Delta Lake | Reliable lakehouse tables | Transaction log, Parquet data, snapshots and updates |
| Apache Iceberg | Open analytical table format | Metadata and snapshots; features vary by engine/runtime |
| JDBC | Relational data | Source query pushdown, credentials, connection limits |
| Kafka | Event stream | Connector, offsets, checkpoint and event-time semantics |

ADLS is cloud storage, Spark executes work, and Unity Catalog governs objects. Use volumes for governed files: /Volumes/catalog/schema/volume/folder. A Unity Catalog managed table is accessed by catalog.schema.table; Unity Catalog manages placement and data lifecycle. Durable storage persists when compute stops.

## 11.2 Optional — read/write CSV and Parquet on Databricks

Configure the assigned writable catalog, schema, volume and your own participant folder. The new pyspark_reference location does not overwrite the Module 4–6 exercise paths.

```python
# OPTIONAL: change CATALOG and participant value; do not run unchanged.
CATALOG = "your_assigned_catalog"
SCHEMA = "retail_training"
VOLUME = "training_files"
PARTICIPANT = "participant01"
if CATALOG == "your_assigned_catalog":
    raise ValueError("Set your assigned writable catalog")

ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{PARTICIPANT}/pyspark_reference"
csv_path = f"{ROOT}/input_csv"
parquet_path = f"{ROOT}/silver_parquet"

raw.write.mode("errorifexists").option("header", True).csv(csv_path)
```

write returns a DataFrameWriter. errorifexists refuses to replace existing output; header writes column names. csv writes a folder of part files, not guaranteed to be one file. On a separate local Spark installation, use an approved absolute local path instead of /Volumes.

```python
# OPTIONAL: execute after the CSV write completes.
from_csv = (
    spark.read.schema(raw_schema)
    .option("header", True)
    .option("enforceSchema", False)
    .option("mode", "FAILFAST")
    .csv(csv_path)
)
from_csv.printSchema()
print("CSV rows:", from_csv.count())

silver.write.mode("errorifexists").parquet(parquet_path)
round_trip = spark.read.parquet(parquet_path)
round_trip.printSchema()
print("Parquet rows:", round_trip.count())
```

spark.read is a DataFrameReader. schema applies the schema explicitly. header interprets headers, enforceSchema=False checks header names in positional order, FAILFAST rejects parser-detected malformed input; business rules still need Chapter 5. Parquet stores types and organizes data by columns. Expected CSV 10 rows and Parquet 5 rows; nullable metadata after a file read can differ.

### Additional read recipes (illustrative paths)

```python
# Newline-delimited JSON: one object per line.
# df = spark.read.schema(event_schema).json("/Volumes/.../events")
# A single pretty-printed document or array per file:
# df = spark.read.option("multiLine", True).schema(event_schema).json("/Volumes/.../api.json")
# Columnar files:
# df = spark.read.parquet("/Volumes/.../curated")
# Governed table:
# df = spark.table("catalog.schema.orders")
```

For JDBC, use approved connectivity, a least-privilege database account and a platform-supported secret mechanism. Never hardcode credentials. Partitioned JDBC extraction uses partitionColumn, lowerBound, upperBound and numPartitions when appropriate. The bounds determine partition strides, not a filter of source records; constrain the query separately. Excessive JDBC connections can overload the database.

## 11.3 Write modes

| Mode | Meaning |
|---|---|
| error / errorifexists | Fail when output exists; safe default for labs |
| append | Add data; repeated batches may introduce duplicates |
| overwrite | Replace existing data according to target/writer semantics; destructive |
| ignore | Skip existing target; may conceal stale data |

Use overwrite only for a deliberately designated target. Do not force all large outputs into a single file; that concentrates work and reduces parallelism.

## 11.4 Optional — create Unity Catalog managed Delta tables

Prerequisite: approved writable managed storage and the configuration in 11.2. The example creates dedicated training tables, not the existing Module 6 tables.

```python
import re
for identifier in (CATALOG, SCHEMA, PARTICIPANT):
    if not re.fullmatch(r"[A-Za-z0-9_]+", identifier):
        raise ValueError("Use assigned simple identifiers")

prefix = f"{CATALOG}.{SCHEMA}.pyspark_ref_{PARTICIPANT}"
bronze_table = f"{prefix}_bronze"
silver_table = f"{prefix}_silver"
gold_table = f"{prefix}_gold"
reject_table = f"{prefix}_rejected"
orphan_table = f"{prefix}_orphans"

raw.write.format("delta").mode("errorifexists").saveAsTable(bronze_table)
silver.write.format("delta").mode("errorifexists").saveAsTable(silver_table)
gold.write.format("delta").mode("errorifexists").saveAsTable(gold_table)
invalid.write.format("delta").mode("errorifexists").saveAsTable(reject_table)
orphans.write.format("delta").mode("errorifexists").saveAsTable(orphan_table)

spark.table(gold_table).show()
spark.sql(f"DESCRIBE DETAIL {silver_table}").show(truncate=False)
spark.sql(f"DESCRIBE HISTORY {silver_table}").show(truncate=False)
```

The prefix identifies your dedicated exercise objects. format explicitly selects Delta. saveAsTable registers a named table. No path or LOCATION is specified, so for newly created Unity Catalog tables, storage is managed. DESCRIBE DETAIL exposes format, location and file statistics; DESCRIBE HISTORY lists available commits. Do not modify managed backing files directly. Time travel requires retained files and transaction history.

In a managed table, Unity Catalog chooses the storage location and manages lifecycle; an external table references a configured external path and leaves underlying file lifecycle external. Both are governed when registered in Unity Catalog. Tables are different assets from file volumes.

# 12. End-to-end retail project and automated tests

```text
10 Bronze source rows
    | normalize + safe conversion
    |----> 3 invalid records (quarantine)
    v
7 valid source records
    | choose newest order records
    |----> 1 superseded record (audit)
    v
6 unique orders
    | match customer dimension
    |----> 1 orphan (quarantine)
    v
5 Silver orders (including cancellation)
    | filter completed, aggregate by city
    v
4 completed orders / 3 cities / INR 3900.00 Gold revenue
```

Bronze retains source data. Silver has validated, deduplicated, enriched business-order rows. Gold contains reporting-ready metrics. Invalid, superseded and orphaned rows are distinct audit categories. Review and repair source errors before replay; do not silently discard records.

**Core cell 9 — reconciliation**

```python
assert raw.count() == 10
assert valid.count() == 7
assert invalid.count() == 3
assert latest.count() == 6
assert superseded.count() == 1
assert orphans.count() == 1
assert silver.count() == 5
assert completed.count() == 4
assert raw.count() == (
    invalid.count() + superseded.count() + orphans.count() + silver.count()
)
assert silver.groupBy("order_id").count().filter(F.col("count") > 1).count() == 0
assert silver.filter(F.col("amount").isNull()).count() == 0

total = gold.agg(
    F.sum("completed_orders").alias("n"),
    F.sum("revenue").alias("amount")
).first()
assert total["n"] == 4
assert total["amount"] == Decimal("3900.00")

expected = {
    "Delhi": (2, Decimal("1550.00")),
    "Mumbai": (1, Decimal("850.00")),
    "Pune": (1, Decimal("1500.00"))
}
actual = {
    r["city"]: (r["completed_orders"], r["revenue"])
    for r in gold.collect()
}
assert actual == expected
print("All reconciliation checks passed.")
```

The checks enforce row reconciliation, unique business grain, absence of invalid amounts and exact expected totals. first returns one aggregate Row. collect is used only for the three known city rows. Do not collect unbounded datasets. The repeated counts make learning explicit; production pipelines should combine compatible checks to avoid redundant scans.

## 12.1 Reusable transformations and unit tests

```python
def city_report(orders_df):
    return (
        orders_df.filter(F.col("status") == "COMPLETED")
        .groupBy("city")
        .agg(
            F.count("*").alias("completed_orders"),
            F.sum("amount").alias("revenue")
        )
    )

city_report(silver).orderBy("city").show()
```

The function accepts a DataFrame and returns a new logical result. Separate read, transform, checks and write so business logic is easy to test with small fixtures. For formal unit tests, use pyspark.testing.assertDataFrameEqual on supported versions or compare bounded known results and schemas. Integration tests must exercise actual sources, permissions and durable read/write behavior.

# 13. Performance, optimization and Spark internals

## 13.1 Catalyst, plans and the execution engine

Spark analyzes a logical query plan (resolving columns and types), optimizes it (for example, removing unused columns and pushing filters to supporting sources), chooses physical operators, and schedules computations. Adaptive Query Execution (AQE) can adjust parts of execution using runtime statistics. Databricks may use Photon or other optimized execution depending on compute and operation.

```python
# Core: inspect a physical plan; exact output varies by runtime.
gold.explain("formatted")
valid.join(customers, "customer_id", "inner").explain("formatted")
```

explain("formatted") prints an operator breakdown. Scans read data, projections select fields, filters reduce rows, exchanges commonly redistribute data, and join/aggregate operators combine records. A BroadcastExchange distributes a relation. AQE can alter physical execution, so an initial explain plan is not necessarily the final executed plan. Inspect the Databricks query profile or Spark UI after executing where available.

## 13.2 Narrow and wide transformations

| Operation | Typical execution |
|---|---|
| select, filter, withColumn | Narrow: output depends on limited input partition(s) |
| groupBy aggregate | Wide: may redistribute keys across partitions |
| distinct / dropDuplicates | Usually wide unless optimized |
| global orderBy | Often exchange and sort |
| join | May shuffle both sides, broadcast small side or exploit layout |
| repartition | Redistribution via shuffle |

Shuffle involves transferring and possibly writing intermediate data to disk. Reduce input volume early, avoid unnecessary global sorts and choose appropriate join strategies.

## 13.3 Partitions and parallelism

```python
# Core: build synthetic distributed data without a large Python list.
large_demo = (
    spark.range(0, 12000, 1, 8)
    .withColumn("store_id", (F.col("id") % 12).cast("int"))
    .withColumn("amount", (F.col("id") % 100 + 1).cast("int"))
)
spread = large_demo.repartition(4, "store_id")

spread.select(
    F.spark_partition_id().alias("partition_id")
).groupBy("partition_id").count().orderBy("partition_id").show()

spread.groupBy("store_id").agg(
    F.count("*").alias("records")
).orderBy("store_id").show()
```

range generates 12,000 records in eight initial partitions; modulo creates twelve store keys; repartition requests redistribution by store. The second result has twelve stores with 1,000 records each. Partition IDs, per-partition counts and final execution can differ by runtime and AQE. spark_partition_id is a diagnostic, not a stable business ID.

- repartition(n, keys) can increase/decrease partitions while redistributing data, at shuffle cost.
- DataFrame.coalesce(n) can reduce partitions without a full shuffle in typical plans; can introduce imbalance. Avoid coalesce(1) for a huge dataset.
- F.coalesce(a,b) is different: first non-null value.
- write.partitionBy("date") organizes output data by a business field, not execution partitions. Avoid high-cardinality directory partitioning such as order ID. For managed Delta, assess supported layout strategies such as liquid clustering rather than blindly partitioning tables.

## 13.4 Broadcast joins

```python
lookup = customers.select("customer_id", "city")
broadcast_result = latest.join(F.broadcast(lookup), "customer_id", "inner")
broadcast_result.explain("formatted")
print("Matched:", broadcast_result.count())
```

F.broadcast signals that a small relation can be replicated to executors instead of shuffling both sides for a compatible join. The four-row lookup is intentionally tiny. Expected 5 matches. A large broadcast can cause out-of-memory or timeouts; rely on optimizer statistics and AQE when no hint is required. Verify actual plans instead of assuming a hint always determines strategy.

## 13.5 Data skew, small files and caching

**Skew example:** 80% of records have one placeholder customer key. One shuffle partition receives disproportionately more work, causing long-tail tasks and spills. Check key frequencies and query profile. Consider correcting invalid placeholder keys, pre-aggregation, AQE skew handling where supported, or deliberate salting when the relevant operation permits it. Simply repartitioning by the hot key may not solve the imbalance.

```python
# Core: find potentially skewed keys
large_demo.groupBy("store_id").count().orderBy(F.col("count").desc()).show(12)
```

This demo is balanced; real skew presents as a disproportionate count. Also compare bytes, not just row counts, because records can differ in size.

**Small files:** Thousands of very small files increase listing/open and scheduling overhead. Write sensible batches; use supported table maintenance or compaction. OPTIMIZE on appropriate Delta compute may help. Never manipulate managed backing files by hand.

**Caching:** On compatible classic compute, df.cache() or persist can reuse expensive intermediate DataFrames; an action materializes the cache, unpersist releases it. Cache consumes resources and can evict other entries. Databricks serverless does not support user-controlled DataFrame cache/persist. For reuse across sessions or pipeline tasks, consider a governed durable intermediate table.

## 13.6 Built-ins versus UDFs

```python
# Preferred: expression visible to Spark optimizer.
tiered = completed.withColumn(
    "order_tier",
    F.when(F.col("amount") >= 1000, "HIGH").otherwise("STANDARD")
)
tiered.select("order_id", "amount", "order_tier").show()
```

The native expression classifies high-value orders, avoiding Python row-by-row execution. A Python UDF executes custom Python logic, introduces serialization overhead and may be opaque to optimization. Pandas UDFs use Arrow-based batch interchange on supported runtimes, but still have memory and compatibility costs. Prefer built-ins and SQL.

```python
# OPTIONAL: equivalent scalar UDF for practice on supported compute.
@F.udf("string")
def classify_amount(amount):
    if amount is None:
        return None
    return "HIGH" if amount >= 1000 else "STANDARD"

completed.withColumn("tier", classify_amount("amount")).select(
    "order_id", "tier"
).show()
```

F.udf registers a return type. Spark invokes the function against data on supported execution resources; the function receives a Python value rather than a symbolic Column. Explicitly handle null. Do not use network calls, secrets, large objects or side effects per row. UDF capabilities vary across compute policies; this is an optional comparison, not a requirement.

# 14. Incremental processing and Delta MERGE

Full reloads reread everything. Incremental pipelines extract only changes using source offsets, timestamps, CDC or file metadata. Track a stable cursor and design for late arrivals; a timestamp alone can miss equally timed or late events.

**Optional Databricks correction — requires your dedicated Silver table from Chapter 11.4**

```python
correction = spark.createDataFrame(
    [(101, 11, "C01", "Delhi", "Retail", "2026-12-01", "COMPLETED",
      Decimal("1300.00"))],
    "order_id long, source_seq long, customer_id string, city string, "
    "segment string, order_date string, status string, amount decimal(12,2)"
).withColumn("order_date", F.col("order_date").cast("date"))

correction.createOrReplaceTempView("pyspark_ref_correction")
spark.sql(f"""
    MERGE INTO {silver_table} AS target
    USING pyspark_ref_correction AS source
    ON target.order_id = source.order_id
    WHEN MATCHED AND source.source_seq > target.source_seq THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
spark.table(silver_table).filter(F.col("order_id") == 101).show()
```

MERGE matches existing rows by order ID. A higher source sequence updates an existing order; a new key inserts. UPDATE SET * and INSERT * assume aligned field names and compatible types. A replay of the same correction cannot update the row again because source_seq is no longer greater. Deduplicate the incoming batch before MERGE and verify target key uniqueness; multiple ambiguous matches may fail. Gold is not automatically refreshed when Silver changes. Recalculate its report deliberately; after that correction, revenue becomes 3950.00.

**Idempotency:** Replaying identical input leads to the same target outcome, not merely a successful run. Combine deterministic source selection, source versions, checkpoint/run metadata, input validation, appropriate keys and transaction-aware writes. Handle deletes and corrections as required, and test retries.

# 15. Structured Streaming

Batch processes bounded data. Structured Streaming incrementally processes a changing logical table, often using micro-batches. Typical sources are cloud files and Kafka. Decide on streaming using latency requirements, cost, late events and operational complexity.

| Term | Meaning |
|---|---|
| Event time | Business timestamp when event occurred |
| Processing time | When the engine processes it |
| Watermark | Event-time threshold used by supported stateful operations for late data and state |
| Checkpoint | Durable progress, metadata and state for recovery |
| Trigger | Determines when input is processed |
| Output mode | Which results are emitted; depends on operation/sink |

Order placed at 10:05 but delivered to the pipeline at 10:20 should be categorized by event time for event-time reporting. A 30-minute watermark declares a tolerance relative to observed event timestamps; it is not a simple wall-clock timer. Data beyond it may be dropped by stateful processing.

```python
# OPTIONAL RECIPE: uncomment after configuring a real governed input,
# compatible compute, a unique checkpoint and dedicated target.
#
# schema = "order_id long, event_time timestamp, city string, amount decimal(12,2)"
# stream_df = spark.readStream.schema(schema).json(EVENT_INPUT_PATH)
# summary = (
#     stream_df.withWatermark("event_time", "30 minutes")
#     .groupBy(F.window("event_time", "5 minutes"), "city")
#     .agg(F.sum("amount").alias("revenue"))
# )
# query = (
#     summary.writeStream.format("delta")
#     .outputMode("append")
#     .option("checkpointLocation", CHECKPOINT_PATH)
#     .trigger(availableNow=True)
#     .toTable(STREAM_TARGET_TABLE)
# )
# query.awaitTermination()
```

readStream creates an incremental source; explicitly provide schema. The groupBy window summarizes event time by five minutes and city. withWatermark allows supported stateful processing to bound late-event state. In append mode, completed windows are emitted once finalized by watermark progress; a small input may produce no output until later events advance the watermark. availableNow processes available data then terminates on compatible sources/compute. Check Databricks serverless trigger restrictions. Each logical query needs a unique persistent checkpoint; don't delete checkpoints routinely. End-to-end processing guarantees depend on compatible source, sink and durable recovery semantics.

Next learn Databricks Auto Loader for incremental cloud-file ingestion and Lakeflow Spark Declarative Pipelines for managed streaming/batch transformations.

# 16. Pandas, visualization and machine learning

## 16.1 Convert only small results

```python
# Core: known three-city report; bounded client-side result.
small_report = gold.limit(20).toPandas()
print(small_report)
```

toPandas executes the plan and transfers data into Python process memory. This is safe for our three city rows. Arrow can optimize supported transfers; it does not remove memory limits. If cardinality is unknown, select a bounded sample or top-N, and do not present it as a complete report.

```python
# OPTIONAL: requires Matplotlib in the notebook environment.
import matplotlib.pyplot as plt
chart_data = small_report.copy()
chart_data["revenue"] = chart_data["revenue"].astype(float)
chart_data.plot(kind="bar", x="city", y="revenue", legend=False)
plt.ylabel("Revenue (INR)")
plt.title("Completed sales by city")
plt.tight_layout()
plt.show()
```

Pandas and Matplotlib are appropriate after aggregation. Convert the small Decimal report to float for visualization only; preserve the exact Decimal values for financial calculations. NumPy can work with the small local output arrays, not directly with distributed Spark Columns. For interactive Databricks charts, use display on an appropriate aggregated result.

## 16.2 Spark MLlib vs scikit-learn

Spark ML works with DataFrames, transformers and estimators. VectorAssembler combines feature columns into a vector; fit trains an estimator and transform applies a fitted model. Pipeline chains stages, similar in concept to sklearn's preprocessing/estimator pipeline. Distributed algorithms and API support differ.

```python
# OPTIONAL: run only on compute supporting Spark ML.
from pyspark.ml.feature import VectorAssembler

features_df = spark.createDataFrame(
    [(1, 2.0, 1500.0), (2, 5.0, 3600.0), (3, 1.0, 500.0)],
    "customer_id long, order_frequency double, lifetime_value double"
)
assembler = VectorAssembler(
    inputCols=["order_frequency", "lifetime_value"],
    outputCol="features"
)
assembler.transform(features_df).select("customer_id", "features").show()
```

This creates a vector, not a trained model. Each row becomes a feature array suitable for ML algorithms that require vectors. For a real model, build features without future information, split data appropriately, fit preprocessing only on training data, and evaluate held-out data. Compute support for ML differs between Apache Spark and Databricks serverless environments. If model training fits on one machine, sklearn may still be preferable after Spark prepares the data.

# 17. Production engineering and troubleshooting

## 17.1 Production architecture

```text
Source extraction / incremental ingest
    -> Bronze + run metadata
    -> validation + quarantine
    -> deduplicate, enrich and standardize
    -> Silver managed tables
    -> report/feature aggregates
    -> Gold tables
    -> BI, applications and ML
        |
    orchestration, governance, audit and monitoring
```

PySpark executes transformations. Azure Data Factory, Lakeflow Jobs and Airflow coordinate dependencies, scheduling, retries and monitoring. A Spark execution job/stage is not the same as an orchestration job. Define quality contracts, retry behavior, checkpoints, retention and lineage; never hardcode or print credentials. Apply least privilege and avoid exposing private customer data in logs.

## 17.2 Troubleshooting library

| Symptom | Likely cause | Action |
|---|---|---|
| NameError: spark | Outside managed environment | Create compatible local/remote session |
| Unresolved column / AnalysisException | Wrong or ambiguous field | printSchema, inspect columns, qualify aliases |
| CAST_INVALID_INPUT | Invalid source under ANSI | Preserve raw, safe cast and quarantine |
| Cannot infer schema from empty/None | No type evidence | Pass explicit schema |
| Revenue incorrect after join | Duplicate dimension or wrong grain | Check key uniqueness, counts, anti joins |
| Records unexpectedly disappear | Inner join or null filter | Use left/anti join and reject logic |
| Different duplicate survivor | No stable ordering | Use row_number with business ordering and tie-breaker |
| Cannot convert Column into bool | Python Boolean operators | Use &, |, ~ with parentheses |
| Driver/client out of memory | collect/toPandas too large | Aggregate or limit; use distributed writes |
| Executor memory/spill | Skew or large shuffle | Check tasks, input distribution, execution plan |
| Too many small files | Tiny batches or overpartitioning | Appropriate batch size and supported maintenance |
| RDD/cache unsupported | Spark Connect restrictions | Prefer DataFrame alternatives |
| TABLE_OR_VIEW_NOT_FOUND | Incorrect catalog/schema/session | Use full table name; check existence and permissions |
| Permission denied | Missing Unity Catalog access or connectivity | Verify assigned objects and grants |
| Existing path/table | Safe mode refuses replacement | Inspect output; use new dedicated target or deliberate reload |
| MERGE multiple matches | Duplicate source keys | Deduplicate by deterministic version |
| Streaming duplicate/failure | Checkpoint or sink mismatch | Inspect progress, preserve checkpoint, verify sink semantics |

## 17.3 Diagnostics

```python
print("Columns:", silver.columns)
print("Types:", silver.dtypes)
silver.printSchema()
silver.limit(5).show(truncate=False)
gold.explain("formatted")
```

Inspect schema before writing, small samples to diagnose values, and physical plans for performance. In Databricks query profiles / Spark UI and jobs history, look at bytes read, shuffle, spill, long-running tasks, errors, duration and resource usage. Serverless diagnostics differ from classic. Never expose raw personal data indiscriminately.

## 17.4 Quick-reference recipes

| Need | API |
|---|---|
| Reference column/constant | F.col("x"), F.lit(10) |
| Project | df.select("x","y") |
| Add derived field | df.withColumn("total",F.col("qty")*F.col("price")) |
| Rename | df.withColumnRenamed("x","y") |
| Filter | df.filter((F.col("qty") > 0) & F.col("price").isNotNull()) |
| Regex | F.regexp_replace("text","pattern","replacement") |
| Safe cast (Databricks) | F.expr("try_cast(raw AS DECIMAL(12,2))") |
| Group and sum | df.groupBy("city").agg(F.sum("amount").alias("revenue")) |
| Null defaults | df.na.fill({"city":"UNKNOWN"}) |
| Orphan records | left.join(right,"key","left_anti") |
| Latest by key | row_number over Window.partitionBy("key").orderBy(F.col("version").desc()) |
| Combine feeds | a.unionByName(b) |
| Read CSV | spark.read.schema(schema).option("header",True).csv(path) |
| Read managed table | spark.table("catalog.schema.table") |
| SQL view | df.createOrReplaceTempView("tmp") |
| Execution plan | df.explain("formatted") |
| Small output | df.show(10), df.take(10) |
| Parse JSON | F.from_json("payload",schema) |
| Flatten arrays | F.explode("items"), F.explode_outer("items") |
| Date extraction | F.year("date"), F.month("date") |
| Broadcast | big.join(F.broadcast(small),"key") |
| Durable managed table | df.write.format("delta").mode("errorifexists").saveAsTable(name) |

# 18. Practice, review and further learning

## Beginner exercises

1. Recreate the DataFrames. Explain why raw amounts remain strings.
2. Select three columns, normalize status, and filter only completed rows.
3. Explain which operations build a plan and which request execution.
4. Add a record with an empty status; verify it is rejected.

## Intermediate exercises

1. Add order 110 for Delhi worth 200, with valid fields and customer. Expected revenue 4100.00.
2. Add a duplicated customer dimension key. The uniqueness test should fail before aggregation.
3. Cancel order 104. Expected revenue 2400.00.
4. Add a late correction for 102 with a higher source sequence and amount 900. Expected revenue 3950.00.
5. Calculate revenue by order_date and city. Explain the new grain and reconcile its total.
6. Flatten a nested item array. Explain why order-level values must not be double counted.

Reset the original fixture before each variation unless you want cumulative changes.

## Advanced exercises

1. Inspect physical query plans; locate scan, filter, exchange, aggregate and join operators.
2. Build skew by assigning most synthetic orders one customer key; compare group counts and runtime diagnostics.
3. Design source replay logic that will not duplicate existing data; demonstrate a safe MERGE on your own reference table.
4. Decide an event-time window, watermark, checkpoint and sink for continuous retail events.
5. Design Unity Catalog schemas and privileges for raw, curated and analytic assets.

## Review answers

- Spark DataFrames are distributed logical representations, not local Python lists.
- Lazy evaluation enables Spark to combine and optimize operations before materializing results.
- Shuffle redistributes data; often required for grouping and joining, but plans vary.
- Managed Delta tables persist when compute stops; session views and variables do not provide durable table storage.
- A duplicate dimension key may multiply matching order rows.
- Final fixture: 10 raw = 3 invalid + 1 superseded + 1 orphan + 5 Silver. Four completed rows generate INR 3900.00.
- Safe casting alone is insufficient; business validation also matters.
- Streaming checkpoints retain progress and state needed for compatible recovery.

## Official documentation

- [Apache Spark PySpark overview](https://spark.apache.org/docs/latest/api/python/) — upstream API and version information.
- [Getting started](https://spark.apache.org/docs/latest/api/python/getting_started/)
- [DataFrame quickstart](https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_df.html)
- [DataFrame API reference](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/dataframe.html)
- [Built-in functions](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html)
- [Spark SQL programming guide](https://spark.apache.org/docs/latest/sql-programming-guide.html)
- [Spark SQL performance tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
- [Structured Streaming](https://spark.apache.org/docs/latest/streaming/index.html)
- [Testing PySpark](https://spark.apache.org/docs/latest/api/python/getting_started/testing_pyspark.html)
- [Spark MLlib](https://spark.apache.org/docs/latest/api/python/reference/pyspark.ml.html)
- [Azure Databricks Spark](https://learn.microsoft.com/en-us/azure/databricks/spark/)
- [Databricks serverless limitations](https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/limitations)
- [Unity Catalog volume files](https://learn.microsoft.com/en-us/azure/databricks/volumes/volume-files)
- [Unity Catalog managed tables](https://learn.microsoft.com/en-us/azure/databricks/tables/managed)
- [Delta Lake MERGE](https://learn.microsoft.com/en-us/azure/databricks/delta/merge)
- [Databricks try_cast](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/functions/try_cast)

Choose documentation matching the actual runtime reported by spark.version. Upstream Spark releases and Databricks Runtime versions are not interchangeable. Review compute-specific constraints before adopting newer APIs.

**Next:** Complete Module 5's participant lab using the actual Module 4 files; revisit Module 6B for Delta Lake and medallion architecture. Keep this document as a standalone reference library.
