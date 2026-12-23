# Module 7 – Data Modelling and Modern Data Architecture

**Participant lab guide | Azure Databricks | Day 3**

## 1. Scenario and prerequisites

The retail chain now has a cleaned branch batch (four valid orders, six rejects). Analysts need consistent sales measures and the ability to group by customer and city. Instead of repeating a complex transformation for every dashboard, we model reusable dimensions and facts. Complete Modules 4, 5 and 6 first. No new subscription, VM, storage account, warehouse or cluster is necessary.

| Resource | Creation/reuse |
|---|---|
| Databricks workspace and approved compute | Reuse Module 6A |
| Unity Catalog catalog, schema, managed volume | Reuse same four configuration values |
| Input | Module 4 customer JSON and Module 5 branch_clean Parquet |
| New notebook | Module_07_Data_Modelling |
| New tables | Unique managed Delta customer dimension, fact, SCD demonstration tables and gold view |

## Lab 1 – Identify entities, grain and keys

Conceptual model describes business entities (CUSTOMER places ORDER); logical model identifies attributes, relationships and keys; physical model specifies actual column types and table/storage design. Normalisation reduces redundant transactional data; dimensional models prioritise analytic usability. Grain means exactly what one fact row represents. Here it is **one accepted branch order** (not one customer, city or date). Dimensions provide descriptive context, facts store events/measures. Natural keys come from the source; surrogate keys are warehouse-controlled identifiers.

~~~text
            DIM_CUSTOMER
             customer_sk (PK)
             customer_id (natural key)
             city
                   |
                   | 1-to-many
                   v
           FACT_ORDER
             order_id (one row per accepted order)
             customer_sk (FK relationship)
             amount, status
                   |
             CITY_SALES view
~~~

This minimal star has one dimension. A larger star adds date, product and store dimensions; a snowflake normalises dimensions into subdimensions such as city → region. The branch batch has no order date or product, so we do not invent those facts. We will demonstrate SCD separately with synthetic dates. Databricks does not enforce all proposed dimensional PK/FK relationships automatically: test them.

## Lab 2 – Create the notebook and verify the source

1. Launch the approved workspace (Module 6A). Open Workspace > Retail-Data-Engineering > Create/New > Notebook. Name it **Module_07_Data_Modelling**, select Python.
2. Connect to the same authorised serverless/classic compute. Open Catalog Explorer and confirm your volume contains `module4/input/customers.json` and `module5/output/branch_clean`. If absent run the previous modules; do not create extra resources.
3. Paste each Python block below into a separate new code cell and run with Shift+Enter. Inspect its output before continuing. Change the first four values to your exact assigned ones.

~~~python
from pathlib import Path
from uuid import uuid4
from decimal import Decimal
from pyspark.sql import functions as F, Window
import re

CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = "retail_training"
VOLUME = "training_files"
PARTICIPANT = "participant01"
for value in (CATALOG, SCHEMA, VOLUME, PARTICIPANT):
    assert re.fullmatch(r"[A-Za-z0-9_-]{1,80}", value)
assert CATALOG.lower() not in {"system", "samples", "hive_metastore"}
ROOT = Path(f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{PARTICIPANT}/retail_training")
prefix = "m7_" + PARTICIPANT.replace("-", "_").lower() + "_" + uuid4().hex[:8]
def t(suffix):
    return f"`{CATALOG}`.`{SCHEMA}`.`{prefix}_{suffix}`"
DIM, FACT, TYPE1, TYPE2, MART = [t(x) for x in ("dim_customer", "fact_order", "customer_type1", "customer_type2", "city_sales")]
customers = spark.read.schema("customer_id LONG, city STRING").option("multiLine", True).json(str(ROOT / "module4/input/customers.json"))
clean = spark.read.parquet(str(ROOT / "module5/output/branch_clean"))
assert customers.count() == 4 and clean.count() == 4
display(customers.orderBy("customer_id")); display(clean.orderBy("order_id"))
print(DIM, FACT, MART)
~~~

`multiLine=True` reads the complete JSON array; `spark.read.parquet` retains existing types. A UUID makes fresh table names; record them. The source file is unchanged. Expected four customer records and four accepted orders.

## Lab 3 – Create dimension and fact tables

~~~python
assert customers.filter(F.col("customer_id").isNull()).count() == 0
assert customers.select("customer_id").distinct().count() == customers.count()
dim = customers.withColumn("customer_sk", F.row_number().over(Window.orderBy("customer_id")).cast("long"))
dim.select("customer_sk", "customer_id", "city").write.format("delta").mode("errorifexists").saveAsTable(DIM)
display(spark.table(DIM).orderBy("customer_sk"))
~~~

`row_number` assigns a deterministic sequence for this initial tiny snapshot only. Production surrogate keys must remain stable across changing batches: use an appropriate persistent identity or allocated key strategy. Do not recalculate these keys from scratch during incremental loads. Expected keys 1–4; customer IDs remain 1–4 for illustration, but have independent meaning.

~~~python
assert clean.select("order_id").distinct().count() == clean.count()
assert clean.join(spark.table(DIM), "customer_id", "left_anti").count() == 0
fact = clean.select("order_id", "customer_id", "amount", "status").join(spark.table(DIM).select("customer_id", "customer_sk"), "customer_id", "inner")
fact.select("order_id", "customer_sk", "amount", "status").write.format("delta").mode("errorifexists").saveAsTable(FACT)
display(spark.table(FACT).orderBy("order_id"))
assert spark.table(FACT).count() == 4
~~~

`left_anti` finds rows without a matching dimension; expected zero. `inner` enriches the fact with its surrogate key; unique dimension keys prevent join multiplication. Amount is a measure; status is a descriptive degenerate attribute for this simple model. Inspect the two Delta tables using Catalog Explorer > catalog > retail_training > tables.

## Lab 4 – Build a data mart / semantic definition

Different teams must agree that only COMPLETED orders count as realised sales. Create a view rather than copying the same definition into every report.

~~~python
spark.sql(f"""CREATE VIEW {MART} AS
SELECT d.city, COUNT(*) AS completed_orders, SUM(f.amount) AS revenue_inr
FROM {FACT} f JOIN {DIM} d ON f.customer_sk = d.customer_sk
WHERE f.status = 'COMPLETED'
GROUP BY d.city""")
display(spark.sql(f"SELECT * FROM {MART} ORDER BY city"))
assert spark.table(MART).agg(F.sum("revenue_inr")).first()[0] == Decimal("1700.00")
~~~

`CREATE VIEW` stores a query rather than another managed copy of its rows. `JOIN ... ON` uses the dimension key; `GROUP BY` establishes one row per city. Expected Delhi 1/1200 and Mumbai 1/500. The view acts as a simple governed analytical consumption layer. Semantic layers generally also define reusable metrics, dimensions and access policies for multiple consumers; this view is not a complete semantic layer product.

## Lab 5 – Slowly Changing Dimensions

Suppose customer 1 moves from Delhi to Pune on 2026-12-15. Type 1 replaces the old city (current customer view, history not required). Type 2 creates a second version with a new key and validity range (historical reporting). Use separate tables so the original fact/mart remains unchanged.

~~~python
spark.table(DIM).write.format("delta").mode("errorifexists").saveAsTable(TYPE1)
spark.sql(f"UPDATE {TYPE1} SET city = 'Pune' WHERE customer_id = 1")
display(spark.sql(f"SELECT * FROM {TYPE1} WHERE customer_id = 1"))
~~~

Expected one customer row with city Pune and the same surrogate key. `UPDATE` overwrites that attribute; the historical fact joined to this current dimension would show today's city. Type 1 is fine for correcting a spelling error but not for tracking historical locations.

~~~python
history = spark.table(DIM).withColumn("valid_from", F.to_date(F.lit("2026-12-01"))).withColumn("valid_to", F.lit(None).cast("date")).withColumn("is_current", F.lit(True))
history.write.format("delta").mode("errorifexists").saveAsTable(TYPE2)
spark.sql(f"UPDATE {TYPE2} SET valid_to = DATE '2026-12-15', is_current = false WHERE customer_id = 1 AND is_current = true")
spark.sql(f"INSERT INTO {TYPE2} (customer_sk, customer_id, city, valid_from, valid_to, is_current) VALUES (5, 1, 'Pune', DATE '2026-12-15', NULL, true)")
display(spark.sql(f"SELECT * FROM {TYPE2} WHERE customer_id = 1 ORDER BY valid_from"))
~~~

Expected: version key 1 Delhi from Dec 1 until (exclusive) Dec 15, inactive; key 5 Pune starting Dec 15, active. `valid_to=NULL` means open-ended. This controlled exercise uses two separate commits; production must publish a logically consistent dimension, e.g. robust transactional MERGE design and deduplicated change sets. If the INSERT fails after expiry, fix before consuming the result. Do not rerun individual mutation cells blindly.

~~~python
display(spark.sql(f"""SELECT customer_id, city, customer_sk
FROM {TYPE2}
WHERE customer_id = 1 AND DATE '2026-12-10' >= valid_from
  AND (valid_to IS NULL OR DATE '2026-12-10' < valid_to)"""))
display(spark.sql(f"""SELECT customer_id, city, customer_sk
FROM {TYPE2}
WHERE customer_id = 1 AND DATE '2026-12-20' >= valid_from
  AND (valid_to IS NULL OR DATE '2026-12-20' < valid_to)"""))
assert spark.table(TYPE2).filter("is_current").groupBy("customer_id").count().filter("count <> 1").count() == 0
assert spark.table(TYPE2).filter("is_current").count() == 4
~~~

Expected Delhi on the 10th, Pune on the 20th. Half-open date intervals prevent overlap on the boundary. These are synthetic effective dates; the original branch fact has no event dates and is not joined to this SCD example. Test non-overlapping ranges, exactly one current version and stable historical keys before production use.

## Lab 6 – Map to the lakehouse and verify

| Layer | Data product / object | Consumer |
|---|---|---|
| Bronze | Raw numbered records | Data engineer, source traceability |
| Silver | Curated accepted records and quarantine | Modelling and remediation |
| Gold | Fact/order and dimension/customer, city sales view | BI, analysts |

**Expected checkpoints:** 4 dimension rows, 4 fact rows, 2 city revenue rows totalling 1700, 5 SCD2 versions across 4 natural keys, four current rows. Save the notebook, record the table names and preserve them for future work. If a table exists from an earlier attempt, start the configuration cell for a new run rather than overwriting other data. Stop compute when finished. Permission errors require CREATE TABLE/CREATE VIEW and USE privileges in your assigned schema; do not change governance settings yourself.

