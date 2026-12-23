# Module 6 – Databricks Fundamentals and Lakehouse Concepts

**ETL and Modern Data Engineering | Participant lab guide | Azure Databricks**

## Training sequence

This module is deliberately split into two parts. Complete **Part A before Module 4 (Python)**, then Module 4 and Module 5 (PySpark), then return to **Part B**. Create one Python notebook manually for each part using the steps in this guide. No notebook import is required. No Linux VM, separate Spark installation, Oracle connection, external ETL tool or separate storage account is required for these exercises.

| Sequence | Activity | Deliverable |
|---|---|---|
| 1 | Module 6A: workspace, compute, notebooks, storage | Shared training configuration and small sample CSV |
| 2 | Module 4: Python | Retail source files and validation results |
| 3 | Module 5: PySpark | Clean, rejected and aggregated Parquet output |
| 4 | Module 6B: Delta Lake, medallion, orchestration | Managed Delta tables and validated Gold report |

**Business scenario:** A retail chain receives orders from branches. Initially orders arrive as CSV files. The central data engineering team needs a secure place to process those files, reject invalid records, make corrections reliably and publish sales by city. We start with a tiny independent sample, then use the actual branch data produced in Modules 4 and 5.

## Part A – Databricks onboarding (before Modules 4 and 5)

### Lab 1 – Understand the platform

Imagine ten stores sending different files every evening. A traditional warehouse provides structured reporting tables, but often requires loading and transforming data first. A data lake stores raw files economically and supports many formats, but plain files alone do not provide table-level transactional guarantees. A lakehouse combines cloud object storage, reliable table formats, processing and governance.

~~~text
Branch files / databases / APIs
             |
             v
Azure cloud object storage  <--- durable files / table data
             ^
             |
Databricks compute (Spark / SQL / Python)
             |
             v
Delta tables --> curated reporting --> analytics / BI
     Unity Catalog: access, metadata, governance
~~~

| Component | What it does | Retail example |
|---|---|---|
| Workspace | Browser interface to develop and manage assets | Each engineer opens their training notebook |
| Notebook | Interactive document containing code and explanation | Read, inspect and transform daily orders |
| Compute | CPU/memory resources that execute code | Process thousands of files using Spark |
| Databricks Runtime | Managed software environment on classic compute, including Spark and libraries | Run PySpark without installing Java/Spark yourself |
| Serverless | Databricks manages infrastructure; supported capabilities depend on environment | Run a small notebook without choosing VM instances |
| Unity Catalog | Governance layer for catalogs, schemas, tables and volumes | Grant sales analysts access to curated data |
| Delta Lake | Transactional table format built on data files and a log | Correct an order and retain version history |
| Lakeflow Jobs | Orchestrates task execution and dependencies | Run ingestion, validation and publication in order |

Storage is not the same as compute: when compute stops, durable tables and volume files remain. Notebook variables and temporary views are session objects. Azure Databricks is a managed platform; it does not require us to SSH into an Azure VM.

### Lab 2 – Access the workspace and compute

**Account preflight:** Microsoft's current Azure Databricks trial documentation requires an Azure subscription that is not an Azure Free Trial subscription. The Databricks trial provides limited-duration Databricks usage credits, not a guarantee that all Azure infrastructure or storage costs are free. Do not upgrade a personal subscription or remove spending limits for this training without explicit approval. If participants cannot use an eligible subscription, the organiser must arrange an authorised training workspace and compute with appropriate access; otherwise pause the hands-on activity. Do not create additional resources just to bypass quotas.

#### Step 1 – Create or access the Azure Databricks workspace

1. Open [Azure Portal](https://portal.azure.com) and search **Subscriptions**. Confirm the subscription is approved for Databricks (see preflight above). If the participant has an Azure Free Trial subscription, use the organiser's assigned workspace; do not attempt to remove the spending limit.
2. If authorised to create a workspace, search **Azure Databricks** in the Azure Portal search bar > Create. In Basics enter the following.

| Field | Lab setting |
|---|---|
| Subscription | Eligible organiser-approved Azure subscription |
| Resource group | Existing approved training group or create rg-modern-data-databricks |
| Workspace name | dbw-retail-training-<unique-suffix> (replace placeholder) |
| Region | Approved region where workspace and compute are available |
| Pricing tier | Trial (Premium - 14-Days Free DBUs) only if offered and approved, otherwise organiser-approved tier |
| Managed resource group | Let Azure assign an available name unless administrator requires one |
| Networking / security | Organisation-approved defaults; no unnecessary private networking resources for this lab |

3. Select **Review + create**. Validate the cost and permissions; select Create only if approved. Wait for deployment and choose **Go to resource**. Azure manages required backing resources; do not manually change the managed resource group. A Databricks workspace is distinct from our Module 1 Azure VM.
4. Select **Launch Workspace** on the workspace Overview page. Sign in. If you were provided a workspace URL, open it instead; no duplicate workspace is needed.
5. Locate **Workspace**, **Catalog**, **Compute**, **Jobs & Pipelines** and **SQL Warehouses** in the sidebar. Names may vary by workspace configuration.

#### Step 2 – Connect to compute or create one only if authorised

1. Select **Compute** > All-purpose compute. Check if the trainer has already provided an approved running resource. Reuse it, or use the serverless option in the notebook selector if available. Serverless does not require choosing a VM size.
2. If no suitable resource exists and the trainer authorises creation, choose **Create compute** and configure:

| Setting | Lab value |
|---|---|
| Name | retail-training-<participant> |
| Policy | Trainer-approved personal/single-node policy if available |
| Access mode | Unity Catalog-compatible Standard or Dedicated according to policy |
| Runtime | Databricks Runtime 18 LTS (Spark 4.1) if available and approved; 17.3 LTS (Spark 4.0) if policy requires it; instructor can use other currently supported LTS only after preflight |
| Node type | Smallest approved general-purpose option, subject to Azure family and regional quota |
| Workers | Single node if the policy allows; otherwise approved minimum |
| Auto termination | 10–15 minutes if permitted |

3. Review cost, select Create compute and wait for Running. If quota, credits or permissions prevent creation, stop and inform the trainer. Do not create extra compute or SQL warehouses. Serverless settings differ; do not force a classic cluster solely to follow a screenshot.

#### Step 3 – Create your first notebook from scratch

1. In the sidebar select **Workspace** > Users > your user folder. Choose Create/New > Folder (if needed), name it **Retail-Data-Engineering** and open it.
2. Select Create/New > Notebook. Name it **Module_06A_Databricks_Onboarding** and choose **Python** as default language. Click Create; alternatively rename the new notebook at the top.
3. Use the notebook's compute selector/Connect button at the top right. Choose Serverless if authorised and enabled, or the approved classic compute created above. Wait until connected.
4. Click the first code cell, copy only the Python statements from the first block in Lab 3 and run with Shift+Enter. Inspect the actual output. Add each subsequent cell with + Code between cells or Add cell below from the cell menu. Use Markdown cells for short notes if desired. Do not paste code fences, expected output or explanations into code cells.
5. Save your work in this workspace folder; Databricks normally autosaves edits. Use this same workflow to create notebooks in all later modules.

**Compute distinction:** all-purpose/classic notebook compute is interactive; job compute is intended for automated workloads; SQL warehouses execute SQL analytics. Serverless manages the infrastructure and may restrict low-level Spark APIs. The training uses supported DataFrame and SQL APIs instead of SparkContext/RDDs. No `pip install pyspark` is needed.

### Lab 3 – Run your first notebook

Notebook Markdown cells contain text; code cells execute instructions. Python is the default for these files. A Databricks native notebook can also use language directives such as `%sql` to execute SQL and `%md` for Markdown. Here SQL is issued through `spark.sql()` so every code cell in the manually created notebook remains Python. Run one cell at a time using Shift+Enter or the Run cell button. Do not use Run all before configuring access. On a serverless notebook use the managed environment and Spark Connect; do not install or pin Spark yourself. Verify the selected environment and capabilities in the preflight guide.

~~~python
print("Hello from Azure Databricks")
city = "Delhi"
orders = 5
print(f"{city} received {orders} orders")
~~~

Expected: Hello from Azure Databricks, followed by Delhi received 5 orders. `print()` displays a value; `city` and `orders` are variables; the f-string inserts values. This step executes ordinary Python on Databricks.

~~~python
numbers = spark.range(5)
display(numbers)
print("Rows:", numbers.count())
display(spark.sql("SELECT current_catalog() AS catalog, current_schema() AS schema"))
~~~

Expected IDs 0 through 4 and count 5. `spark` is the managed Spark session; `range(5)` creates a DataFrame, a tabular dataset; `display` renders an interactive table; `count()` computes row count. `spark.sql()` executes a SQL statement and returns a DataFrame. The catalog and schema depend on your workspace. This is just a teaser; Module 5 explains distributed processing in depth.

### Lab 4 – Unity Catalog and storage configuration

Unity Catalog organises data in `catalog.schema.object`. A catalog might be `retail`, a schema `retail_training`, an object a table `orders` or volume `training_files`. A volume stores files, e.g. raw CSV and exported JSON/Parquet. A managed volume lets Unity Catalog manage its storage location; an external volume uses a registered external cloud storage location. Managed tables are created by name, and Databricks manages storage. External tables use a separately governed storage location; their files are managed outside the table lifecycle. Do not confuse the volume path with a table's backing path.

~~~text
catalog (assigned writable catalog)
  +-- retail_training (schema)
      +-- training_files (volume)
      |   +-- participant01/retail_training/module6/intro/
      |   +-- participant01/retail_training/module4/...
      |   +-- participant01/retail_training/module5/...
      +-- m6_... (managed tables, created in Part B)
~~~

#### Step 1 – Create the catalog/schema/volume (or reuse provisioned objects)

Open **Catalog** in the sidebar. If the organiser has provided a writable catalog, select it. Otherwise a metastore administrator or authorised user can choose **Create catalog** (+ button), enter a unique simple name such as retail_lab_<participant>, leave Managed storage location at the approved default if it exists, and create. If no managed storage is configured, ask the administrator; do not create an unapproved ADLS account or storage credential. Catalog creation requires CREATE CATALOG on the metastore. Check workspace binding and access.

1. Select the writable catalog > Create schema (or + > Schema). Name it **retail_training**; use the approved inherited managed location. Click Create.
2. Select the schema > Create volume (or + > Volume). Name **training_files**, choose **Managed**, click Create. No Azure storage account is separately needed when managed storage is available.
3. Click the volume and confirm the object is visible. Copy the catalog, schema and volume names exactly. If creation is blocked, use the organiser-created objects and request the appropriate permissions, not administrator access.

#### Step 2 – Set notebook variables and verify

In Catalog Explorer, identify a catalog in which the organiser has granted you access. Do not choose `samples`, `system` or `hive_metastore` for these Unity Catalog exercises. The trainer can create the schema `retail_training` and managed volume `training_files` using Catalog Explorer (select catalog > create schema; select schema > create volume > Managed) or the optional SQL cell below. You need appropriate privileges, including USE CATALOG, USE SCHEMA, READ VOLUME and WRITE VOLUME, plus CREATE TABLE in Part B. Creating the schema/volume additionally requires CREATE SCHEMA/CREATE VOLUME as applicable. A managed storage location must be configured by the administrator. **Participant folder names avoid accidental collisions but do not enforce security isolation.** Use organiser-managed permissions and synthetic data only.

~~~python
display(spark.sql("SHOW CATALOGS"))
~~~

`SHOW CATALOGS` lists catalogs visible to you. Select the authorised writable one, not simply the first result.

~~~python
from pathlib import Path
import re

# Change CATALOG and PARTICIPANT to the values assigned by the trainer.
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = "retail_training"
VOLUME = "training_files"
PARTICIPANT = "participant01"
CREATE_LAB_OBJECTS = False  # True only if authorised to create missing objects

for name in (CATALOG, SCHEMA, VOLUME):
    assert re.fullmatch(r"[A-Za-z0-9_-]+", name), "Use a trainer-approved simple name"
assert CATALOG.lower() not in {"samples", "system", "hive_metastore"}, "Choose a writable Unity Catalog catalog"
assert re.fullmatch(r"[A-Za-z0-9_-]{1,40}", PARTICIPANT), "Check participant ID"
namespace = f"`{CATALOG}`.`{SCHEMA}`"
if CREATE_LAB_OBJECTS:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {namespace}.`{VOLUME}`")
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")
display(spark.sql(f"SHOW VOLUMES IN {namespace}"))
ROOT = Path(f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{PARTICIPANT}/retail_training")
print("TRAINING ROOT:", ROOT)
~~~

`first()[0]` reads the current catalog from one row; replace it with a literal assigned catalog if necessary. The assertions reject unsuitable or unsafe names. Backticks quote SQL identifiers. `CREATE ... IF NOT EXISTS` creates only missing objects, not replacements. The flag is off by default; if the volume is missing, ask the trainer or enable creation only with permission. `USE` changes the session context; `SHOW VOLUMES` lists available volumes. `Path` makes file paths easier to construct. Record all four names: Modules 4, 5 and 6B must use the identical values, even when a new session defaults to another catalog.

### Lab 5 – Write and read a sample file

**Scenario:** A store sends three orders in CSV. Before building a pipeline, the engineer checks that a governed storage location is writable and Spark can read the same file. We use a separate onboarding folder, not the later Module 4 inputs.

~~~python
intro = ROOT / "module6" / "intro"
intro.mkdir(parents=True, exist_ok=True)
sample = intro / "onboarding_orders.csv"
sample.write_text("order_id,city,amount,status\n1,Delhi,1000.00,COMPLETED\n2,Mumbai,500.00,COMPLETED\n3,Delhi,300.00,PENDING\n", encoding="utf-8")
print(sample.read_text(encoding="utf-8"))
~~~

`mkdir(parents=True)` creates missing parent folders; `exist_ok=True` allows the same folder to be reused. `write_text()` writes the small training CSV (rerunning replaces only this synthetic sample); `read_text()` shows its contents. Catalog Explorer can also browse files in the volume. An Azure object storage path such as `abfss://...` refers to external Azure Data Lake Storage Gen2; it requires authorisation and configured storage access. We use `/Volumes/...` instead, avoiding keys and separate resources.

~~~python
from pyspark.sql import functions as F

orders_df = (spark.read.schema("order_id LONG, city STRING, amount DECIMAL(10,2), status STRING")
             .option("header", True).option("enforceSchema", False).csv(str(sample)))
display(orders_df)
orders_df.printSchema()
summary = orders_df.filter(F.col("status") == "COMPLETED").groupBy("city").agg(F.sum("amount").alias("revenue_inr"))
display(summary.orderBy("city"))
assert orders_df.count() == 3
~~~

`read.schema()` defines the data types (decimal for money), `header=True` recognises the header, `enforceSchema=False` checks the header against the given schema, and `csv()` loads the file. `filter()` selects completed records; `groupBy()` creates city groups; `sum()` calculates revenue; `alias()` names the result. Expected Delhi 1000.00 and Mumbai 500.00; pending order excluded. This code is an introductory preview, not expected to be memorised before Modules 4 and 5.

### Part A checkpoint

Record the exact catalog, schema, volume and assigned participant ID in the Training_Start_Here_and_Preflight.md configuration ledger. Use these values, not the session default catalog, in every later notebook.

- Workspace accessible; authorised compute connected; Python and Spark cells work.
- Catalog, schema, volume and participant ID recorded; sample has three rows.
- Create the Module 4 notebook manually following its lab guide and set exactly the same configuration. Complete Module 4, then Module 5. Do not run Part B before their output exists.
- Stop/terminate classic compute when not needed (or end serverless activity). Keep the volume and its files. Check remaining credits and charges.

## Part B – Delta Lake and medallion architecture (after Modules 4 and 5)

Complete Modules 4 and 5 with the same catalog/schema/volume/participant.

1. Select Workspace > Retail-Data-Engineering > Create/New > Notebook. Name it **Module_06B_Delta_Lake_and_Medallion** and select Python.
2. Connect to the existing approved compute; do not create a new cluster.
3. In Catalog Explorer confirm the volume contains your module5/input and module5/output paths. Add each Python block below to a new code cell, run it, inspect output, then continue. Configuration is the first cell; enter exactly the four names used earlier.

Connect to authorised compute and run cells in sequence. Each fresh run creates uniquely named managed Delta tables; it never overwrites another participant's tables or Modules 4/5 output. No new workspace or external storage is needed.

### Lab 6 – From ordinary data files to Delta tables

Parquet already stores column-oriented data efficiently. What if two pipelines try to update files at once, an engineer publishes a partial write, or an analyst wants yesterday's report? Delta adds a transaction log (`_delta_log`) and data-file version tracking. Readers see a consistent table snapshot and the log records committed changes. Delta generally uses Parquet data files internally, but a folder of Parquet files alone is not a Delta table.

~~~text
Delta table
 +-- Data files (typically Parquet)
 +-- _delta_log (commits and metadata)
        version 0: create
        version 1: correction
        version 2: append / evolve schema
~~~

ACID means **Atomicity** (a table transaction commits or fails), **Consistency** (rules such as schema enforcement), **Isolation** (concurrent readers observe coherent snapshots) and **Durability** (commits persist). It does not mean every business rule is automatically enforced, or that writing three separate tables is one atomic transaction. Time travel depends on retained log/data files; it is not a backup. Do not run VACUUM during training.

~~~python
from pathlib import Path
from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4
import re
from pyspark.sql import functions as F

# Enter the exact same values from Module 6A / Modules 4 and 5.
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = "retail_training"
VOLUME = "training_files"
PARTICIPANT = "participant01"
for name in (CATALOG, SCHEMA, VOLUME):
    assert re.fullmatch(r"[A-Za-z0-9_-]+", name)
assert CATALOG.lower() not in {"samples", "system", "hive_metastore"}
assert re.fullmatch(r"[A-Za-z0-9_-]{1,40}", PARTICIPANT)
ROOT = Path(f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{PARTICIPANT}/retail_training")
M5 = ROOT / "module5"
required = [M5 / "input" / "branch_numbered.csv", M5 / "output" / "branch_clean", M5 / "output" / "branch_rejected", M5 / "output" / "branch_city_sales", M5 / "output" / "city_targets"]
for path in required:
    assert path.exists(), f"Complete Module 5 or correct ROOT: {path}"
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "_" + uuid4().hex[:8]
PREFIX = "m6_" + PARTICIPANT.replace("-", "_").lower() + "_" + RUN_ID
def table_name(suffix):
    return f"`{CATALOG}`.`{SCHEMA}`.`{PREFIX}_{suffix}`"
T_DEMO = table_name("delta_demo")
T_BRONZE = table_name("bronze")
T_SILVER = table_name("silver")
T_REJECT = table_name("quarantine")
T_GOLD = table_name("gold")
print("Run:", RUN_ID, "\n", T_DEMO)
~~~

The existence checks prevent running with missing Module 5 output. `datetime` and UUID create a fresh run suffix; `table_name` returns a fully qualified SQL table identifier. Run this configuration cell once per run. If you restart the whole exercise, run it again to create a fresh set of tables rather than appending into the previous run.

~~~python
demo_schema = "order_id LONG, city STRING, amount DECIMAL(10,2)"
demo = spark.createDataFrame([(1, "Delhi", Decimal("1000.00")), (2, "Mumbai", Decimal("500.00"))], demo_schema)
demo.write.format("delta").mode("errorifexists").saveAsTable(T_DEMO)
display(spark.table(T_DEMO).orderBy("order_id"))
display(spark.sql(f"DESCRIBE DETAIL {T_DEMO}").select("format", "location", "numFiles"))
display(spark.sql(f"DESCRIBE HISTORY {T_DEMO}"))
base_version = spark.sql(f"DESCRIBE HISTORY {T_DEMO}").agg(F.max("version")).first()[0]
~~~

`createDataFrame()` builds a table from Python records. `Decimal` preserves money exactly. `format("delta")` selects the transactional format; `mode("errorifexists")` prevents accidental overwrite; `saveAsTable()` creates a managed table by name without a custom storage LOCATION. `spark.table()` reads that table. `DESCRIBE DETAIL` shows the format and metadata; `DESCRIBE HISTORY` shows commits, operations and timestamps. Expected two rows, format delta, initial version normally 0. File counts and storage paths vary. Inspect the new table in Catalog Explorer; never edit its backing data files directly.

### Lab 7 – Correct a record and use time travel

**Scenario:** A branch informs us order 1 should be 1100.00, not 1000.00. The existing report must remain reproducible for audit.

~~~python
spark.sql(f"UPDATE {T_DEMO} SET amount = 1100.00 WHERE order_id = 1")
current = spark.table(T_DEMO)
previous = spark.sql(f"SELECT * FROM {T_DEMO} VERSION AS OF {base_version}")
display(current.orderBy("order_id"))
display(previous.orderBy("order_id"))
assert current.filter("order_id = 1").first()["amount"] == Decimal("1100.00")
assert previous.filter("order_id = 1").first()["amount"] == Decimal("1000.00")
display(spark.sql(f"DESCRIBE HISTORY {T_DEMO}").select("version", "timestamp", "operation"))
~~~

`UPDATE ... WHERE` corrects only the target order; always use a precise condition. `VERSION AS OF` reads the snapshot at the recorded earlier version, without reverting the current table. Expected current 1100.00, old 1000.00; order 2 unchanged. The transaction history shows an UPDATE. In real pipelines, `MERGE INTO` can implement upserts from a deduplicated incremental batch; INSERT, UPDATE and DELETE have different business purposes. Do not use history alone as an unlimited audit-retention policy.

### Lab 8 – Schema enforcement versus schema evolution

**Scenario:** A new source sends `payment_method`. Before accepting a new column, test how Delta protects the existing table contract.

~~~python
incoming = spark.createDataFrame([(3, "Pune", Decimal("250.00"), "UPI")], demo_schema + ", payment_method STRING")
before_count = spark.table(T_DEMO).count()
rejected = False
try:
    incoming.write.format("delta").mode("append").option("mergeSchema", "false").saveAsTable(T_DEMO)
except Exception as exc:
    if "schema" not in str(exc).lower():
        raise
    rejected = True
    print("Expected schema enforcement error:", str(exc)[:600])
assert rejected, "Expected schema mismatch; stop and inspect table settings"
assert spark.table(T_DEMO).count() == before_count
assert "payment_method" not in spark.table(T_DEMO).columns
~~~

`append` requests new rows rather than replacement. `mergeSchema=false` disables schema expansion for this write. `try/except` demonstrates the expected mismatch without hiding unrelated errors. Expected a caught schema mismatch; two rows and the original three columns remain. This illustrates atomic rejection of an incompatible write; schema checks are not a replacement for data-quality rules.

~~~python
incoming.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(T_DEMO)
evolved = spark.table(T_DEMO)
evolved.printSchema()
display(evolved.orderBy("order_id"))
assert evolved.count() == 3
assert evolved.filter("order_id = 3").first()["payment_method"] == "UPI"
assert evolved.filter(F.col("payment_method").isNull()).count() == 2
display(spark.sql(f"DESCRIBE HISTORY {T_DEMO}").select("version", "operation"))
~~~

`mergeSchema=true` explicitly permits compatible additive schema evolution for this write. The new row has UPI and the original records have NULL. Expected three rows with four columns. Do not enable blanket evolution; review contracts and downstream requirements. Changing a column's type or renaming it is not the same as adding a nullable column and may require other migration steps.

### Lab 9 – Implement Bronze, Silver and Gold using Module 5

The medallion pattern separates responsibilities, not necessarily three physical storage accounts. **Bronze** keeps source fidelity and lineage. **Silver** applies business rules and standardisation. **Gold** shapes trusted data for business reporting. Invalid records go to a quarantine table; they are not silently discarded.

~~~text
Module 5 numbered raw CSV (10)
              |
              v
Bronze Delta (10 raw records + lineage)
              |
              +-- Module 5 PySpark validation results --+
              v                                         v
Silver Delta (4 accepted)                   Quarantine Delta (6 rejected)
              |
              v
Gold Delta (completed orders grouped by city)
     Delhi: 1200 | Mumbai: 500 | total: 1700
~~~

In this lab we reuse the validation logic already executed in Module 5 rather than teaching it twice. The clean and reject Parquet outputs are the inputs to the Silver publication step. A production design would run that transformation directly from Bronze, orchestrate dependencies and validate batch consistency before publishing.

#### Bronze – ingest and preserve source values

~~~python
raw_path = M5 / "input" / "branch_numbered.csv"
raw_schema = "source_record_no LONG, order_id STRING, customer_id STRING, amount STRING, status STRING"
raw = spark.read.schema(raw_schema).option("header", True).option("enforceSchema", False).csv(str(raw_path))
assert raw.count() == 10
assert raw.select("source_record_no").distinct().count() == 10
bronze = (raw.withColumn("source_file", F.lit(str(raw_path)))
          .withColumn("ingest_run", F.lit(RUN_ID))
          .withColumn("ingested_at", F.current_timestamp()))
bronze.write.format("delta").mode("errorifexists").saveAsTable(T_BRONZE)
display(spark.table(T_BRONZE).orderBy("source_record_no"))
~~~

Source business columns remain strings (including malformed amounts); CSV parsing may represent an empty field as NULL, but the original file remains unchanged in the volume. `withColumn()` adds lineage; `lit()` sets a constant; `current_timestamp()` captures ingestion time. Expected 10 rows, distinct source record numbers. Do not filter out bad rows in Bronze.

#### Silver and quarantine – publish validated results

~~~python
clean = spark.read.parquet(str(M5 / "output" / "branch_clean"))
rejected_rows = spark.read.parquet(str(M5 / "output" / "branch_rejected"))
clean_ids = {r["source_record_no"] for r in clean.select("source_record_no").collect()}
reject_ids = {r["source_record_no"] for r in rejected_rows.select("source_record_no").collect()}
raw_ids = {r["source_record_no"] for r in raw.select("source_record_no").collect()}
assert clean.count() == 4 and rejected_rows.count() == 6
assert clean_ids == {1, 2, 9, 10} and reject_ids == {3, 4, 5, 6, 7, 8}
assert not (clean_ids & reject_ids) and (clean_ids | reject_ids) == raw_ids
clean.withColumn("ingest_run", F.lit(RUN_ID)).write.format("delta").mode("errorifexists").saveAsTable(T_SILVER)
rejected_rows.withColumn("ingest_run", F.lit(RUN_ID)).write.format("delta").mode("errorifexists").saveAsTable(T_REJECT)
display(spark.table(T_SILVER).orderBy("source_record_no"))
display(spark.table(T_REJECT).groupBy("reason").count().orderBy("reason"))
~~~

`read.parquet` loads the typed output from Module 5. `collect()` transfers only these tiny sets of known source IDs; for large data, use distributed joins and count checks. Set intersection `&` and union `|` verify every raw record is accounted for once. Expected 4 accepted, 6 rejected: INVALID_AMOUNT (3), UNKNOWN_CUSTOMER (1), DUPLICATE_ORDER_ID (1), INVALID_STATUS (1). Each output table has a separate commit. Quarantine retains issues for remediation; do not publish malformed revenue.

#### Gold – completed revenue by city

~~~python
silver = spark.table(T_SILVER)
gold = (silver.filter(F.col("status") == "COMPLETED").groupBy("city")
        .agg(F.count("*").alias("completed_orders"), F.sum("amount").alias("revenue_inr")))
expected = spark.read.parquet(str(M5 / "output" / "branch_city_sales"))
fields = ["city", "completed_orders", "revenue_inr"]
assert gold.select(*fields).exceptAll(expected.select(*fields)).count() == 0
assert expected.select(*fields).exceptAll(gold.select(*fields)).count() == 0
assert gold.agg(F.sum("revenue_inr")).first()[0] == Decimal("1700.00")
gold.write.format("delta").mode("errorifexists").saveAsTable(T_GOLD)
display(spark.sql(f"SELECT * FROM {T_GOLD} ORDER BY city"))
~~~

`filter` selects completed orders, `groupBy` forms city groups and `agg` calculates metrics. `exceptAll` compares actual rows in both directions (including duplicates); selecting columns in matching order matters. Expected:

| city | completed_orders | revenue_inr |
|---|---:|---:|
| Delhi | 1 | 1200.00 |
| Mumbai | 1 | 500.00 |
| Total | 2 | 1700.00 |

Pune has no completed branch order and does not appear in this grouping. Pending and cancelled orders are retained in Silver but excluded from this revenue report. The earlier Oracle/target analysis is a different dataset; its completed revenue is 5500.00 and must not be added to this number as if it were the same batch.

~~~python
planning = spark.read.parquet(str(M5 / "output" / "city_targets"))
display(planning.orderBy("city"))
for label, name in [("Bronze", T_BRONZE), ("Silver", T_SILVER), ("Quarantine", T_REJECT), ("Gold", T_GOLD)]:
    print(label, spark.table(name).count(), name)
~~~

Expected Bronze 10, Silver 4, Quarantine 6, Gold 2. The separate planning data shows three cities. Inspect the four managed Delta tables and their schemas in Catalog Explorer. Managed storage is governed by Unity Catalog; no custom external location or storage credential creation is necessary. In industry, external tables can be appropriate when an existing ADLS location must remain externally managed.

### Lab 10 – Jobs and Workflows (Lakeflow Jobs)

So far you ran notebook cells manually. Real pipelines must run daily, handle failures and prevent reports from publishing if validation fails. Jobs coordinate execution, logs, retries and dependencies. A task can be a notebook, SQL task or other supported workload.

~~~text
Daily order batch -> ingest_bronze -> validate_silver -> publish_gold
                                        |
                                        +-- quarantine + quality checks
If validation fails, Gold task must not run.
~~~

**Trainer walkthrough (no scheduled resources required):** open Jobs & Pipelines / Lakeflow Jobs, inspect Create Job, task type Notebook, notebook path, compute, dependency, parameters, retry settings and trigger. Describe the three tasks above; the current Part B notebook is a manual walkthrough, not three deployed job tasks. Do not schedule it: each fresh run creates new tables. For an optional approved real run:

1. Create a new Python notebook named **Module_06_Job_Demo** as in Lab 2. Add one cell containing `print("Job demo")` and `print(spark.range(5).count())`. Run it interactively first (expected 5).
2. Open **Jobs & Pipelines** > Create > Job. Name it **retail-job-demo-<participant>**.
3. In Tasks, choose Add task; Task name `verify_spark`, Type Notebook, Source Workspace, browse to the notebook just created. Select only an authorised existing compute option or approved serverless. Save the task.
4. In job settings, keep Trigger unset (no automatic schedule). Select **Run now**, open the new run, click the task and inspect output, state and duration. Expected Successful and row count 5.
5. If you want to illustrate dependency, add a second task with a different key, select the same tiny notebook and choose Depends on > verify_spark. Save; observe the graph. Run only if the trainer permits.
6. Keep the job unscheduled; review its use of compute. No new classic compute or warehouse should be created just for this demo. Delete the demo job or leave it unscheduled per trainer instruction. A production job would pass a stable batch ID, implement idempotent writes (e.g. deduplication and MERGE), alerts and quality checks, and publish only after validation. Azure Data Factory can orchestrate cross-service pipelines later; it is not needed here.

### Troubleshooting and cleanup

| Symptom | Resolution |
|---|---|
| Azure subscription/trial ineligible | Ask organiser for approved workspace; do not upgrade or remove spending limit without approval. |
| Compute quota or serverless unavailable | Use an existing permitted compatible compute; check quota and region with administrator. |
| `spark` undefined | Create a Python notebook in Databricks and connect compute. Do not install local Spark. |
| Catalog/schema/volume missing | Set the trainer's exact names; create only with authorisation; check managed storage and privileges. |
| `/Volumes` access denied | Check Unity Catalog permissions and supported compute environment. |
| Module 5 file missing | Complete Module 5 with same ROOT; do not fabricate missing inputs. |
| Table already exists | Start a fresh Part B run from configuration cell to generate new names; do not drop unrelated tables. |
| Schema mismatch in Lab 8 | Expected for the first write only; inspect the exception and count. If other write fails, check permissions and schema. |
| Time travel unavailable | Inspect history and retention; do not run VACUUM. |
| Incorrect revenue | Check statuses, decimal values and source IDs; keep Oracle planning revenue separate. |

**End of lab:** retain Module 4/5 files and needed Delta outputs for subsequent modules. Stop classic compute or end serverless work; do not create a schedule. Review expenses/remaining credits. Old uniquely named Module 6 tables consume storage; the trainer may remove only identified disposable training tables after confirming no later exercise needs them. Do not delete the schema/volume or other participants' data. If the Azure VM from Modules 1–3 is unused, deallocate it separately as appropriate.

## References (official documentation)

- [Azure Databricks trial eligibility](https://learn.microsoft.com/azure/databricks/getting-started/free-trial)
- [Unity Catalog volumes](https://learn.microsoft.com/azure/databricks/data-governance/unity-catalog/create-volumes)
- [Databricks notebooks](https://learn.microsoft.com/azure/databricks/notebooks/)
- [Delta Lake](https://learn.microsoft.com/azure/databricks/delta/)
- [Delta table history](https://learn.microsoft.com/azure/databricks/delta/history)
- [Medallion architecture](https://learn.microsoft.com/azure/databricks/lakehouse/medallion)
- [Lakeflow Jobs](https://learn.microsoft.com/azure/databricks/jobs/)
