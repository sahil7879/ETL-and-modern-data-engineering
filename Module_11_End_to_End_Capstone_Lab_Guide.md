# Module 11 – End-to-End Modern Cloud Sales Data Pipeline

**Participant capstone | Day 3 | Azure Data Factory + ADLS Gen2 + Databricks + dbt Core**

## 1. Business objective and resources

Build a simplified sales pipeline for the retailer using the expanded Azure SQL source: 100 raw transactions and 19 customers, including the original ten branch records. The pipeline must produce trustworthy completed revenue, retain invalid input for remediation, and show dependencies and failure handling. Reuse Module 9 ADF, ADLS and governed landing volume plus Module 6 compute. No additional VM or storage account beyond those already created is needed. Reuse the managed Azure SQL source from Module 9; restart the original Ubuntu VM only if needed for dbt Core, with Oracle stopped.

~~~text
Azure SQL Database (branch + customer tables)
                     |
ADF Copy: SQL queries -> ADLS landing (two CSV files)
                     |
            ADF Databricks Notebook activities
                     |
           Databricks task 1: Bronze Delta (100)
                     |
           Databricks task 2: validate/transform
                  /             \
         Quarantine (6)       Silver (94) + quality gate
                                |
           Databricks task 3: Gold city report (5 rows, 12500)
                                |
                         Analytics consumption

dbt: SQL models from Silver -> tested analytical mart -> Power BI Desktop
(if approved SQL warehouse available; use documented local fallback otherwise).
~~~

The diagram shows the SQL route. The file and optional Oracle routes retain the original 10 orders/4 customers; choose matching source_kind. Use a fresh batch if switching from the older SQL dataset.

This capstone uses ADF as the practical workflow orchestrator and processes the two ADF-copied files through the Unity Catalog external landing volume in Databricks. If direct integration lacks permission or classic compute, use the explicit manual fallback in Module 9; do not claim a connected run. dbt can query the actual Silver Delta table through an approved Databricks SQL warehouse to build a tested analytical mart, then Power BI Desktop can consume it. If SQL warehouse access is unavailable, use the local DuckDB fixture and export Databricks Gold for Power BI; this is not a connected dbt stage. Airflow is a separate optional exercise and never required for this capstone.

| Prerequisite | Where created | What to check |
|---|---|---|
| Workspace, compute, catalog/schema/volume | Module 6A | Workspace and approved compute work |
| Azure SQL source | Module 9 Lab 7 | retail_source with dbo.BranchRaw (100) and dbo.Customers (19) |
| Customer reference | Module 9 | ADF-copied `customers.csv` in SQL landing batch |
| Raw branch file | Module 9 | ADF-copied `branch_numbered.csv` in landing batch |
| Curated reconciliation reference | Module 5 | four accepted and six reject rows for the original ten-record subset |
| dbt project | Module 8 VM | `~/retail-dbt`, dev target working |
| ADF | Module 9 | pl_retail_sql (primary), pl_retail_copy (fallback), ls_retail_adls, approved linked service |
| ADLS/Unity Catalog | Module 9 | incoming, landing, external volume adf_landing_participant01 or manual landing upload |

## Lab 1 – Create three notebooks manually

1. Open the approved Databricks workspace and navigate to Workspace > Retail-Data-Engineering. Create a folder **Capstone** (Create/New > Folder).
2. In Capstone, Create/New > Notebook; name **01_Ingest_Bronze**, choose Python. Repeat to create **02_Validate_Silver** and **03_Publish_Gold**. Connect each to the same approved compute. Do not import a file or create a new cluster.
3. Each notebook has its own Python process/session; variables from a prior notebook are not assumed available. Add the common configuration below as the **first code cell in all three**. Edit default values in all three cells to the exact assigned catalog and participant ID. Run with Shift+Enter. The `batch_id` defaults to `class01`; use a new batch ID for an independent run and the same one in all three tasks. Only use your assigned training namespace.

~~~python
from pathlib import Path
from decimal import Decimal
from pyspark.sql import functions as F, Window
import re

dbutils.widgets.text("catalog", spark.sql("SELECT current_catalog()").first()[0])
dbutils.widgets.text("schema", "retail_training")
dbutils.widgets.text("volume", "training_files")
dbutils.widgets.text("participant", "participant01")
dbutils.widgets.text("batch_id", "class01")
dbutils.widgets.text("simulate_failure", "false")
dbutils.widgets.text("landing_volume", "adf_landing_participant01")
dbutils.widgets.text("source_mode", "adf")
dbutils.widgets.text("source_kind", "sql")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = dbutils.widgets.get("volume")
PARTICIPANT = dbutils.widgets.get("participant")
BATCH = dbutils.widgets.get("batch_id")
LANDING_VOLUME = dbutils.widgets.get("landing_volume")
SOURCE_MODE = dbutils.widgets.get("source_mode")
SOURCE_KIND = dbutils.widgets.get("source_kind")
assert SOURCE_KIND in {"sql", "oracle", "files"}
IS_SQL = SOURCE_KIND == "sql"
EXPECTED_RAW = 100 if IS_SQL else 10
EXPECTED_CUSTOMERS = 19 if IS_SQL else 4
EXPECTED_ACCEPTED = 94 if IS_SQL else 4
EXPECTED_REPORT = [
    ("Delhi", 19, Decimal("3000.00")),
    ("Mumbai", 19, Decimal("2480.00")),
    ("Pune", 18, Decimal("2160.00")),
    ("Bengaluru", 18, Decimal("2340.00")),
    ("Hyderabad", 18, Decimal("2520.00")),
] if IS_SQL else [
    ("Delhi", 1, Decimal("1200.00")),
    ("Mumbai", 1, Decimal("500.00")),
]
EXPECTED_REVENUE = sum(row[2] for row in EXPECTED_REPORT)
for v in (CATALOG, SCHEMA, VOLUME, PARTICIPANT, BATCH, LANDING_VOLUME):
    assert re.fullmatch(r"[A-Za-z0-9_-]{1,60}", v), "Use assigned simple identifiers"
assert CATALOG.lower() not in {"samples", "system", "hive_metastore"}
ROOT = Path(f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{PARTICIPANT}/retail_training")
assert SOURCE_MODE in {"adf", "manual_landing"}, "Choose copied file path"
LANDING_ROOT = (Path(f"/Volumes/{CATALOG}/{SCHEMA}/{LANDING_VOLUME}/{BATCH}")
                if SOURCE_MODE == "adf" else ROOT / "module11/adf_landing" / BATCH)
PREFIX = "m11_" + PARTICIPANT.replace("-", "_").lower() + "_" + BATCH.replace("-", "_").lower()
def t(suffix):
    return f"`{CATALOG}`.`{SCHEMA}`.`{PREFIX}_{suffix}`"
BRONZE, SILVER, REJECT, GOLD = [t(s) for s in ("bronze", "silver", "quarantine", "gold")]
print("Batch:", BATCH, "root:", ROOT, "tables:", BRONZE, SILVER, REJECT, GOLD)
~~~

`dbutils.widgets.text` defines a notebook parameter and `get` reads it; UI widgets appear above the notebook. Set the same values in all three, including `simulate_failure=false`. ADF Notebook activity Base parameters supply these values. Set landing_volume to the assigned external volume and source_mode to adf for live ADLS reads. Choose source_kind=sql when using pl_retail_sql; oracle for the optional direct Oracle pipeline; files for the file-copy fallback (customers.json). In fallback, download both copies from the ADF landing container for that batch and upload them to the existing managed volume at ROOT/module11/adf_landing/<batch>; choose manual_landing. If the external volume works but ADF cannot invoke notebooks, use adf mode and run notebooks in order interactively. Never silently switch to earlier module files. `t` constructs fully qualified, participant-and-batch-specific table names. Writes below intentionally overwrite only those four dedicated training tables for a full-batch replay, never other modules' outputs. This demonstrates bounded idempotence; do not use the pattern on production tables or allow overlapping runs of the same batch. A shared participant ID is not security isolation: use assigned permissions. Check printed table names before continuing.

## Lab 2 – Notebook 01_Ingest_Bronze

Add a second Python cell to this notebook only. Ingest all numbered raw CSV records (100 for SQL, 10 for file/Oracle) with schema and lineage. Retain malformed input as strings and preserve the original copied file in the landing volume.

~~~python
source = LANDING_ROOT / "branch_numbered.csv"
assert source.exists(), "Complete Module 9 ADF copy for this batch and check landing path"
raw_schema = "source_record_no LONG, order_id STRING, customer_id STRING, amount STRING, status STRING"
raw = (spark.read.schema(raw_schema).option("header", True).option("enforceSchema", False).option("mode", "FAILFAST").csv(str(source)))
assert raw.count() == EXPECTED_RAW and raw.select("source_record_no").distinct().count() == EXPECTED_RAW
assert raw.filter((F.col("source_record_no") < 1) | (F.col("source_record_no") > EXPECTED_RAW)).count() == 0
bronze = raw.withColumn("source_file", F.lit(str(source))).withColumn("batch_id", F.lit(BATCH)).withColumn("ingested_at", F.current_timestamp())
bronze.write.format("delta").mode("overwrite").saveAsTable(BRONZE)
display(spark.table(BRONZE).orderBy("source_record_no"))
~~~

`FAILFAST` fails malformed CSV structure, not semantic errors in string amounts. Source record number identifies each physical record. `overwrite` atomically replaces this batch's dedicated Bronze table, making reprocessing produce the same record content (timestamps may change). Expected 100 rows for SQL or 10 for file/Oracle. In Catalog Explorer inspect matching table. Do not alter original source.

## Lab 3 – Notebook 02_Validate_Silver

After the common config, add the following cells only to notebook 02. Read the persisted Bronze table and look up customers; we recompute business rules, not simply copy the Module 5 clean file.

~~~python
bronze = spark.table(BRONZE)
if SOURCE_KIND in {"sql", "oracle"}:
    customers = spark.read.schema("customer_id LONG, city STRING").option("header", True).option("enforceSchema", False).csv(str(LANDING_ROOT / "customers.csv"))
else:
    customers = spark.read.schema("customer_id LONG, city STRING").option("multiLine", True).json(str(LANDING_ROOT / "customers.json"))
assert bronze.count() == EXPECTED_RAW and customers.count() == EXPECTED_CUSTOMERS
assert customers.select("customer_id").distinct().count() == EXPECTED_CUSTOMERS
typed = (bronze.withColumn("order_key", F.expr("try_cast(trim(order_id) AS BIGINT)"))
         .withColumn("customer_key", F.expr("try_cast(trim(customer_id) AS BIGINT)"))
         .withColumn("amount_value", F.expr("try_cast(trim(amount) AS DECIMAL(10,2))"))
         .withColumn("status_value", F.upper(F.trim("status"))))
lookup = customers.select(F.col("customer_id").alias("customer_key"), F.col("city").alias("lookup_city"))
enriched = typed.join(lookup, "customer_key", "left")
id_ok = (F.trim("order_id").rlike(r"^[0-9]+$") & F.trim("customer_id").rlike(r"^[0-9]+$")
         & F.col("order_key").isNotNull() & (F.col("order_key") > 0)
         & F.col("customer_key").isNotNull() & (F.col("customer_key") > 0))
amount_ok = (F.col("amount_value") > 0) & F.trim("amount").rlike(r"^[0-9]+(?:\.[0-9]{1,2})?$")
status_ok = F.col("status_value").isin("COMPLETED", "PENDING", "CANCELLED")
classified = enriched.withColumn("reason",
    F.when(~F.coalesce(id_ok, F.lit(False)), "INVALID_ID")
     .when(~F.coalesce(amount_ok, F.lit(False)), "INVALID_AMOUNT")
     .when(~F.coalesce(status_ok, F.lit(False)), "INVALID_STATUS")
     .when(F.col("lookup_city").isNull(), "UNKNOWN_CUSTOMER")
     .otherwise(F.lit(None).cast("string")))
display(classified.select("source_record_no", "order_id", "amount", "status", "reason").orderBy("source_record_no"))
~~~

`try_cast` handles malformed input; `rlike` checks a nonnegative numeric string up to two decimal places and `amount_value > 0` excludes zero, null and negative amounts. Precedence matches Module 5 for this fixture. `left` lookup preserves every record. Do not deduplicate invalid records first: the first *valid* occurrence should win.

~~~python
eligible = classified.filter(F.col("reason").isNull())
ranked = eligible.withColumn("rn", F.row_number().over(Window.partitionBy("order_key").orderBy("source_record_no")))
reject_cols = ["source_record_no", "order_id", "customer_id", "amount", "status", "reason"]
rejected = classified.filter(F.col("reason").isNotNull()).select(*reject_cols).unionByName(
    ranked.filter("rn > 1").withColumn("reason", F.lit("DUPLICATE_ORDER_ID")).select(*reject_cols))
clean = ranked.filter("rn = 1").select("source_record_no", F.col("order_key").alias("order_id"), F.col("customer_key").alias("customer_id"), F.col("amount_value").alias("amount"), F.col("status_value").alias("status"), F.col("lookup_city").alias("city"))
decisions = clean.select("source_record_no").unionByName(rejected.select("source_record_no"))
assert decisions.count() == EXPECTED_RAW and decisions.distinct().count() == EXPECTED_RAW
assert decisions.exceptAll(bronze.select("source_record_no")).count() == 0
assert bronze.select("source_record_no").exceptAll(decisions).count() == 0
assert clean.count() == EXPECTED_ACCEPTED and rejected.count() == 6
assert clean.select("order_id").distinct().count() == EXPECTED_ACCEPTED
display(clean.orderBy("source_record_no")); display(rejected.orderBy("source_record_no"))
~~~

`row_number` ranks duplicate valid IDs by deterministic source ordinal. `unionByName` combines invalid rows with duplicate rejects. Expected accepted 1,2,9,10 plus 11–100 for SQL; rejected 3,4,5,6,7,8. Compare original records to Module 5 and verify generated SQL records independently.

~~~python
reference = spark.read.parquet(str(ROOT / "module5/output/branch_clean"))
reference_reject = spark.read.parquet(str(ROOT / "module5/output/branch_rejected"))
# Accepted records must match all typed fields. Reconcile reject decisions
# by source identity and reason, not transport-specific empty vs NULL raw formatting.
for actual, expected, fields in ((clean.filter(F.col("source_record_no") <= 10), reference, reference.columns),
                                 (rejected, reference_reject, ["source_record_no", "order_id", "reason"])):
    assert actual.select(*fields).exceptAll(expected.select(*fields)).count() == 0
    assert expected.select(*fields).exceptAll(actual.select(*fields)).count() == 0
if IS_SQL:
    cities = ["Delhi", "Mumbai", "Pune", "Bengaluru", "Hyderabad"]
    extra_rows = [(10+n, 400+n, 5+(n-1)%15, Decimal(100+10*((n-1)%5)),
                   "COMPLETED", cities[(n-1)%5]) for n in range(1, 91)]
    expected_extra = spark.createDataFrame(extra_rows, clean.schema)
    actual_extra = clean.filter(F.col("source_record_no") > 10)
    assert actual_extra.exceptAll(expected_extra).count() == 0
    assert expected_extra.exceptAll(actual_extra).count() == 0
rejected.withColumn("batch_id", F.lit(BATCH)).write.format("delta").mode("overwrite").saveAsTable(REJECT)
if dbutils.widgets.get("simulate_failure").lower() == "true":
    raise ValueError("Simulated invalid input: quality gate blocks Silver and Gold")
clean.withColumn("batch_id", F.lit(BATCH)).write.format("delta").mode("overwrite").saveAsTable(SILVER)
print("QUALITY_GATE_PASS", f"accepted={EXPECTED_ACCEPTED} rejected=6")
~~~

Reference comparison tests the original accepted typed values exactly, validates all additional generated SQL records and reconciles rejected source IDs/reasons in both directions, preserving multiplicity. Oracle/Azure SQL CSV transport may represent missing text as NULL or an empty field; preserve the landed raw data and do not reject the whole migration just for that representation. This matches Module 5's decision parity contract. Publish quarantine then gate Silver publication. The simulated failure is deliberate and affects only this batch. Existing previous outputs are not silently deleted. A production publish protocol should use batch status and transactional consistency across data products; separate table writes are not a single transaction.

## Lab 4 – Notebook 03_Publish_Gold

Add the following cell after common config in notebook 03 only. Run only after task 02 succeeds. Aggregate and compare the report before publishing. No data in other tables is modified.

~~~python
silver = spark.table(SILVER)
quarantine = spark.table(REJECT)
assert silver.count() == EXPECTED_ACCEPTED and quarantine.count() == 6
gold = silver.filter(F.col("status") == "COMPLETED").groupBy("city").agg(F.count("*").alias("completed_orders"), F.sum("amount").alias("revenue_inr"))
reference = spark.createDataFrame(EXPECTED_REPORT, gold.schema)
fields = ["city", "completed_orders", "revenue_inr"]
assert gold.select(*fields).exceptAll(reference.select(*fields)).count() == 0
assert reference.select(*fields).exceptAll(gold.select(*fields)).count() == 0
assert gold.agg(F.sum("revenue_inr")).first()[0] == EXPECTED_REVENUE
gold.withColumn("batch_id", F.lit(BATCH)).withColumn("published_at", F.current_timestamp()).write.format("delta").mode("overwrite").saveAsTable(GOLD)
display(spark.sql(f"SELECT * FROM {GOLD} ORDER BY city"))
~~~

Expected SQL: five cities (Delhi 3000, Mumbai 2480, Pune 2160, Bengaluru 2340, Hyderabad 2520), total 12500. File/Oracle: Delhi 1200 and Mumbai 500, total 1700. Catalog Explorer > assigned catalog > retail_training > your batch's Gold table: view Sample Data, schema and history (if offered). Use the same measure definition as dbt and Module 7. No false claim of source integration: the Module 8 seed is an identical synthetic subset, not a live connection to this Delta table on the local path.

## Lab 5 – Create the ADF capstone pipeline from scratch

**Choose one orchestration route before building:** in a serverless-only workspace use the ADF Databricks Job activity in Lab 6 when supported (create the base pipeline and copy_landing in step 1, then configure the Job instead of steps 2–6). Otherwise use the three separate Notebook activities below with approved classic compute. Do not run both chains. If neither is permitted, run only the ADF copy and the notebooks manually with the correct landing source. No recurring trigger and no extra cluster needed.

1. In Azure Portal open the Module 9 factory > Launch Studio. Author > + > Pipeline, name **pl_retail_capstone**. Add pipeline String parameters (replace sample assigned defaults):

| Parameter | Example default |
|---|---|
| p_participant | participant01 |
| p_batch | class01 |
| p_catalog | your exact writable UC catalog |
| p_schema | retail_training |
| p_volume | training_files |
| p_landing_volume | adf_landing_participant01 |
| p_simulate_failure | false |
| p_source_kind | sql |

Use only safe participant/source IDs as established in Module 9. Check p_catalog is not a placeholder. Add an **Execute Pipeline** activity named copy_landing, Settings > Invoked pipeline **pl_retail_sql** (recommended Azure SQL source), Wait on completion checked, pass p_participant = @pipeline().parameters.p_participant and p_batch = @pipeline().parameters.p_batch. Do not pass p_files to this SQL pipeline. For optional Oracle choose pl_retail_oracle and p_source_kind=oracle. For file fallback choose pl_retail_copy with the same parameters plus p_files = @createArray('branch_numbered.csv','customers.json') and p_source_kind=files. Wait ensures both files are copied before Spark reads them.

2. Drag Azure Databricks Notebook activity to canvas, name ingest_bronze, connect green Success from copy_landing. Select Azure Databricks linked service ls_retail_databricks. Settings > Notebook path browse Capstone/01_Ingest_Bronze. Under Base parameters add the following exact mappings using dynamic content:

| Notebook name | Value |
|---|---|
| catalog | @pipeline().parameters.p_catalog |
| schema | @pipeline().parameters.p_schema |
| volume | @pipeline().parameters.p_volume |
| participant | @pipeline().parameters.p_participant |
| batch_id | @pipeline().parameters.p_batch |
| landing_volume | @pipeline().parameters.p_landing_volume |
| source_mode | adf (literal) |
| source_kind | @pipeline().parameters.p_source_kind |
| simulate_failure | @pipeline().parameters.p_simulate_failure |

3. Add second Notebook activity validate_silver, same linked service and parameter names/values, full path Capstone/02_Validate_Silver. Connect green Success of ingest_bronze. Add third Notebook activity publish_gold, full path Capstone/03_Publish_Gold, same parameters and link, green Success from validate_silver. Make sure it is not connected by Completion or Failure. Set reasonable timeout and retry policy (e.g. zero retries for this deterministic training gate, retries only for transient failures). Pipeline settings concurrency 1 where available, do not start concurrent runs of the same batch. No trigger schedule.

~~~text
copy_landing -> ingest_bronze -> validate_silver -> publish_gold
                success only    success only      success only
~~~

4. Select Validate, then Publish all. Trigger now once with p_simulate_failure=false, batch class01 and actual parameter values. Monitor > Pipeline runs > pl_retail_capstone run ID. Inspect Execute Pipeline output and nested copy activity results, then each Notebook activity status/output; open the Databricks run link if available. Expect all four activities successful. In Catalog Explorer inspect four Delta tables for the batch. SQL: Bronze=100, Silver=94, Quarantine=6, Gold=5, revenue 12500 INR. File/Oracle: 10/4/6/2, revenue 1700 INR. Copy → Delta is an actual end-to-end connection only if the notebook reads the ADF external volume.

5. For intentional failure create a new p_batch=failure01, set p_simulate_failure=true. Trigger manually. Copy and Bronze succeed, Silver validation fails after quarantine and Gold must be skipped/blocked. Monitor failure error; inspect quarantine. Confirm fresh failure01 has no Gold table (old successful batches remain). Trigger new run with same failure01 and false after fixing flag. Verify recovery. Never leave a recurring trigger active. This is a simulation of a deterministic gate; automatic retries do not fix invalid data.

6. If live Notebook activity unavailable, run pl_retail_sql (or approved source fallback) in ADF with the relevant batch and check both landing files. If UC external volume works, manually run notebook 01 -> 02 -> 03 with source_mode=adf and same parameters; otherwise download ADF copies and upload to the exact managed-volume fallback path per Module 9 and set source_mode=manual_landing. Do not run notebook 03 if 02 fails. Record manual fallback in acceptance checklist. In this fallback ADF orchestrates file ingestion only, not the notebook steps.

## Lab 6 – Build and validate the dbt analytical mart

dbt is the SQL modelling stage, not merely a validator. The recommended connected route reads the actual capstone Silver table through the dbt-databricks adapter and an approved SQL warehouse, and builds the final analytical mart. The existing VM can be restarted for dbt Core in a Python venv; Docker is not needed (keep Oracle stopped). Alternatively configure the managed Databricks dbt Job task below, and use ADF Job activity to orchestrate the entire Spark + dbt sequence. If warehouse unavailable, the local DuckDB path is a distinct low-cost demonstration.

### Connected dbt project: read the actual Delta Silver table

1. In Catalog Explorer identify the actual capstone Silver name printed by the notebook (e.g. `m11_participant01_class01_silver`). In a writable designated dbt schema (Module 8, e.g. dbt_participant01) create the separate SQL model target. Choose approved SQL warehouse, record hostname and HTTP path as Module 8. If using CLI on the existing VM, install dbt-databricks in the Module 8 venv, configure Module 8 cloud target/profile (use authorised short-lived auth or OAuth). Do not expose token. The profile name below matches Module 8.
2. Create a directory `~/retail-dbt-capstone` on the VM, then subdirectories `models` and `tests`. Use nano to create each following file (Ctrl+O, Enter, Ctrl+X). For managed Job path, create a Workspace folder **retail-dbt-capstone**, nested folders models/tests, then manually create the files of identical names/content using Workspace > Create > File. Do not import a project or store credentials. No dbt seed is needed; source is actual Silver.

`dbt_project.yml`

~~~yaml
name: retail_capstone
version: '1.0.0'
config-version: 2
profile: retail_analytics
model-paths: [models]
test-paths: [tests]
models:
  retail_capstone:
    +materialized: view
~~~

`models/sources.yml`

~~~yaml
version: 2
sources:
  - name: retail_silver
    database: "{{ var('source_catalog') }}"
    schema: "{{ var('source_schema') }}"
    tables:
      - name: branch_orders
        identifier: "{{ var('silver_table') }}"
~~~

`models/stg_branch_orders.sql`

~~~sql
select order_id, customer_id, city, amount, status
from {{ source('retail_silver', 'branch_orders') }}
~~~

`models/int_completed_orders.sql`

~~~sql
select order_id, customer_id, city, amount
from {{ ref('stg_branch_orders') }}
where status = 'COMPLETED'
~~~

`models/mart_city_sales.sql`

~~~sql
{{ config(materialized='table') }}
select city, count(*) as completed_orders, sum(amount) as revenue_inr
from {{ ref('int_completed_orders') }}
group by city
~~~

`models/schema.yml`

~~~yaml
version: 2
models:
  - name: stg_branch_orders
    columns:
      - name: order_id
        data_tests: [unique, not_null]
      - name: city
        data_tests: [not_null]
  - name: mart_city_sales
    columns:
      - name: city
        data_tests: [unique, not_null]
~~~

`tests/reconcile_sales.sql`

~~~sql
select 1 as mismatch
where (select coalesce(sum(revenue_inr),0) from {{ ref('mart_city_sales') }})
   <> (select coalesce(sum(amount),0) from {{ ref('int_completed_orders') }})
~~~

3. **CLI route**: in VM terminal `cd ~/retail-dbt-capstone`; activate existing `source ~/retail-dbt/.venv/bin/activate`; `export DBT_PROFILES_DIR="$HOME/retail-dbt/profiles"`. If using the cloud profile with a token, re-enter privately using `read -rs -p "Databricks token: " DBT_DATABRICKS_TOKEN; echo; export DBT_DATABRICKS_TOKEN` (it was unset at the end of Module 8). Run `dbt debug --target cloud` before building; if token was revoked, use approved new short-lived credential or OAuth. Use proper cloud target and variables referring to actual source, replacing placeholders:

~~~bash
dbt build --target cloud --vars '{"source_catalog":"YOUR_CATALOG","source_schema":"retail_training","silver_table":"m11_participant01_class01_silver"}'
dbt show --target cloud --select mart_city_sales --vars '{"source_catalog":"YOUR_CATALOG","source_schema":"retail_training","silver_table":"m11_participant01_class01_silver"}'
~~~

Expected five cities/12500 total for SQL (two cities/1700 for file/Oracle), and tests pass. No CSV seed / local mock source is used. Catalog Explorer verify actual target table `YOUR_CATALOG.dbt_participant01.mart_city_sales` according to your profile. If dbt is run manually following ADF success, it is connected to actual data but not automatically invoked by ADF.

### Managed dbt task and ADF Job activity (fully orchestrated alternative)

Where serverless Jobs and approved pro/serverless SQL warehouse are available, create a Databricks Job to run the three notebooks and dbt together. ADF's newer Databricks **Job** activity supports serverless jobs; do not confuse it with Notebook activity's existing classic cluster option.

1. Databricks Jobs & Pipelines > Create > Job **retail_capstone_job**. Create job parameters catalog, schema, volume, participant, batch_id, landing_volume, source_mode=adf, source_kind=sql, simulate_failure=false and silver_table = actual named source table. Add notebook tasks ingest_bronze, validate_silver, publish_gold with Success dependencies in that order. Select approved compute, serverless if available. Job parameters populate notebook widget/Base parameters; check values. Set maximum concurrent runs 1 and no schedule. Choose authorised Run As identity with UC/compute rights.
2. Add task **dbt_mart**, type dbt, depends on publish_gold (success). Source Workspace, select the manually created project directory above. SQL warehouse select approved serverless/pro warehouse, Warehouse catalog assigned catalog, Schema your dedicated dbt schema. CLI compute approved serverless or suitable job compute; select/pin tested dbt-databricks version. Job injects credentials for Run As; grant CAN USE on warehouse and source SELECT/target CREATE TABLE/MODIFY and USE catalog/schema. Remove seed and unnecessary default commands; add:

~~~text
dbt build --vars '{"source_catalog":"{{job.parameters.catalog}}","source_schema":"{{job.parameters.schema}}","silver_table":"{{job.parameters.silver_table}}"}'
~~~

3. In ADF configure linked service for Databricks Job (Serverless option if offered), identity as Module 9 with workspace/Job CAN MANAGE RUN (or appropriate permission), job Run As rights separated. In `pl_retail_capstone`, after copy_landing, use Azure Databricks **Job** activity `run_spark_and_dbt` *instead of* the three separate Notebook activities; do not execute both chains. Settings select job id and provide job parameters mapped from ADF pipeline parameters as in Lab 5, plus `silver_table` matching exact normalized table name (e.g. `@concat('m11_',toLower(replace(pipeline().parameters.p_participant,'-','_')),'_',toLower(replace(pipeline().parameters.p_batch,'-','_')),'_silver')`). Set `source_kind` = ADF p_source_kind; source_mode=adf. Validate, publish and trigger one approved run. ADF Monitor shows copy and Job status; Databricks Jobs run details show three notebook tasks plus dbt tests. If validate_silver fails, downstream Gold/dbt must not run. Use this alternative only if available and permitted; otherwise CLI route after ADF is fine for training. No automated Airflow task or new compute for this option unless approved.

### Local dbt fallback (when Databricks SQL is unavailable)

1. In Azure Portal start existing VM if needed; SSH with same key. Ensure Oracle is stopped when not in use. In VM terminal:

~~~bash
cd ~/retail-dbt
source .venv/bin/activate
export DBT_PROFILES_DIR="$PWD/profiles"
dbt debug --target dev
dbt seed --target dev
dbt build --target dev --select +mart_city_sales
dbt test --target dev
dbt show --target dev --select mart_city_sales
~~~

2. Expect staging four, intermediate two completed, mart two city rows, all tests pass, total 1700. Compare to the original Module 5 report, not the expanded Azure SQL Gold; review dbt lineage and docs from Module 8. This is a separate real local modelling demonstration, not ADF invocation. If trainer approved the cloud target, use Module 8 profile instructions; adapter/source must be configured to query the actual Silver table before claiming live ELT integration. Stop warehouse afterwards.
3. Compare ADF activity failure, Spark quality gate and dbt test failure. ADF coordinates and monitors; Spark rejects bad input; dbt verifies analytics models and implements downstream SQL business logic. Discuss how a production dbt job would be triggered after ADF/Spark success using approved orchestrator integration; no extra system required here. Airflow-only learners may follow the optional separate Airflow guide outside the main capstone.

## Lab 7 – Optional Power BI Desktop visualisation (trainer showcase)

On the Windows laptop install the latest supported Power BI Desktop from Microsoft Store or [official installation instructions](https://learn.microsoft.com/power-bi/fundamentals/desktop-get-the-desktop) if authorised and not already installed. Desktop is sufficient; no Power BI service publication, paid capacity, gateway or scheduled refresh is required. If connected dbt succeeded, use the actual dbt mart; otherwise use the Databricks Gold table.

1. In Databricks SQL Warehouses select the existing approved warehouse (if none exists, follow Module 8's optional warehouse creation steps only with trainer approval). Start it if needed and wait for Running. Verify your signed-in Power BI identity has CAN USE on the warehouse, USE CATALOG and USE SCHEMA on the target, and SELECT on the chosen Gold or dbt mart table. Open Connection details > copy Server hostname (without https://) and HTTP path. In Databricks SQL Editor first run SELECT against the actual fully qualified table and confirm five rows/12500 INR on SQL path, or two rows/1700 on fallback. In Power BI Desktop Home > Get Data > More > search Azure Databricks > Connect. Paste hostname and HTTP path, choose Import for this tiny dataset (DirectQuery keeps querying compute), authenticate with authorised Microsoft Entra sign-in where available. Select OK, choose Microsoft Entra ID > Sign in with the authorised account > Connect. In Navigator expand your assigned catalog > dedicated dbt schema > mart_city_sales (or retail_training > verified batch-specific Gold table). Tick the table, preview city, completed_orders, revenue_inr, then select Load. If cluster/warehouse connectivity unavailable, use Databricks table result Download CSV if enabled, or export the report rows to a CSV from notebook and download via Catalog Explorer; Power BI Home > Get Data > Text/CSV > Load. Identify it as a manual export rather than a live connection.
2. Report canvas: select Clustered column chart, X-axis city and Y-axis Sum of revenue_inr. Add a Card visual using Sum of revenue_inr (12500 SQL; 1700 fallback), second Card Sum of completed_orders (92 SQL; 2 fallback), and Table showing city, completed_orders and revenue_inr. Name chart Completed revenue by city; format revenue INR. Expected five SQL city totals as in Lab 4, or the two-city fallback. Save your local PBIX file. If using Databricks Gold batch table, don't include multiple runs or sum across duplicated batches. Stop SQL warehouse after Import and avoid refreshing if credit limited.
3. **Verify the end-to-end handoff from ADF.** Open ADF Studio > Monitor > Pipeline runs > pl_retail_capstone and confirm the latest approved run succeeded, including Databricks Gold publication (and dbt task if using the Job route). If dbt is manual, complete its build/test first; check the same batch's Silver/Gold or mart in Databricks. In Power BI Desktop choose Home > Refresh, wait for completion, and compare report totals to the selected source table. If using a new batch-specific Gold table, update the data source in Power Query or reconnect to that new table before refreshing; a refresh does not automatically change a table name. If the stable dbt mart is rebuilt from the new batch, refresh the existing mart connection instead. If using CSV fallback, export the verified result again and refresh the local CSV connection. Save the PBIX.

Power BI Desktop connects to Databricks, not directly to ADF. ADF orchestrates the data pipeline; a successful pipeline run does not automatically refresh a local Power BI report. Import is a snapshot until manually refreshed. ADF-triggered refresh of a published Power BI semantic model would require an approved Power BI Service deployment and authentication, and is a theoretical extension outside this trial-account lab. If Navigator is empty or the connection fails, check the correct Entra tenant/account, hostname, HTTP path, warehouse state, CAN USE and table SELECT/parent USE privileges; do not bypass access control. See the official [Power BI Desktop connector instructions](https://learn.microsoft.com/azure/databricks/partners/bi/power-bi/desktop).

## Acceptance and presentation checklist

| Check | Expected |
|---|---|
| Bronze records + unique source positions | 100 SQL; 10 fallback |
| Silver accepted records | 94 SQL; 4 fallback |
| Quarantine records | 6 |
| Gold city records | 5 SQL; 2 fallback |
| Revenue | 12500 INR SQL; 1700 INR fallback |
| Schema and lookup validation | All accepted rows conform; invalids retained |
| ADF dependency and failure test | Gold blocked when upstream fails (or manual fallback documented) |
| dbt | Connected SQL models/tests pass and display same metrics if approved; otherwise documented local fallback |
| Power BI (optional) | Five cities/92 completed/12500 SQL; two cities/2/1700 fallback |
| Production readiness | Least privilege, secrets, retry/backfill, alerts, lineage, cost and CI/CD plan |

Present the architecture diagram, table grain, actual display results, history, error/recovery demonstration and cost control. Keep the class VM and storage until the trainer confirms retention requirements. Stop any ADF triggers, check Monitor for active runs and end authorised debug activity, close SSH tunnels, stop warehouse/classic compute or end serverless activity. Retain landing files/connector until course cleanup; do not remove shared identity or workspace. Revoke temporary ADF-related permissions and tokens only after training owner confirms. In Azure Portal select VM > Stop (deallocate) and verify Stopped (deallocated). After final participant confirmation, clean only the disposable training resources created for this course; deleting the resource group or volume destroys all contained data and should only happen after export/approval. Review resource costs and revoke any temporary credentials.
