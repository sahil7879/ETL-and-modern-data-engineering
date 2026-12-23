# Module 10 – Data Quality, Cloud Pipelines and Modern Engineering Practices

**Participant lab guide | Azure Databricks + existing Azure VM | Day 3**

## 1. Scenario and setup

The retail business discovered duplicate orders, invalid monetary amounts and unknown customers. Publishing an inaccurate report can cause incorrect financial planning. The team's pipeline needs quality gates before consumption, a quarantine, lineage, idempotent reruns and operational controls. Reuse the existing workspace, approved compute, Unity Catalog volume and Module 5 files. No new cloud services are created in Module 10. Reuse the ADF and ADLS account from Module 9 to review real copy/activity runs. Dedicated streaming, alerting services and production CI/CD remain design topics.

1. In Databricks Workspace > Retail-Data-Engineering > Create/New > Notebook. Name **Module_10_Data_Quality**, default Python. Connect to your existing authorised compute.
2. In Catalog Explorer verify the volume and Module 5 output. Paste the Python blocks one at a time in new cells and run using Shift+Enter. Change the assigned variables exactly as before.

~~~python
from pathlib import Path
from decimal import Decimal
from uuid import uuid4
from pyspark.sql import functions as F
import re
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = "retail_training"
VOLUME = "training_files"
PARTICIPANT = "participant01"
for value in (CATALOG, SCHEMA, VOLUME, PARTICIPANT):
    assert re.fullmatch(r"[A-Za-z0-9_-]{1,80}", value)
assert CATALOG.lower() not in {"samples", "system", "hive_metastore"}
ROOT = Path(f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{PARTICIPANT}/retail_training")
M5 = ROOT / "module5"
raw = spark.read.schema("source_record_no LONG, order_id STRING, customer_id STRING, amount STRING, status STRING").option("header", True).option("enforceSchema", False).csv(str(M5 / "input/branch_numbered.csv"))
clean = spark.read.parquet(str(M5 / "output/branch_clean"))
reject = spark.read.parquet(str(M5 / "output/branch_rejected"))
print("Raw:", raw.count(), "Clean:", clean.count(), "Rejected:", reject.count())
~~~

Expected 10/4/6. Raw uses string business fields to keep malformed inputs visible; Silver is typed. The bounded dataset makes explicit validation easy.

## Lab 2 – Define quality dimensions and checks

| Dimension | Retail rule | Example failure |
|---|---|---|
| Completeness | order ID, customer ID, amount present | missing amount |
| Validity | positive decimal money, allowed status | -50, abc, SHIPPED |
| Uniqueness | order ID unique among accepted rows | duplicate 301 |
| Consistency | customer ID maps to the customer dimension | unknown 99 |
| Accuracy | order amount agrees with trusted source | wrong value but valid type |
| Timeliness | input file arrives before reporting deadline | stale branch delivery |

Completeness and validity checks alone cannot prove accuracy; reconcile against source and business rules. First profile the raw records rather than mutate them.

~~~python
display(raw.filter(F.col("amount").isNull() | (F.trim(F.col("amount")) == "")))
display(raw.groupBy("order_id").count().filter("count > 1"))
display(raw.withColumn("typed_amount", F.expr("try_cast(amount AS DECIMAL(10,2))")).filter(F.col("typed_amount").isNull() | (F.col("typed_amount") <= 0)))
display(reject.groupBy("reason").count().orderBy("reason"))
~~~

`try_cast` converts valid values and returns NULL for malformed values, allowing quarantine instead of a pipeline crash. Do not convert missing money to zero. Expected duplicate 301 and three invalid amounts; all six rejected rows are accounted for. Rules must be prioritised consistently to prevent double counting decisions.

## Lab 3 – Build a reusable quality gate and simulate failure

~~~python
def quality_gate(df):
    total = df.count()
    required_bad = df.filter(F.col("order_id").isNull() | F.col("customer_id").isNull() | F.col("amount").isNull() | F.col("status").isNull() | F.col("city").isNull()).count()
    duplicate_excess = total - df.select("order_id").distinct().count()
    invalid = df.filter((F.col("amount") <= 0) | (~F.col("status").isin("COMPLETED", "PENDING", "CANCELLED"))).count()
    results = {"rows": total, "missing_required": required_bad, "duplicate_excess": duplicate_excess, "invalid_values": invalid}
    print(results)
    if required_bad or duplicate_excess or invalid:
        raise ValueError(f"QUALITY_GATE_FAILED: {results}")
    return results

quality_gate(clean)
~~~

`def` creates a reusable rule function; `isin` tests accepted values; `raise` fails the task instead of allowing invalid data downstream. Expected four rows, all failure measures zero. An orchestration system can detect the raised error. Multiple count actions are acceptable for these tiny inputs; combine aggregations and use distributed checks in production.

~~~python
bad_batch = clean.unionByName(clean.filter(F.col("order_id") == 301))
try:
    quality_gate(bad_batch)
except ValueError as exc:
    print("Expected classroom failure:", exc)
else:
    raise AssertionError("Quality gate should have failed")
quality_gate(clean)
~~~

One duplicate makes five rows and duplicate_excess=1; the intentional error is caught for classroom display only. In production let unexpected gate errors propagate so orchestration blocks publication. The valid dataset remains unchanged.

## Lab 4 – Source-to-target reconciliation and logging

~~~python
accepted = clean.select("source_record_no")
quarantined = reject.select("source_record_no")
decisions = accepted.unionByName(quarantined)
assert decisions.count() == raw.count()
assert decisions.distinct().count() == decisions.count()
assert raw.select("source_record_no").exceptAll(decisions).count() == 0
assert decisions.exceptAll(raw.select("source_record_no")).count() == 0
total = clean.filter("status = 'COMPLETED'").agg(F.sum("amount")).first()[0]
assert total == Decimal("1700.00")
metrics = spark.createDataFrame([(10,4,6,total,"PASS")], "raw_count LONG, accepted_count LONG, rejected_count LONG, revenue_inr DECIMAL(10,2), gate_status STRING").withColumn("checked_at", F.current_timestamp())
display(metrics)
~~~

`exceptAll` compares both directions and preserves duplicate multiplicities. The run reconciles identities, not only row counts. Metrics provide operational evidence: rejected ratio 60% for intentionally dirty training data (in production alert threshold should be business-defined). `checked_at` records evaluation time. Never log sensitive raw payloads or secrets. Configure job notifications only with approved real destinations; no alerting service is created in this lab.

## Lab 5 – Incremental processing and idempotent upsert

An insert-only watermark misses corrections to existing IDs. CDC captures changes, operation type and sequence. An incremental pipeline must cope with retries and duplicate events. Use a dedicated Delta table (copy of the tiny clean batch) rather than edit Module 6 outputs. A MERGE operation matches by natural key, updates matches and inserts unmatched records. Source keys must be unique within the batch.

~~~python
target = f"`{CATALOG}`.`{SCHEMA}`.`m10_{PARTICIPANT.replace('-', '_').lower()}_{uuid4().hex[:8]}_orders`"
clean.select("order_id", "customer_id", "amount", "status", "city").write.format("delta").mode("errorifexists").saveAsTable(target)
updates = spark.createDataFrame([(301,1,Decimal("1300.00"),"COMPLETED","Delhi"), (310,2,Decimal("100.00"),"COMPLETED","Mumbai")], "order_id LONG, customer_id LONG, amount DECIMAL(10,2), status STRING, city STRING")
assert updates.select("order_id").distinct().count() == updates.count()
updates.createOrReplaceTempView("m10_incoming")
merge_sql = f"""MERGE INTO {target} AS t USING m10_incoming AS s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET t.amount=s.amount, t.status=s.status, t.city=s.city, t.customer_id=s.customer_id
WHEN NOT MATCHED THEN INSERT (order_id,customer_id,amount,status,city)
VALUES (s.order_id,s.customer_id,s.amount,s.status,s.city)"""
spark.sql(merge_sql)
spark.sql(merge_sql)  # deliberate retry of the same change batch
display(spark.table(target).orderBy("order_id"))
assert spark.table(target).count() == 5
assert spark.table(target).filter("status='COMPLETED'").agg(F.sum("amount")).first()[0] == Decimal("1900.00")
display(spark.sql(f"DESCRIBE HISTORY {target}").select("version", "operation"))
~~~

Expected five rows after both runs; 301 changes by +100 and 310 adds 100 = 1900 completed revenue. Module 6/7 baseline stays 1700. `MERGE` provides *logical* idempotence here (a repeated write can still create a transaction). A proper CDC processor must resolve out-of-order events and deletes with event sequence, watermark/offset, deduplication, checkpointing and source retention. This is a batch simulation, not a live CDC or streaming connector.

## Lab 6 – Design the cloud production pipeline

| Building block | Current training choice | Production alternatives |
|---|---|---|
| Data source | Azure SQL Database in capstone; Oracle for Modules 1–3; branch CSV fallback | PostgreSQL, SaaS REST, Kafka / Event Hubs |
| Cloud storage | Managed Unity Catalog volume | Governed ADLS Gen2 external location |
| Processing | Databricks Spark/Delta | Azure Data Factory for movement/orchestration, Fabric, other engines |
| Analytical modelling | dbt Core and SQL | Governed Databricks SQL, BI semantic layer |
| Orchestration | ADF and Databricks Notebook activity | Lakeflow Jobs, optional Airflow or managed workflow service |
| Monitoring | Notebook metrics, ADF pipeline/activity output, Databricks job history | Azure Monitor / approved alerts and observability |

Batch handles bounded inputs periodically; streaming processes continuing events using checkpoints, event-time and late-data rules. For streaming, plan watermark semantics, state retention and delivery guarantees end-to-end. Launch Catalog Explorer, open your training table and inspect schema, Permissions and lineage (where captured). Do not grant broad privileges. Open Azure Portal > ADF resource > Launch Studio > Monitor > Pipeline runs. Open the successful pl_retail_copy run and inspect each Copy activity Output (files/bytes, duration and integration runtime). Compare the intentional failed run: open failed If/Fail activity, read error code/message, verify dependent copy/notebook was blocked, then review successful recovery. If pl_retail_verify was run, compare Notebook activity status and output to the Databricks run. In the capstone, failures from a Spark quality gate must propagate to ADF so the Success-only Gold activity never runs. If direct notebook integration is unavailable, inspect ADF copy runs and notebook output separately; do not claim a connected run. Review actual metrics and avoid adding Azure Monitor diagnostic costs just for the demo.

### Production-readiness checklist (complete with the trainer)

- Identity: least privilege, per-environment service identities, managed identity/OAuth where applicable; no plaintext tokens in notebooks or Git; encryption and approved network access.
- Data contracts: grain, schema, required fields, lookup keys, late records, duplicate policy; raw and quarantine retention; reconciliation before publishing.
- Reliability: dependencies, retries for transient errors, timeouts, idempotent outputs, dead-letter/quarantine flow, backfill procedure and recovery owner.
- Visibility: run ID, input and output counts, freshness, error rate, latency, alerts and operational runbook. Audit who can access data; lineage and documentation.
- Performance/cost: avoid overpartitioning or many tiny files; use Parquet/Delta, predicates, appropriately sized compute, auto-stop, budget and credit review. Do not benchmark tiny samples as production-scale.
- Delivery: Git branches, code review, tests in CI, separate dev/test/prod schemas, promotion approvals, rollback/recovery plan; never commit secrets or raw private data.

### Optional end-of-course discussion (no lab requirement)

If time remains, discuss Informatica PowerCenter mappings/sessions/workflows, SSIS packages/control flow/data flow/connection managers, and Ab Initio graphs/components/datasets/execution workflows. Map patterns to Databricks/Python/Spark, dbt and ADF; Airflow is optional conceptual comparison. No accounts, installations, licensing or product-specific demo are required.

## Verification and cleanup

Record raw 10, accepted 4, rejected 6, completed revenue 1700; intentional failure detected; incremental demo 5 orders and 1900 after repeated MERGE. Keep the baseline and training tables isolated. Stop approved compute when finished, no schedule left running, keep files for the capstone. If the MERGE fails, check target table, uniqueness and schema; do not DROP or overwrite other modules' tables.
