# Module 3 - ETL Fundamentals and Modern Data Pipelines

**Modern Data Engineering | Day 1 | Participant Lab Guide**

## 1. Lab overview

In Module 1, we created a retail database and learned to query and transform data with Oracle SQL. In Module 2, we automated order validation with PL/SQL. The retailer now wants to integrate orders from different systems into a central reporting platform every day. A nightly job must extract orders, detect and isolate bad records, enrich valid orders with customer information, and publish reliable sales figures.

Enterprise data integration workflows often need to be modernised. A migration engineer first identifies what a workflow does, then implements equivalent business rules in SQL, Python or Spark. The practical exercises here focus on preserving business behaviour and validating results.

### Learning objectives

- Trace an end-to-end traditional ETL architecture and identify its extraction, transformation and loading stages.
- Translate filters, lookups, joins, routers, aggregations and target loads into modern transformation logic.
- Implement and compare a sample legacy workflow using Oracle SQL and Python.
- Understand full loads, incremental loads, watermarks, CDC and repeatable target updates.
- Parameterise a pipeline, reason about scheduling and dependencies, and investigate operational failures.
- Document source-to-target rules, lineage, metadata and migration risks.
- Produce a workload assessment, migration plan and reconciliation checklist.

### Infrastructure and cost control

| Component | Configuration |
|---|---|
| Azure subscription | Participant's existing Azure free-trial subscription |
| Resource group | rg-modern-data-training |
| VM | vm-data-training, Ubuntu 24.04 LTS (reuse Module 1) |
| Database container | oracle-free, with persistent volume oracle-data |
| Oracle service / schema | FREEPDB1 / SALES_LAB |
| SQL client | SQL*Plus inside the existing container |
| Python | Python 3 on the Linux VM; standard library only |
| Local work directory on VM | ~/module3-etl |
| Optional modern preview | An already available Databricks notebook or Spark session |

**Required:** no additional Azure VM, storage account, database service, Windows VM or commercial ETL software. The required labs run on the existing Azure Linux VM and Oracle container. A PySpark example is included for review and optional execution only if suitable compute already exists. Databricks provisioning and distributed processing are covered in Modules 5 and 6.

Azure trial credits can be consumed by the existing VM and its associated resources. Check the remaining credit in Azure Portal and deallocate the VM after the session. Do not upgrade the account, open Oracle's listener to the internet or provision extra commercial software for this module.

### Prerequisites and expected baseline

Complete Modules 1 and 2, including the final rollback and verification. Keep the original Oracle tables, stored programs and Module 2 stage data intact.

| Object | Expected state |
|---|---|
| CUSTOMERS | 4 customers |
| ORDERS | 6 orders; 4 completed; completed revenue 5500 |
| ORDER_STAGE | 6 records; all process_status = NEW |
| ORDER_STATUS_AUDIT | 0 rows |
| COMPLETED_ORDER_EXTRACT | 0 rows |

### Our continuing retail scenario

~~~text
Oracle CUSTOMERS + ORDERS             ORDER_STAGE (incoming batch)
         |                                       |
         +------------------+--------------------+
                            v
                     Extract / snapshot
                            |
                 Validate keys, dates, amount,
                   status and customer lookup
                            |
                  +---------+---------+
                  |                   |
               ACCEPT              REJECT
                  |                   |
        Combine with existing      Error reason
          orders + enrich          and stage ID
                  |
        Filter completed orders
                  |
        Aggregate revenue by city
                  |
      Publish reporting output and reconcile
~~~

This module uses separate M3_ database objects and output files. We do not insert staged records into ORDERS. This simulates migrating the ETL workflow without changing the application database or the Module 2 state.

## Lab 1 - Resume the environment and understand the source

### Scenario

A migration project begins with discovery. Before changing technology, first confirm the source data, data types, constraints and known results.

### Step 1. Start the existing VM and Oracle container

If stopped, start vm-data-training in Azure Portal and verify its current public IP. Connect using the same private SSH key and restricted network rule used in Module 1.

From Windows PowerShell:

~~~powershell
ssh -i "$HOME\Downloads\data-training-key.pem" azureuser@<PUBLIC_IP>
~~~

From Linux/macOS:

~~~bash
ssh -i ~/Downloads/data-training-key.pem azureuser@<PUBLIC_IP>
~~~

On the Azure VM:

~~~bash
sudo docker ps -a
sudo docker start oracle-free
sudo docker logs --tail 30 oracle-free
python3 --version
~~~

| Command | Explanation |
|---|---|
| docker ps -a | Lists all containers, including stopped ones |
| docker start | Resumes the existing container without losing its volume |
| docker logs --tail 30 | Shows the last 30 container log lines; use them to check readiness |
| python3 --version | Checks whether Python 3 is available |

Wait for Oracle to become ready. Do not recreate it. If Python is absent, install Ubuntu's supported Python package:

~~~bash
sudo apt update
sudo apt install -y python3
~~~

apt update refreshes package indexes; apt install installs the named package, and -y accepts the package installation prompt. The required Python lab uses no third-party libraries.

### Step 2. Verify the database

~~~bash
sudo docker exec -it oracle-free sqlplus sales_lab@//localhost:1521/FREEPDB1
~~~

Enter the existing SALES_LAB password at the password prompt. The command runs SQL*Plus inside the container, so localhost refers to the container's own listener.

At SQL>:

~~~sql
SHOW USER
SHOW CON_NAME
SET AUTOCOMMIT OFF
SET LINESIZE 180
SET PAGESIZE 50
SET NULL <NULL>

SELECT COUNT(*) AS customer_count FROM customers;
SELECT COUNT(*) AS order_count FROM orders;
SELECT COUNT(*) AS completed_count, SUM(amount) AS completed_revenue
FROM orders WHERE status = 'COMPLETED';

SELECT stage_id, order_id, customer_id, amount, status, process_status
FROM order_stage ORDER BY stage_id;
~~~

Expected source batch:

| Stage ID | Order ID | Customer ID | Amount | Status | Processing status |
|---:|---:|---:|---:|---|---|
| 1 | 201 | 1 | 650 | PENDING | NEW |
| 2 | 202 | 99 | 200 | PENDING | NEW |
| 3 | 203 | 1 | -50 | PENDING | NEW |
| 4 | 204 | 2 | 300 | UNKNOWN | NEW |
| 5 | 101 | 1 | 400 | PENDING | NEW |
| 6 | 205 | 3 | 300 | COMPLETED | NEW |

If the checkpoint differs, consult the trainer and the Module 2 final verification. Do not run the seed INSERT commands blindly.

### Step 3. Review the data contract

~~~sql
DESC customers
DESC orders
DESC order_stage

SELECT table_name, constraint_name, constraint_type, status
FROM user_constraints
WHERE table_name IN ('CUSTOMERS', 'ORDERS', 'ORDER_STAGE')
ORDER BY table_name, constraint_type;
~~~

DESC displays columns and data types. USER_CONSTRAINTS is Oracle's catalogue of constraints owned by the current user. Every source constraint is relevant to migration. For example, ORDERS rejects a duplicate primary key, but ORDER_STAGE deliberately permits invalid order attributes so that an ETL job can inspect and quarantine them.

**Checkpoint:** original source data intact; you can explain the difference between source, stage, lookup and target.

## Lab 2 - Trace the traditional ETL lifecycle

### Scenario

The reporting team only needs completed revenue by city. The operational team still needs all valid orders, including pending ones. These requirements are distinct.

### Step 1. Extract

~~~sql
SELECT order_id, customer_id, order_date, amount, status
FROM order_stage
ORDER BY stage_id;
~~~

Extraction reads data from a source system. It does not inherently clean, aggregate or modify that source. In production a source may be a relational database, API, flat file, mainframe or SaaS application. An extract can be a full snapshot or a defined subset.

### Step 2. Transform

~~~sql
SELECT s.stage_id, s.order_id, s.amount, s.status,
       c.customer_name, c.city
FROM order_stage s
LEFT JOIN customers c ON c.customer_id = s.customer_id
ORDER BY s.stage_id;
~~~

| Expression | Purpose |
|---|---|
| s / c | Table aliases for stage and customer data |
| LEFT JOIN | Keeps every stage record, including one with a missing customer |
| ON | Specifies the lookup key |
| ORDER BY | Makes the inspection deterministic for the lesson |

Stage 2 has no matching customer. An inner join would silently discard it, making reconciliation harder. Preserve it until the reject decision is made.

### Step 3. Identify the baseline target

~~~sql
SELECT c.city, COUNT(*) AS completed_orders, SUM(o.amount) AS revenue
FROM orders o
JOIN customers c ON c.customer_id = o.customer_id
WHERE o.status = 'COMPLETED'
GROUP BY c.city
ORDER BY c.city;
~~~

| City | Completed orders | Revenue |
|---|---:|---:|
| Delhi | 3 | 4000 |
| Mumbai | 1 | 1500 |

Pune has no completed orders, so it is absent in this transaction-based report. If the business wanted every city, including zero-sales cities, use a different reporting contract with an outer join and zero handling.

### Step 4. Define the target grain

Grain means what one record represents. The clean-order target has one row per order ID. The city-report target has one row per city represented in completed orders. Do not confuse accepted order count with completed revenue count.

| Stage | Input | Output |
|---|---|---|
| Extract | ORDERS, CUSTOMERS, ORDER_STAGE | Consistent source snapshots |
| Transform | Stage and lookup data | Accepted and rejected orders |
| Enrich | Accepted + baseline orders | Orders with city |
| Filter/aggregate | Enriched orders | Completed orders and revenue grouped by city |
| Load | Curated records | Reporting table or files |

In a traditional architecture, transformation typically happens in a dedicated ETL engine before loading the warehouse. An ELT architecture loads raw data first and performs transformations in warehouse or lakehouse compute. Both can have staging and quality controls.

**Checkpoint:** explain why the clean-order output and revenue report require different filters.

## Lab 3 - Implement the reference transformation in Oracle SQL

### Scenario

Before building a replacement ETL pipeline, freeze the business rules and create a SQL reference implementation against the known sample input. This provides an independent teaching baseline for the Python implementation.

### Step 1. Define validation rules and precedence

We choose the following first-match decision order. Multiple errors could be collected in production, but this module returns one stable reason per row.

| Priority | Condition | Decision/reason |
|---:|---|---|
| 1 | Required attribute is NULL | MISSING_REQUIRED |
| 2 | Amount is zero or negative | INVALID_AMOUNT |
| 3 | Status not COMPLETED, PENDING or CANCELLED | INVALID_STATUS |
| 4 | Customer ID absent from CUSTOMERS | UNKNOWN_CUSTOMER |
| 5 | Order ID exists in ORDERS or occurs more than once in the batch | DUPLICATE_ORDER |
| 6 | No rule failed | ACCEPT |

All stage rows belong to one sample batch. We treat status values as exact, case-sensitive codes; we do not silently uppercase or trim them. The SQL columns are typed already. Malformed text conversion will be addressed in Module 4 when reading external files. Stage duplicate policy rejects every row sharing a duplicate order ID; actual legacy jobs may use a different rule, which must be identified during migration.

### Step 2. Build a read-only classification view

At SQL>:

~~~sql
CREATE OR REPLACE VIEW m3_order_decisions AS
WITH stage_counts AS (
    SELECT s.*,
           COUNT(*) OVER (PARTITION BY order_id) AS copies
    FROM order_stage s
)
SELECT s.stage_id, s.order_id, s.customer_id, s.order_date,
       s.amount, s.status,
       CASE
         WHEN s.order_id IS NULL OR s.customer_id IS NULL
           OR s.order_date IS NULL OR s.amount IS NULL
           OR s.status IS NULL THEN 'MISSING_REQUIRED'
         WHEN s.amount <= 0 THEN 'INVALID_AMOUNT'
         WHEN s.status NOT IN ('COMPLETED','PENDING','CANCELLED')
           THEN 'INVALID_STATUS'
         WHEN c.customer_id IS NULL THEN 'UNKNOWN_CUSTOMER'
         WHEN o.order_id IS NOT NULL OR s.copies > 1
           THEN 'DUPLICATE_ORDER'
         ELSE 'ACCEPT'
       END AS decision
FROM stage_counts s
LEFT JOIN customers c ON s.customer_id = c.customer_id
LEFT JOIN orders o ON s.order_id = o.order_id;

SELECT stage_id, order_id, decision
FROM m3_order_decisions ORDER BY stage_id;
~~~

| New pattern | Explanation and use case |
|---|---|
| CREATE OR REPLACE VIEW | Creates or updates a named reusable query; no data copy required |
| WITH stage_counts | Organises query into a named intermediate result |
| COUNT(*) OVER (PARTITION BY order_id) | Counts occurrences of a key without collapsing any rows; detects in-batch duplicates |
| CASE WHEN ... THEN | Evaluates conditions in order, stopping at the first true rule |
| LEFT JOIN | Preserves rejected rows for investigation |
| IS NULL / IS NOT NULL | Detects a missing lookup or an existing ID |

Expected:

| Stage ID | Order ID | Decision |
|---:|---:|---|
| 1 | 201 | ACCEPT |
| 2 | 202 | UNKNOWN_CUSTOMER |
| 3 | 203 | INVALID_AMOUNT |
| 4 | 204 | INVALID_STATUS |
| 5 | 101 | DUPLICATE_ORDER |
| 6 | 205 | ACCEPT |

### Step 3. Route the rows and calculate reconciliation totals

~~~sql
SELECT * FROM m3_order_decisions WHERE decision = 'ACCEPT';
SELECT * FROM m3_order_decisions WHERE decision <> 'ACCEPT';

SELECT COUNT(*) AS input_count,
       SUM(CASE WHEN decision = 'ACCEPT' THEN 1 ELSE 0 END) AS accepted,
       SUM(CASE WHEN decision <> 'ACCEPT' THEN 1 ELSE 0 END) AS rejected
FROM m3_order_decisions;

SELECT SUM(amount) AS accepted_amount,
       SUM(CASE WHEN status = 'COMPLETED' THEN amount ELSE 0 END)
           AS accepted_completed_amount
FROM m3_order_decisions
WHERE decision = 'ACCEPT';
~~~

Expect input 6, accepted 2, rejected 4, accepted amount 950 and accepted completed amount 300. The negative record amount is invalid data, not revenue to be subtracted from the report.

### Step 4. Combine accepted records with the original orders

~~~sql
CREATE OR REPLACE VIEW m3_clean_orders AS
SELECT order_id, customer_id, order_date, amount, status
FROM orders
UNION ALL
SELECT order_id, customer_id, order_date, amount, status
FROM m3_order_decisions WHERE decision = 'ACCEPT';

SELECT COUNT(*) AS clean_count FROM m3_clean_orders;
SELECT COUNT(*) AS completed_count, SUM(amount) AS revenue
FROM m3_clean_orders WHERE status = 'COMPLETED';
~~~

UNION ALL combines the rows without de-duplicating them. It is safe here because the business rule rejects IDs already in ORDERS and repeated stage IDs for the same order. UNION could hide duplicate-output defects.

Expected 8 clean orders, 5 completed orders, 5800 completed revenue. The new pending order 201 is clean but contributes zero to completed revenue.

### Step 5. Enrich and aggregate

~~~sql
CREATE OR REPLACE VIEW m3_city_sales AS
SELECT c.city, COUNT(*) AS completed_orders, SUM(o.amount) AS revenue
FROM m3_clean_orders o
JOIN customers c ON o.customer_id = c.customer_id
WHERE o.status = 'COMPLETED'
GROUP BY c.city;

SELECT * FROM m3_city_sales ORDER BY city;
~~~

Expected:

| City | Completed orders | Revenue |
|---|---:|---:|
| Delhi | 4 | 4300 |
| Mumbai | 1 | 1500 |
| Total | 5 | 5800 |

The original sales data is unchanged; the view represents a proposed integrated reporting dataset.

**Checkpoint:** all six rows classified, counts balance and the city report matches the defined business outcomes.

## Lab 4 - Full loads, incremental loads and CDC

### Scenario

A legacy job replaces all target records every night. As the source grows, this becomes expensive. Explore three patterns in a small isolated target so the original application data remains safe.

### Step 1. Full load

Create this target once (if it already exists, inspect it and skip CREATE).

~~~sql
CREATE TABLE m3_order_target (
    order_id    NUMBER PRIMARY KEY,
    customer_id NUMBER NOT NULL,
    order_date  DATE NOT NULL,
    amount      NUMBER(10,2) NOT NULL,
    status      VARCHAR2(20) NOT NULL
);
~~~

Simulate a full reload of the six historical source records:

~~~sql
DELETE FROM m3_order_target;

INSERT INTO m3_order_target
    (order_id, customer_id, order_date, amount, status)
SELECT order_id, customer_id, order_date, amount, status
FROM orders;

SELECT COUNT(*) FROM m3_order_target;
COMMIT;
~~~

DELETE followed by INSERT within one transaction is suitable for this small lab: either commit both or roll back both. TRUNCATE is a DDL operation in Oracle and causes an implicit commit, so it is inappropriate for this reversible example.

Expected six target rows. Full loads are easy to understand and useful for small reference datasets; they reread all records and may be costly or disruptive for large targets.

### Step 2. Incremental load with an insert-only watermark

We have a fixture where order IDs increase and newly accepted records 201 and 205 are above the initial maximum 106. Real order IDs are not guaranteed to represent commit order, so this is a deliberately limited **insert-only** teaching watermark.

~~~sql
SELECT MAX(order_id) AS last_loaded_id FROM m3_order_target;

SELECT order_id, customer_id, amount, status
FROM m3_clean_orders
WHERE order_id > 106
ORDER BY order_id;
~~~

Expected 201 and 205. The selection reads only records beyond the chosen watermark.

~~~sql
MERGE INTO m3_order_target t
USING (
    SELECT order_id, customer_id, order_date, amount, status
    FROM m3_clean_orders
    WHERE order_id > 106 AND order_id <= 205
) s
ON (t.order_id = s.order_id)
WHEN NOT MATCHED THEN
    INSERT (order_id, customer_id, order_date, amount, status)
    VALUES (s.order_id, s.customer_id, s.order_date, s.amount, s.status);

COMMIT;
SELECT COUNT(*) AS target_count, MAX(order_id) AS high_watermark
FROM m3_order_target;
~~~

| MERGE clause | Meaning |
|---|---|
| MERGE INTO | Specifies the destination |
| USING | Defines the source batch and fixed bounds |
| ON | Defines the stable match key |
| WHEN NOT MATCHED THEN INSERT | Inserts only keys not already present |
| COMMIT | Makes target changes durable |

Expected 8 records, max ID 205. Rerun exactly the same MERGE and SELECT: the count remains 8. This is idempotency for this insert-only sample. If you used INSERT again without checking, the primary-key constraint would reject duplicate IDs.

Production jobs should record the chosen upper boundary, target success and watermark advancement consistently. A timestamp watermark needs update timestamps, tie-breakers and a strategy for late arrivals. Order date alone cannot detect status changes.

### Step 3. Demonstrate why incrementals miss updates

Order 106 changes from PENDING to COMPLETED but retains its order ID. Even though it changed, an ID-based query WHERE order_id > 205 cannot discover it.

We will simulate source change events using a virtual query, without changing ORDERS or its audit table:

~~~sql
SELECT 1 AS event_seq, 'U' AS operation, 106 AS order_id,
       CAST('COMPLETED' AS VARCHAR2(20)) AS new_status
FROM dual
UNION ALL
SELECT 2, 'D', 104, CAST(NULL AS VARCHAR2(20)) FROM dual;
~~~

| Event | Operation | Meaning |
|---:|---|---|
| 1 | U | Existing order 106 changed status |
| 2 | D | Existing cancelled order 104 was deleted (simulated) |

Change data capture (CDC) records inserts, updates and deletes from a change source. Real log-based Oracle CDC may use redo log information through an appropriately configured connector. Exact operational setup depends on the source technology, access, licensing and retention. The exercise below applies synthetic events; it does not enable database-log CDC.

### Step 4. Apply simulated CDC changes in a reversible transaction

~~~sql
SAVEPOINT before_cdc;

MERGE INTO m3_order_target t
USING (SELECT 106 AS order_id, 'COMPLETED' AS status FROM dual) s
ON (t.order_id = s.order_id)
WHEN MATCHED THEN UPDATE SET t.status = s.status;

DELETE FROM m3_order_target WHERE order_id = 104;

SELECT COUNT(*) AS target_count FROM m3_order_target;
SELECT COUNT(*) AS completed_count, SUM(amount) AS revenue
FROM m3_order_target WHERE status = 'COMPLETED';
~~~

Expected target count 7, completed count 6 and revenue 6300 (5800 + 500; cancelling/deleting order 104 does not subtract completed revenue because it was already CANCELLED).

~~~sql
ROLLBACK TO before_cdc;
ROLLBACK;
SELECT COUNT(*) FROM m3_order_target;
SELECT COUNT(*) AS completed_count, SUM(amount) AS revenue
FROM m3_order_target WHERE status = 'COMPLETED';
~~~

Expected 8 target rows, 5 completed, 5800 revenue again. SAVEPOINT creates a transaction marker, ROLLBACK TO undoes changes after that marker, and ROLLBACK ends the transaction. Do not commit the synthetic CDC operations.

| Pattern | Suitable for | Limitations |
|---|---|---|
| Full snapshot | Small tables, periodic reference refresh | Repeated reading/writing |
| Incremental | Append-only or reliable changed-row indicator | Late updates/deletes may be missed |
| CDC | Synchronisation with updates and deletes | Ordering, retention, connector access, replay and operational complexity |

**Checkpoint:** explain why replaying a batch should not duplicate records and why a watermark is not automatically CDC.

## Lab 5 - Extract the data to CSV on the Azure VM

### Scenario

The migration team needs an input snapshot for a portable Python implementation and an independent SQL result to compare it against. Use SQL*Plus CSV output instead of opening the database listener externally.

### Step 1. Prepare a host directory

Exit SQL*Plus:

~~~sql
EXIT ROLLBACK
~~~

On the Azure VM (Linux shell):

~~~bash
mkdir -p ~/module3-etl/input ~/module3-etl/output
cd ~/module3-etl
pwd
~~~

mkdir -p creates missing parent directories and leaves existing directories intact; cd changes the current directory; pwd confirms the working directory. The local folders on this VM are training storage, not a production data lake.

### Step 2. Create the export script

Copy the following entire block into the Linux shell, including the first and last lines. The quoted heredoc delimiter keeps the script literal, so shell expansion cannot alter the SQL.

~~~bash
cat > export_m3.sql <<'SQL'
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
WHENEVER OSERROR EXIT FAILURE ROLLBACK
SET ECHO OFF
SET FEEDBACK OFF
SET VERIFY OFF
SET HEADING ON
SET TERMOUT OFF
SET MARKUP CSV ON QUOTE ON
ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,';

SPOOL /tmp/m3_customers.csv
SELECT customer_id AS "customer_id", city AS "city"
FROM customers ORDER BY customer_id;
SPOOL OFF

SPOOL /tmp/m3_orders.csv
SELECT order_id AS "order_id", customer_id AS "customer_id",
       TO_CHAR(order_date,'YYYY-MM-DD') AS "order_date",
       amount AS "amount", status AS "status"
FROM orders ORDER BY order_id;
SPOOL OFF

SPOOL /tmp/m3_stage.csv
SELECT stage_id AS "stage_id", order_id AS "order_id",
       customer_id AS "customer_id",
       TO_CHAR(order_date,'YYYY-MM-DD') AS "order_date",
       amount AS "amount", status AS "status"
FROM order_stage ORDER BY stage_id;
SPOOL OFF

SPOOL /tmp/m3_expected_decisions.csv
SELECT stage_id AS "stage_id", order_id AS "order_id",
       decision AS "decision"
FROM m3_order_decisions ORDER BY stage_id;
SPOOL OFF

SPOOL /tmp/m3_expected_city_sales.csv
SELECT city AS "city", completed_orders AS "completed_orders",
       revenue AS "revenue"
FROM m3_city_sales ORDER BY city;
SPOOL OFF

SET TERMOUT ON
EXIT SUCCESS ROLLBACK
SQL
~~~

| Command | Purpose |
|---|---|
| cat > file <<'SQL' | Creates a text file from the literal multi-line block; overwrites the named script if it exists |
| WHENEVER SQLERROR | Exits when a SQL/PLSQL error occurs; not every SQL*Plus command error is covered |
| WHENEVER OSERROR | Exits for recognised operating-system errors |
| SET MARKUP CSV ON QUOTE ON | Produces comma-separated data, quoting text fields |
| SET FEEDBACK / ECHO OFF | Removes SQL*Plus messages and command echoes from the exported report |
| SET TERMOUT OFF | Hides script query output from the terminal while still spooling to files |
| SPOOL / SPOOL OFF | Starts / stops writing query output to a file inside the container |
| TO_CHAR(date,'YYYY-MM-DD') | Exports the date in a predictable interchange format for this date-only fixture |
| NLS_NUMERIC_CHARACTERS | Uses a decimal point in numeric output |
| Quoted column aliases | Preserve lowercase CSV column names expected by the Python script |

The fixture dates have no time-of-day requirement. Real migrations must preserve timestamps, time zones and numeric precision when required. Only customer ID and city are exported: email and name are deliberately excluded because the target does not need them.

### Step 3. Run the script inside the Oracle container

~~~bash
sudo docker cp export_m3.sql oracle-free:/tmp/export_m3.sql
sudo docker exec -it oracle-free sqlplus -L -S sales_lab@//localhost:1521/FREEPDB1 @/tmp/export_m3.sql
~~~

Enter the existing database password when prompted. -L limits login attempts and -S reduces banners and prompts; the password input may be silent. The @ script argument instructs SQL*Plus to read commands from the file inside the container. A successful run exits back to Linux.

If anything fails, stop and correct the issue before copying results. Missing source objects and database errors should never be treated as a valid empty batch.

### Step 4. Copy the snapshot to the VM

~~~bash
for name in customers orders stage expected_decisions expected_city_sales; do
    sudo docker cp "oracle-free:/tmp/m3_${name}.csv" "input/${name}.csv"
    sudo chown "$(id -u):$(id -g)" "input/${name}.csv"
done

ls -lh input
head -n 8 input/stage.csv
head -n 8 input/expected_decisions.csv
~~~

The shell for loop repeats commands for each filename. ${name} substitutes the current name. docker cp moves a file from the container filesystem to the VM. chown makes the individual copied file owned by your current Linux user and group. ls -lh displays readable file sizes; head -n 8 previews the first eight lines of a file without modifying it.

SQL*Plus may add blank lines around output. The Python reader below ignores wholly blank lines. Verify lowercase header names and no SQL errors embedded in the file.

| File | Expected data rows |
|---|---:|
| customers.csv | 4 |
| orders.csv | 6 |
| stage.csv | 6 |
| expected_decisions.csv | 6 |
| expected_city_sales.csv | 2 |

**Checkpoint:** all five CSV files present under ~/module3-etl/input; no credentials in files.

## Lab 6 - Migrate the mapping to a reusable Python ETL script

### Scenario

The team wants a lightweight replacement for this small mapping without a commercial runtime. Python's standard library is sufficient for six records, and our contract is the SQL reference outputs created earlier. Learn each block of the program, not Python syntax by memorisation; Module 4 will cover the language in greater depth.

### Step 1. Understand the plan

~~~text
Read CSV files --> Validate schema --> Build lookup indexes
                                         |
                                         v
                                    Classify stage
                                /                    \
                            accepted                rejected
                                |
                    Union baseline + accepted
                                |
                        Completed city summary
                                |
              Compare SQL reference + publish output
~~~

### Step 2. Create the pipeline

Run this entire block from the Linux shell in ~/module3-etl:

~~~bash
cat > etl_m3.py <<'PY'
import argparse
import csv
import logging
from collections import Counter, defaultdict
from decimal import Decimal
from itertools import chain
from pathlib import Path

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")

# Configuration and source contracts
ORDER_FIELDS = ["order_id", "customer_id", "order_date", "amount", "status"]
STAGE_FIELDS = ["stage_id"] + ORDER_FIELDS
ALLOWED_STATUS = {"COMPLETED", "PENDING", "CANCELLED"}


def read_csv(path, fields):
    with path.open(encoding="utf-8", newline="") as handle:
        # SQL*Plus may insert blank lines before a CSV header.
        first = next((line for line in handle if line.strip()), "")
        reader = csv.DictReader(chain([first], handle) if first else [])
        if reader.fieldnames != fields:
            raise ValueError(f"Unexpected header in {path.name}: {reader.fieldnames}")
        rows = list(reader)
    if any(None in row or None in row.values() for row in rows):
        raise ValueError(f"Malformed CSV record in {path.name}")
    return rows


def write_csv(path, fields, rows):
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def reason(row, customers, existing_ids, stage_counts):
    if any(row[field] == "" for field in ORDER_FIELDS):
        return "MISSING_REQUIRED"
    if Decimal(row["amount"]) <= 0:
        return "INVALID_AMOUNT"
    if row["status"] not in ALLOWED_STATUS:
        return "INVALID_STATUS"
    if row["customer_id"] not in customers:
        return "UNKNOWN_CUSTOMER"
    if row["order_id"] in existing_ids or stage_counts[row["order_id"]] > 1:
        return "DUPLICATE_ORDER"
    return "ACCEPT"


def classify(stage, customers, orders):
    existing_ids = {row["order_id"] for row in orders}
    stage_counts = Counter(row["order_id"] for row in stage)
    accepted, rejected, decisions = [], [], []
    for row in stage:
        decision = reason(row, customers, existing_ids, stage_counts)
        decisions.append({"stage_id": row["stage_id"],
                          "order_id": row["order_id"],
                          "decision": decision})
        if decision == "ACCEPT":
            accepted.append({field: row[field] for field in ORDER_FIELDS})
        else:
            rejected.append({**row, "decision": decision})
    return accepted, rejected, decisions


def city_report(clean_orders, customers):
    counts = Counter()
    totals = defaultdict(Decimal)
    for row in clean_orders:
        if row["status"] == "COMPLETED":
            city = customers[row["customer_id"]]
            counts[city] += 1
            totals[city] += Decimal(row["amount"])
    return [{"city": city, "completed_orders": str(counts[city]),
             "revenue": format(totals[city], ".2f")}
            for city in sorted(counts)]


def normalized_report(rows):
    return {row["city"]: (int(row["completed_orders"]), Decimal(row["revenue"]))
            for row in rows}


def main():
    parser = argparse.ArgumentParser(description="Module 3 order ETL")
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--batch-id", required=True)
    args = parser.parse_args()
    logging.info("batch=%s started", args.batch_id)

    customer_rows = read_csv(args.input_dir / "customers.csv",
                             ["customer_id", "city"])
    orders = read_csv(args.input_dir / "orders.csv", ORDER_FIELDS)
    stage = read_csv(args.input_dir / "stage.csv", STAGE_FIELDS)
    expected = read_csv(args.input_dir / "expected_decisions.csv",
                        ["stage_id", "order_id", "decision"])
    expected_city = read_csv(args.input_dir / "expected_city_sales.csv",
                            ["city", "completed_orders", "revenue"])

    customers = {row["customer_id"]: row["city"] for row in customer_rows}
    if len(customers) != len(customer_rows):
        raise ValueError("Duplicate customer lookup keys")
    if len({row["stage_id"] for row in stage}) != len(stage):
        raise ValueError("Duplicate stage IDs")

    accepted, rejected, decisions = classify(stage, customers, orders)
    clean_orders = orders + accepted
    summary = city_report(clean_orders, customers)

    # Validate before publishing any output
    if len(stage) != len(accepted) + len(rejected):
        raise ValueError("Input/decision counts do not reconcile")
    if len({row["order_id"] for row in clean_orders}) != len(clean_orders):
        raise ValueError("Duplicate key in clean target")
    if decisions != expected:
        raise ValueError("Decision mismatch against SQL reference")
    if normalized_report(summary) != normalized_report(expected_city):
        raise ValueError("City report mismatch against SQL reference")

    logging.info("batch=%s input=%d accepted=%d rejected=%d clean=%d",
                 args.batch_id, len(stage), len(accepted), len(rejected),
                 len(clean_orders))
    logging.info("completed_orders=%d revenue=%.2f",
                 sum(int(row["completed_orders"]) for row in summary),
                 sum(Decimal(row["revenue"]) for row in summary))

    args.output_dir.mkdir(parents=True, exist_ok=True)
    write_csv(args.output_dir / "accepted.csv", ORDER_FIELDS, accepted)
    write_csv(args.output_dir / "rejected.csv", STAGE_FIELDS + ["decision"], rejected)
    write_csv(args.output_dir / "decisions.csv",
              ["stage_id", "order_id", "decision"], decisions)
    write_csv(args.output_dir / "clean_orders.csv", ORDER_FIELDS, clean_orders)
    write_csv(args.output_dir / "city_sales.csv",
              ["city", "completed_orders", "revenue"], summary)
    logging.info("batch=%s SUCCESS", args.batch_id)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logging.exception("Pipeline FAILED")
        raise SystemExit(1)
PY
~~~

### Step 3. Understand the new Python commands and concepts

| Code | Explanation | Real-world use |
|---|---|---|
| import csv | Built-in module to read/write CSV safely | Processing external flat files |
| Path | File paths without manually joining strings | Configurable input/output folders |
| csv.DictReader | Reads records as dictionaries keyed by CSV headers | Source columns referenced by name |
| itertools.chain | Connects the first nonblank header line and the remaining file lines | Handles SQL*Plus leading blank lines without changing actual records |
| csv.DictWriter | Writes named columns in a consistent order | Predictable target schema |
| with path.open(...) | Automatically closes the file even on errors | Prevent resource leaks |
| Decimal | Exact base-10 arithmetic for monetary values | Revenue reconciliation |
| Counter | Counts rows or keys | Duplicate detection and count checks |
| defaultdict(Decimal) | Automatically starts new city totals at zero | Grouped measures |
| set and dictionary | Fast membership and key lookup in memory | Small reference dimensions and ID checks |
| def | Declares reusable function | Reusable mapping component |
| if / elif / else | Business decisions | Rule classification |
| for row in stage | Iterates over records | A small row-by-row batch |
| raise ValueError | Signals a failed contract | Stop before publishing incorrect data |
| argparse | Reads CLI parameters | Use the same script across batches/environments |
| logging.info | Structured operational messages with level and timestamp | Run monitoring |
| logging.exception | Captures unexpected failure and stack trace | Troubleshooting |
| SystemExit(1) | Returns failure to the operating system | Scheduler can mark task failed |

The script assumes the extracted Oracle values use consistent canonical ID strings, ISO dates, and typed numeric fields. Oracle provides those guarantees for this fixture. Input schema errors stop processing rather than being classified as a normal business reject. A general external-file ingestion framework should add typed parsing, precision limits, null handling, schema-version rules and malformed-row quarantine.

### Step 4. Execute and inspect

~~~bash
python3 etl_m3.py --help
python3 etl_m3.py --input-dir input --output-dir output/run-001 --batch-id batch-001
echo $?
ls -lh output/run-001
cat output/run-001/decisions.csv
cat output/run-001/city_sales.csv
~~~

--help displays supported arguments. --input-dir and --output-dir specify the two directories without changing the program. --batch-id labels the execution in logs. echo $? immediately after Python displays its exit code (0 means success; 1 means failure in our implementation). cat displays the small output files.

Expected log excerpts:

~~~text
INFO batch=batch-001 started
INFO batch=batch-001 input=6 accepted=2 rejected=4 clean=8
INFO completed_orders=5 revenue=5800.00
INFO batch=batch-001 SUCCESS
~~~

Expected city_sales.csv:

~~~csv
city,completed_orders,revenue
Delhi,4,4300.00
Mumbai,1,1500.00
~~~

Expected 2 accepted records (201, 205), 4 rejected records (202, 203, 204 and staged 101), and 8 clean orders. The SQL and Python pipelines must agree per stage record and city, not only on total counts.

### Step 5. Explain the limitations of this implementation

The pipeline reads the small files into memory, not a distributed system. A real migration with millions of records may need chunked reads or Spark, atomic table transactions, committed output manifests, locking and durable run history. The script validates before writing but does not guarantee atomic publication across its five output files if the machine fails mid-write; do not consume a run without the SUCCESS marker and successful exit. Use fresh run directories for intentional experiments.

**Checkpoint:** execution succeeds, both implementations reconcile, and the new files exist on the Azure VM.

## Lab 7 - Parameterisation, orchestration, monitoring and failure handling

### Scenario

The nightly batch cannot rely on an engineer manually typing commands. It must execute after upstream data is ready, log its results, stop downstream tasks on failure and tolerate safe retries.

### Step 1. Review parameterisation and dependencies

~~~text
Upstream order batch ready
          |
          v
Extract snapshot (Lab 5)
          |
          v
Transform + validate (Lab 6)
          |
          +--> FAILURE --> Alert / investigate / retry safely
          |
          v
SUCCESS --> Approve publication --> Refresh dashboard
~~~

| Parameter | Example | Why externalise it |
|---|---|---|
| Input directory | input | Change source location without editing code |
| Output directory | output/run-001 | Keep run-specific results |
| Batch ID | batch-001 | Trace the execution |
| Source credentials | Secret-backed connection | Avoid storing passwords in code or logs |
| Date/watermark bounds | 106 to 205 | Retry the same bounded batch |

Parameterisation is not the same as secrets management. A source connection may use a secret resolver, but a password should not be passed as a visible command-line argument.

### Step 2. Capture a durable local log and prove repeatability

~~~bash
mkdir -p logs
set -o pipefail
python3 etl_m3.py --input-dir input --output-dir output/run-002 --batch-id batch-002 2>&1 | tee logs/batch-002.log
echo $?
diff output/run-001/decisions.csv output/run-002/decisions.csv
diff output/run-001/city_sales.csv output/run-002/city_sales.csv
~~~

| Command | Purpose |
|---|---|
| set -o pipefail | Causes a pipeline of shell commands to fail when Python fails, even if tee works |
| 2>&1 | Redirects standard error to standard output, so logs and errors are captured together |
| pipe | Sends Python output to tee |
| tee | Displays output and also writes it to the specified file |
| diff | Compares two file contents; no displayed differences means identical content |

The two runs use the same inputs but different batch labels and output directories; both should produce identical data outputs. In this fixture, rerunning the same input does not invent new orders. Production idempotency also covers transactional writes and external side effects.

### Step 3. Simulate an actual pipeline failure

Create an isolated copy of the CSV inputs and change the expected SQL revenue intentionally:

~~~bash
mkdir -p input_bad
cp input/*.csv input_bad/
cat > input_bad/expected_city_sales.csv <<'CSV'
city,completed_orders,revenue
Delhi,4,9999
Mumbai,1,1500
CSV

python3 etl_m3.py --input-dir input_bad --output-dir output/run-bad --batch-id batch-bad 2>&1 | tee logs/batch-bad.log
echo $?
~~~

cp copies files without changing the original snapshot. The here-document overwrites only the copied reference. Expected: log shows Pipeline FAILED and City report mismatch against SQL reference, exit code 1. A fresh output/run-bad must not be created because checks fail before output writing. If you had used that name earlier, inspect it rather than treating the older directory as a new result.

Review:

~~~bash
tail -n 12 logs/batch-bad.log
~~~

tail reads the last lines of a file, useful when an error occurred after many messages.

### Step 4. Understand scheduling options

A schedule defines when an execution should be attempted; dependencies determine when it is allowed to proceed. For example, an orchestrator can start a job every day at 02:00 only after the upstream extract succeeds. A retry should use the same batch boundary, not silently select a different set of source records.

| Technology | Scheduling/dependency model |
|---|---|
| Linux | cron for simple time-based execution; limited workflow semantics |
| Airflow | DAG with task dependencies, retry policy and task logs |
| Databricks | Jobs / Lakeflow Jobs for notebook and other supported task orchestration |

Do not create a recurring cron job or Databricks schedule in the participant's free trial for this lab. Review rather than deploy the example schedule:

~~~text
0 2 * * *    <run the approved pipeline with a batch-specific input>
minute hour day-of-month month day-of-week
~~~

The cron expression means daily at 02:00 in the scheduler's configured timezone. Timezone, overlapping runs, upstream availability and failure notification must be explicitly planned.

### Step 5. Define response to a failure

| Signal | Action |
|---|---|
| Input file missing | Pause or fail; check upstream delivery |
| Four known business rejects | Record/quarantine; accepted records may proceed if policy allows |
| Reference output mismatch | Fail validation and do not publish |
| Connection unavailable | Diagnose access/network and retry according to policy |
| Unexpected duplicate in target | Stop; inspect source keys and retry semantics |
| Successful run | Record counts, batch ID, target version and freshness |

**Checkpoint:** prove repeatable output and identify the exact reason one intentionally failed run did not publish.

## Lab 8 - Translate the workflow to PySpark and Databricks

### Scenario

The small Python implementation is suitable for training, but the company plans to process millions of orders daily. Spark executes DataFrame operations across available compute resources. You must preserve the same rule precedence and outputs while changing the execution engine.

This lesson is a guided mapping preview. **Do not create extra paid compute for Module 3.** If a compatible Databricks/Spark session is already available and approved, the following snippet can run there; otherwise review it and execute it in Module 5. This example uses the same six typed sample rows, not a live Oracle connection. No Spark package installation is required on the VM today.

### Step 1. Review the legacy-to-modern mapping

| Legacy operation | Python implementation (Lab 6) | PySpark implementation | SQL implementation |
|---|---|---|---|
| Extract | csv.DictReader | spark.read.csv with schema | SELECT |
| Lookup | Dictionary/set | DataFrame left join | LEFT JOIN |
| Duplicate detection | Counter | Window count | COUNT OVER |
| Expression/rule | if conditions | when / otherwise | CASE |
| Router | accepted/rejected lists | filter | WHERE |
| Union clean records | List concatenation | unionByName | UNION ALL |
| Rollup / Aggregator | Counter and Decimal totals | groupBy / agg | GROUP BY |
| Target | csv writer | Delta or supported file/table write | INSERT/MERGE |

### Step 2. Preview an equivalent DataFrame mapping

In a Python notebook where spark is available, use the following example. It is self-contained for review, using the stable training snapshot. All amounts in the example use decimal values rather than floating-point arithmetic.

~~~python
from decimal import Decimal
from pyspark.sql import functions as F
from pyspark.sql.window import Window

customers_df = spark.createDataFrame(
    [(1, "Delhi"), (2, "Mumbai"), (3, "Delhi"), (4, "Pune")],
    "customer_id int, city string"
)

order_schema = "order_id int, customer_id int, order_date string, amount decimal(10,2), status string"
orders_df = spark.createDataFrame([
    (101, 1, "2026-12-01", Decimal("1200"), "COMPLETED"),
    (102, 1, "2026-12-02", Decimal("800"), "COMPLETED"),
    (103, 2, "2026-12-03", Decimal("1500"), "COMPLETED"),
    (104, 2, "2026-12-04", Decimal("600"), "CANCELLED"),
    (105, 3, "2026-12-05", Decimal("2000"), "COMPLETED"),
    (106, 3, "2026-12-06", Decimal("500"), "PENDING"),
], order_schema)

stage_df = spark.createDataFrame([
    (1, 201, 1, "2026-12-07", Decimal("650"), "PENDING"),
    (2, 202, 99, "2026-12-07", Decimal("200"), "PENDING"),
    (3, 203, 1, "2026-12-07", Decimal("-50"), "PENDING"),
    (4, 204, 2, "2026-12-07", Decimal("300"), "UNKNOWN"),
    (5, 101, 1, "2026-12-07", Decimal("400"), "PENDING"),
    (6, 205, 3, "2026-12-07", Decimal("300"), "COMPLETED"),
], "stage_id int, " + order_schema)

lookup_customers = customers_df.withColumn("customer_found", F.lit(True))
lookup_orders = orders_df.select("order_id").withColumn("order_found", F.lit(True))

joined = (
    stage_df.withColumn("copies", F.count("*").over(Window.partitionBy("order_id")))
    .join(lookup_customers, "customer_id", "left")
    .join(lookup_orders, "order_id", "left")
)

missing = (
    F.col("order_id").isNull() | F.col("customer_id").isNull()
    | F.col("order_date").isNull() | F.col("amount").isNull()
    | F.col("status").isNull()
)

decisions = joined.withColumn(
    "decision",
    F.when(missing, "MISSING_REQUIRED")
     .when(F.col("amount") <= 0, "INVALID_AMOUNT")
     .when(~F.col("status").isin("COMPLETED", "PENDING", "CANCELLED"), "INVALID_STATUS")
     .when(F.col("customer_found").isNull(), "UNKNOWN_CUSTOMER")
     .when(F.col("order_found").isNotNull() | (F.col("copies") > 1), "DUPLICATE_ORDER")
     .otherwise("ACCEPT")
)

accepted_df = decisions.filter(F.col("decision") == "ACCEPT").select(*orders_df.columns)
rejected_df = decisions.filter(F.col("decision") != "ACCEPT")
clean_df = orders_df.unionByName(accepted_df)

city_sales_df = (
    clean_df.filter(F.col("status") == "COMPLETED")
    .join(customers_df, "customer_id")
    .groupBy("city")
    .agg(F.count("*").alias("completed_orders"), F.sum("amount").alias("revenue"))
    .orderBy("city")
)

decisions.select("stage_id", "order_id", "decision").orderBy("stage_id").show()
rejected_df.select("order_id", "decision").show()
city_sales_df.show()
~~~

| PySpark command | What it does |
|---|---|
| spark.createDataFrame | Creates a table-like distributed DataFrame with a specified schema |
| F.col | References a Column expression |
| F.lit | Produces a constant Column value |
| withColumn | Adds or replaces a calculated column |
| Window.partitionBy | Defines groups for the window expression; counts duplicate IDs without dropping rows |
| join(..., 'left') | Retains original records while attaching matched values |
| when / otherwise | Spark equivalent of a SQL CASE expression |
| filter | Retains rows meeting the predicate |
| select | Chooses the required columns and their order |
| unionByName | Combines rows by matching column names |
| groupBy / agg | Defines grouped aggregations |
| show | Triggers computation to display sample results |

Expected 2 accepted, 4 rejected and city report Delhi 4 / 4300, Mumbai 1 / 1500 as before. This is a preview, not a dataset production write. In Module 5 we will read files through Spark with explicit schemas, and in Module 6 we will write Delta tables.

### Step 3. Compare modern architecture patterns

~~~text
Legacy source -> ETL engine -> warehouse -> report

Modern example (not deployed here)
Oracle / files / APIs
          |
  Ingestion task (Python or connector)
          |
     Bronze raw data
          |
  Spark / SQL quality + transformation
          |
     Silver clean data + reject data
          |
     Gold city sales
          |
      Analytics / BI

Orchestration + identity + lineage + monitoring at each layer
~~~

Azure Data Factory could coordinate ingestion or managed data movement; Azure Databricks can run Spark and lakehouse transformations; Azure Data Lake Storage is a possible storage layer. These are conceptual alternatives, not extra resources to provision now. A small pure-SQL transformation may be simpler and cheaper than moving it to Spark.

**Checkpoint:** match the traditional transformations to their SQL/Python/Spark equivalents and explain why Spark is not automatically the best replacement for every legacy task.

## Lab 9 - Lineage, metadata, migration assessment and validation

### Scenario

Your team must recommend whether to retire the legacy job. A successful demonstration alone is insufficient. The migration must be traceable, tested and supportable.

### Step 1. Create a source-to-target mapping specification

| Target field / output | Source | Transformation / condition |
|---|---|---|
| Clean order_id | ORDERS / ORDER_STAGE.order_id | Unique key; accepted stage rows only |
| Clean customer_id | Source orders | Must match CUSTOMERS.customer_id |
| Clean order_date | Source orders | Preserve date |
| Clean amount | Source orders | Positive, preserve decimal precision |
| Clean status | Source orders | Allowed codes |
| Reject stage_id | ORDER_STAGE.stage_id | Trace back to input record |
| Reject decision | Stage + lookup attributes | First failed rule |
| City | CUSTOMERS.city | Lookup using customer_id |
| Completed orders | Clean orders | Count only status COMPLETED |
| Revenue | Clean orders.amount | Sum only status COMPLETED by city |

Data lineage records where information came from, which transformations changed it and which targets depend on it. Metadata describes the data (column type, key, schema, owner, timestamps and transformation details). Logs describe execution events rather than the full definition of data.

~~~text
ORDERS.amount + ORDER_STAGE.amount
      -> M3_ORDER_DECISIONS (accepted filter)
      -> M3_CLEAN_ORDERS
      -> status = COMPLETED
      -> M3_CITY_SALES.revenue
      -> expected_city_sales.csv / city_sales.csv
~~~

### Step 2. Complete a workload assessment

| Assessment question | Example finding | Action |
|---|---|---|
| Which source and target? | Oracle stage, customer lookup, sales report | Document owner, schemas, access |
| What is the workload grain and volume? | One order per row, city aggregation | Measure production volume and growth |
| What custom rules exist? | Required fields, amount, status, lookup, duplicate | Specify exact precedence and null semantics |
| Does it depend on other jobs? | Source complete before transform | Discover upstream/downstream dependencies |
| How is it triggered? | Nightly logical batch | Capture timezone, SLA, retries and backfills |
| Are there complex features? | Lookup/cache, routing, target inserts | Assess semantics and edge cases |
| How are secrets and PII handled? | Database connection, customer lookup | Minimise fields and replace plaintext secrets |
| Performance expectations? | Six example rows; production unknown | Establish real throughput, I/O and skew baseline |
| Licensing and operating expense? | Existing commercial platform | Include migration, compute, support and licence commitments |
| Rollback strategy? | Keep old job and prior validated target | Dual-run with no double-writes to live target |

### Step 3. Prepare a migration plan

1. Inventory workflows, transformation logic, target contracts, schedules, connection configurations and operational history.
2. Identify simple migrations first (filters, joins, aggregations). Separate complex transformations, external scripts, CDC and stateful features.
3. Choose SQL, Python or Spark based on processing location, volume, latency, maintainability and cost; don't assume one platform fits every job.
4. Record expected outcomes and edge cases. Build the replacement using the same contract.
5. Run both paths against a consistent input snapshot; compare outputs and reject reasons.
6. Test failure recovery, replay, backfills, performance and security. Record deviations with owners.
7. Obtain sign-off, switch consumers to the verified target and monitor; retain a rollback plan.

### Step 4. Record migration validation evidence

Fill this checklist using SQL query output and Python run files from today:

| Check | Expected | Actual / pass-fail |
|---|---|---|
| Customers source count | 4 | |
| Original orders | 6 | |
| Batch input | 6 | |
| Accepted | 2 (201, 205) | |
| Rejected | 4 (202, 203, 204, staged 101) | |
| Input = accepted + rejected | 6 = 2 + 4 | |
| Accepted amount | 950 | |
| Accepted completed amount | 300 | |
| Combined clean order count | 8 | |
| Completed count / revenue | 5 / 5800 | |
| Delhi completed count / revenue | 4 / 4300 | |
| Mumbai completed count / revenue | 1 / 1500 | |
| Clean order IDs unique | Yes | |
| Stage decision parity | Six exact decisions match SQL reference | |
| City aggregate parity | Both city reports match | |
| Repeatability | run-001 and run-002 match | |
| Failure behaviour | Exit 1, no new output for bad reference | |
| Source unchanged | 4 customers, 6 orders, 6 NEW stage rows | |

For production, add schema compatibility, null counts, decimal and rounding rules, timestamp/timezone checks, each key/value comparison, aggregate and distribution comparison, volume tests, elapsed times, operational SLA, permissions, alerting, retry and rollback tests. The training result is not a performance benchmark.

### Step 5. Participant challenge

The retailer wants to introduce a new invalid stage order in the future with a missing customer and an invalid amount. According to today's first-match rules, which rejection reason wins? INVALID_AMOUNT if no required fields are NULL. If you instead record all failure reasons, you have changed the contract and must update both baseline and replacement tests. Discuss who approves this change.

Deliver your migration assessment with the chosen modern stack, source-to-target mapping, dependency diagram, six decisions, city report, failure log and completed checklist. No additional Azure resource should be created.

## 2. Troubleshooting reference

| Problem | Likely cause and resolution |
|---|---|
| SSH cannot connect | Confirm VM status, current IP, existing key and source-IP-only SSH rule |
| Oracle not ready | docker ps and logs; wait for database readiness |
| ORA-01017 | Verify SALES_LAB password and FREEPDB1 service |
| ORA-00942 | Verify prior module objects, SHOW USER and SHOW CON_NAME |
| ORA-00955 | M3_ORDER_TARGET already exists; verify structure and reuse instead of dropping it |
| Unexpected baseline count | Check whether Module 2 tests were committed by mistake; consult trainer |
| Export path missing | Check the script succeeded, exact container path and SPOOL commands |
| CSV header error | Inspect head of file; ensure script ran using @ and quoted lowercase aliases |
| Permission denied reading/copying file | Check file owner with ls -l; fix only the affected lab file |
| Decimal conversion error | Source numeric format does not match contract; inspect export, not rounding by guess |
| SQL/Python decisions differ | Compare per stage_id and rule order; inspect null and duplicate handling |
| City totals differ | Verify filter status, join cardinality and source snapshots |
| tee masks failure | Enable Bash set -o pipefail and immediately inspect exit code |
| Spark compute unavailable | Review code only; execute in the later approved Spark lab |
| VM credit/quota issue | Use the existing resources if active; check subscription/remaining credit; avoid upgrades |

## 3. Final verification and Azure cost control

Keep the M3_ practice views, target table, exported files, Python script and run logs for later modules.

Connect again from the VM:

~~~bash
sudo docker exec -it oracle-free sqlplus sales_lab@//localhost:1521/FREEPDB1
~~~

~~~sql
ROLLBACK;
SELECT COUNT(*) AS customers_count FROM customers;
SELECT COUNT(*) AS orders_count FROM orders;
SELECT COUNT(*) AS completed_count, SUM(amount) AS revenue
FROM orders WHERE status = 'COMPLETED';
SELECT process_status, COUNT(*) FROM order_stage GROUP BY process_status;
SELECT COUNT(*) FROM order_status_audit;
SELECT COUNT(*) FROM completed_order_extract;
SELECT COUNT(*) FROM m3_order_target;
SELECT * FROM m3_city_sales ORDER BY city;
~~~

| Object | Expected result |
|---|---|
| CUSTOMERS | 4 |
| ORDERS | 6; completed 4 / 5500 |
| ORDER_STAGE | 6 NEW |
| ORDER_STATUS_AUDIT | 0 |
| COMPLETED_ORDER_EXTRACT | 0 |
| M3_ORDER_TARGET | 8 after incremental reload and rollback of CDC |
| M3_CITY_SALES | Delhi 4 / 4300, Mumbai 1 / 1500 |

Do not delete the VM or Oracle volume between modules. If stopping for the day:

~~~sql
EXIT ROLLBACK
~~~

~~~bash
sudo docker stop oracle-free
exit
~~~

In Azure Portal, Stop the existing VM and verify its state is **Stopped (deallocated)**. Stopping a container alone does not stop VM compute billing. Disks and any other retained billable resources may continue to use credit.

When resuming Module 4, restart the same VM, check its public IP, SSH, start the container, wait for readiness and verify the baseline. The ~/module3-etl folder remains useful for Python file-processing exercises. Delete the resource group only after all training modules and after exporting any work you need to retain.

## 4. What you have built and what comes next

You traced a traditional ETL workflow, built a reference Oracle SQL transformation, exported a controlled snapshot, executed a replacement Python workflow, reconciled the data and tested an intentional failure. You explored full refresh, idempotent incremental load and simulated CDC without altering the operational source. The same logic can be migrated to PySpark and a Databricks lakehouse in the next modules.

## 5. References and further reading

- [Oracle SQL*Plus User's Guide and Reference](https://docs.oracle.com/en/database/oracle/oracle-database/23/sqpug/)
- [Python csv module](https://docs.python.org/3/library/csv.html)
- [Python Decimal arithmetic](https://docs.python.org/3/library/decimal.html)
- [PySpark DataFrame API](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.html)
- [Azure Databricks documentation](https://learn.microsoft.com/en-us/azure/databricks/)
- [Azure free account information](https://azure.microsoft.com/en-us/free/)
