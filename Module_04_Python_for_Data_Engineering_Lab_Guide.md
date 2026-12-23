# Module 4 - Python for Data Engineering (Azure Databricks)

**Modern Data Engineering | Day 2 | Participant Lab Guide**

## 1. Overview and course sequence

For Day 2, the trainer introduces **Module 6 (Databricks fundamentals)** first: workspace, compute, notebook cells, Unity Catalog, managed volumes, and compute lifecycle. Then complete Module 4 (Python) and Module 5 (PySpark). Keep the original module numbers; the advanced Delta Lake and medallion exercises in Module 6 can be revisited after Module 5.

In Module 3 we implemented a retail ETL workflow with Oracle and Python. Today we learn Python from its first statement through file cleaning, Pandas, database access, REST API processing and a reusable ingestion workflow — entirely from a Databricks Python notebook. Module 5 will use the same CSV and JSON files with Spark DataFrames.

~~~text
Retail branch CSV              Oracle order snapshot             Planning API JSON
      |                                 |                                 |
Python standard library             SQLite teaching DB            HTTP client / fixture
      |                                 |                                 |
Validate, quarantine     -----------+---+-----------> Integrate and reconcile
      |                             |                         |
Pandas city report                  |                   Actual vs target report
      +-----------------------------+-------------------------+
                                    |
                           Unity Catalog volume
                                    |
                           Module 5: Spark DataFrames
~~~

### Environment and cost control

| Component | Configuration |
|---|---|
| Workspace | Existing Azure Databricks workspace introduced in Module 6 |
| Notebook | Python; one notebook per module |
| Compute | Approved serverless if available; otherwise existing UC-compatible standard/dedicated all-purpose compute (current LTS runtime) |
| Storage | A writable Unity Catalog managed volume; private per-participant path |
| Libraries | Python standard library, pandas and requests from the notebook environment |
| Database exercise | SQLite in-memory, populated with the Oracle training snapshot |
| External API | Optional permitted GET; deterministic simulated planning response for required work |

**Preflight:** the Azure free account and Azure Databricks trial are distinct. Microsoft's current Azure Databricks trial setup requires an eligible Azure subscription that is not an Azure Free Trial subscription; the Databricks trial DBU credit does not guarantee free Azure infrastructure. Verify workspace/compute access and spending limits before class. Do not instruct participants to upgrade their accounts automatically. If they cannot provision a workspace, use an already-authorised training workspace supplied by the organiser, or the earlier VM-based exercise until access is arranged. Do not create a second cluster or run the Azure VM merely for Module 4. Stop or detach unused compute as appropriate; storage charges may still apply.

### Notebook instructions

1. First complete Module 6A Labs 1–5; they cover creating the workspace, approved compute, catalog/schema/volume and a practice notebook from scratch. No new Azure VM is required.
2. Launch the existing workspace from Azure Portal; choose Workspace > your user training folder > Create (or New) > Notebook. Enter name **Module_04_Python_for_Data_Engineering**, set default language **Python**, and select Create. If the notebook opens immediately, rename it at the top. Select Connect/compute selector at the top right and attach the authorised existing serverless or classic compute.
3. Click the first empty code cell, paste only Cell 1's Python code from this guide (not the fence or output), and press Shift+Enter. Inspect the displayed result. To add the next code cell use + Code between cells (or the cell menu > Add cell below); choose Python. Repeat for every subsequent cell in order, reading the explanation first. Do not use Run all until the storage config has been set and validated. A cell's variables remain available until the Python session restarts.
4. Open Catalog Explorer in a separate tab or via the sidebar, locate the exact catalog > retail_training > training_files and confirm the volume exists. If missing, return to Module 6A Lab 4 for authorised creation. Record your exact catalog and participant ID.
5. The Python cells create module4/input and module4/output, the database fixture and JSON/CSV outputs at the specified paths; do not pre-download or import a notebook. Verify each checkpoint before proceeding.
6. Do not run `apt`, `java`, `venv`, `spark-submit`, Docker or SSH in this notebook. Databricks manages its runtime and pre-existing Spark session.
7. Use an approved private training catalog, schema and volume. Share no credentials or real customer data. The fixtures are synthetic.
8. If a cell fails, read the error, fix the cause and rerun that cell and dependent cells. Do not rerun setup with a different participant folder midway through the lab.

## Lab 1 - Notebook environment, dependencies and durable paths

### Scenario

A new engineer needs to verify that the notebook has the correct Python environment and a durable location for shared file-processing exercises. Unlike a VM, notebook compute may be terminated and recreated; driver memory and temporary files are not durable.

### Cell 1 - Check runtime, packages and catalog access

~~~python
import sys
import importlib.util
from pathlib import Path

print("Python:", sys.version.split()[0])
for name in ("pandas", "requests"):
    print(name, "available:", importlib.util.find_spec(name) is not None)
display(spark.sql("SHOW CATALOGS"))
display(spark.sql("SELECT current_catalog() AS catalog, current_schema() AS schema"))
~~~

| Command | Explanation / use case |
|---|---|
| import sys | Access interpreter/runtime information. |
| sys.version | Reports the Python version provided by compute. |
| importlib.util.find_spec | Check whether a library is installed without importing it. |
| spark.sql() | Execute a SQL statement using the attached Databricks session; here only for storage discovery. |
| display() | Databricks notebook visual output for tables and objects. |

Pandas and Requests are normally preinstalled; if missing, install approved packages via the notebook Environment panel on serverless or a separate `%pip install pandas requests` cell on supported classic compute. Do this before running the remaining cells and use the runtime's supported restart method if required. Recheck imports. Do not upgrade the Databricks-provided PySpark or install Java. On the managed runtime, the environment provides isolation; notebook-scoped libraries or a serverless environment replace a manually created venv. On a self-managed VM, `python -m venv .venv`, `pip install`, `pip freeze` and `pip check` provide isolation/reproducibility. Here we record library versions rather than replacing managed dependencies.

### Cell 2 - Select Module 6's storage location

Edit the three names using the writable catalog/schema/volume from the Module 6 demo. Do not assume every account has a catalog named main or workspace. Choose a unique participant folder on a shared training workspace. If the schema or volume was not introduced yet, use Catalog Explorer to create them (managed volume) with authorised privileges; otherwise ask the trainer for access. Creation requires USE CATALOG, USE SCHEMA and CREATE VOLUME privileges (schema creation also requires CREATE SCHEMA). Reading/writing requires READ VOLUME and WRITE VOLUME plus usage privileges. Do not use DBFS root or a driver /tmp path for Spark-visible datasets.

~~~python
import re
from pathlib import Path

CATALOG = spark.sql("SELECT current_catalog()").first()[0]  # change if not the lab catalog
SCHEMA = "retail_training"                              # change if Module 6 used another
VOLUME = "training_files"                              # existing managed volume
PARTICIPANT = "participant01"                          # change to your assigned unique ID

for value in (CATALOG, SCHEMA, VOLUME, PARTICIPANT):
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", value):
        raise ValueError("Use a simple assigned identifier without spaces or punctuation")
if CATALOG in {"hive_metastore", "system", "samples"}:
    raise ValueError("Select your writable Unity Catalog catalog shown in Module 6")

ROOT = Path(f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{PARTICIPANT}/retail_training")
M4 = ROOT / "module4"
INPUT = M4 / "input"
OUTPUT = M4 / "output"
LOGS = M4 / "logs"
for directory in (INPUT, OUTPUT, LOGS):
    directory.mkdir(parents=True, exist_ok=True)
probe = M4 / "storage_check.txt"
probe.write_text("Notebook can access this volume.\n", encoding="utf-8")
print(probe.read_text(encoding="utf-8"))
print("Training path:", ROOT)
~~~

Expected storage check message. Record the exact ROOT path; Module 5 must use exactly the same values. mkdir creates directories; parents=True creates missing parents and exist_ok=True allows existing directories. `Path` objects work with Python file APIs, while Spark accepts the same volume path converted to str. A volume is governed object storage, not the local disk of the notebook driver. Treat each published file as a complete object; do not rely on append or POSIX atomic rename for cloud storage.

### Cell 3 - Record installed library versions

~~~python
import pandas as pd
import requests
import json

versions = {"python": sys.version.split()[0], "pandas": pd.__version__,
            "requests": requests.__version__}
(M4 / "environment.json").write_text(json.dumps(versions, indent=2), encoding="utf-8")
print(versions)
~~~

No version pin is imposed on the platform. The code uses standard stable APIs and records the actual environment instead of installing a possibly incompatible PySpark or Pandas release.

## Lab 2 - Python variables, collections and control flow

### Scenario

The retailer needs to calculate the net amount after discount and count only completed orders as revenue. Begin with one order and expand to a small collection.

### Cell 4 - Variables and data types

~~~python
from decimal import Decimal

order_id = 101
customer_name = "Asha"
amount = Decimal("1200.00")
discount = Decimal("0.10")
status = "COMPLETED"
is_completed = status == "COMPLETED"
net_amount = amount - amount * discount
print(order_id, customer_name, is_completed)
print(type(order_id), type(customer_name), type(amount), type(is_completed))
print(f"Order {order_id}: INR {net_amount:.2f}")
print("100" + "20", int("100") + int("20"))
~~~

Expected net amount 1080.00, True, and 10020 versus 120. Python is case-sensitive and dynamically typed. A CSV value such as "1200" is text until explicitly converted.

| Concept | Example | Meaning |
|---|---|---|
| Variable | order_id = 101 | Name referring to a value. |
| int | 101 | Whole number, e.g. key/count. |
| str | "Asha" | Text, e.g. customer name. |
| float | 0.1 | Approximate binary fractional value; not ideal for exact money. |
| Decimal | Decimal("1200.00") | Base-10 exact currency input, created from text not float. |
| bool | True | Eligibility or validation result. |
| None | None | Missing value (not exactly SQL NULL semantics). |
| = / == | assignment / equality | Store a value versus compare values. |
| +, -, *, / | amount * discount | Basic arithmetic. |
| f-string | f"{net_amount:.2f}" | Insert formatted values into a string. |

### Cell 5 - Collections and loops

~~~python
order = {"id": 101, "amount": "1200", "status": "COMPLETED"}
orders = [order, {"id": 102, "amount": "800", "status": "COMPLETED"}]
orders.append({"id": 104, "amount": "600", "status": "CANCELLED"})
orders.append({"id": 106, "amount": "500", "status": "PENDING"})
known_customers = {1, 2, 3, 4}
allowed_statuses = ("COMPLETED", "PENDING", "CANCELLED")
print(order["id"], order.get("city", "UNKNOWN"))
print(len(orders), 2 in known_customers, sorted({r["id"] for r in orders}))

revenue = Decimal("0")
for record in orders:
    if record["status"] == "COMPLETED":
        revenue += Decimal(record["amount"])
    elif record["status"] == "CANCELLED":
        print("Cancelled:", record["id"])
    else:
        print("Pending:", record["id"])
print("Revenue:", revenue)

attempt = 1
while attempt <= 3:
    print("Practice attempt", attempt)
    attempt += 1
for position, record in enumerate(orders, start=1):
    print(position, record["id"])
~~~

Expected 4 records, revenue 2000, three practice attempts. `enumerate` yields position and item. Challenge: count pending orders separately.

| Concept | Purpose / scenario |
|---|---|
| dictionary | Key-value record; similar to JSON or one table row. |
| list | Mutable ordered sequence of records, starts at index 0. |
| set | Unique values and fast membership; no guaranteed order. |
| tuple | Immutable ordered sequence. |
| get(key, default) | Optional attribute without KeyError. |
| append(), len(), in | Add item, count, test membership. |
| comprehension | Build a set/list/dict from elements. |
| if / elif / else | Conditional processing, like SQL CASE. |
| for / while | Iterate items or repeat while a condition holds. |
| and / or / not, break / continue | Combine conditions, exit or skip iterations. |

Indentation defines blocks; use four spaces. Pandas and Spark can express large tabular operations without explicit Python loops.

## Lab 3 - Reusable functions and error handling

### Scenario

The branch systems produce inconsistent currency and status values. Centralise validation so every notebook cell uses the same business contract. Functions stay defined in the notebook session; for multi-notebook production reuse move them to an approved workspace Python module or packaged library, rather than copying code everywhere.

### Cell 6 - Define and test validation rules

~~~python
from decimal import Decimal, InvalidOperation

def parse_amount(value):
    """Return a finite, positive exact amount with at most two decimal places."""
    try:
        text = str(value).strip()
        if not re.fullmatch(r"[0-9]+(?:\.[0-9]{1,2})?", text):
            raise ValueError("Amount must use plain decimal notation, up to two decimals")
        amount = Decimal(text)
        if not amount.is_finite() or amount <= 0:
            raise ValueError("Amount must be finite and positive")
        if amount > Decimal("99999999.99"):
            raise ValueError("Amount exceeds DECIMAL(10,2) range")
        return amount.quantize(Decimal("0.01"))
    except (InvalidOperation, TypeError) as exc:
        raise ValueError("Invalid currency number") from exc

def normalize_status(value):
    result = str(value).strip().upper()
    if result not in {"COMPLETED", "PENDING", "CANCELLED"}:
        raise ValueError("Unknown order status")
    return result

for value in [" 1200.00 ", "-10", "abc", "", "NaN", "3.141", "800"]:
    try:
        print(repr(value), "->", parse_amount(value))
    except ValueError as exc:
        print(repr(value), "REJECT:", exc)
print(normalize_status(" completed "))
~~~

Expected only 1200.00 and 800.00 accepted; normalized status COMPLETED. The plain-decimal contract additionally matches Module 5's Spark validation.

| Concept | Explanation |
|---|---|
| def, parameter, return | Define reusable function, receive input and return result. |
| docstring | Describes the function contract. |
| str(), strip(), upper() | Convert to text, remove whitespace, normalize status case. |
| re.fullmatch | Check the complete string against the declared format; + means one or more digits, ? means optional group. |
| Decimal.quantize | Express money at two decimal places after checking precision. |
| try / except | Run guarded code and handle expected failures. |
| raise / raise ... from exc | Signal invalid input and retain the cause. |
| repr() | Show diagnostic representation including whitespace. |

An exception is a signal of an error, not necessarily a complete pipeline failure. A calling function can route a bad row to quarantine or stop a failed source. `finally` runs even after failure; `with` manages file handles and connections automatically.

## Lab 4 - Reading and writing CSV, JSON and text files

### Scenario

A branch uploads a CSV with missing amounts, duplicate orders, unknown customers and unexpected statuses. Preserve the raw input, produce qualified rows and retain reject reasons. This separate synthetic branch batch does not change the Oracle ORDERS or ORDER_STAGE tables.

### Cell 7 - Create sample files in the volume

~~~python
import csv
import json

branch_csv = """order_id,customer_id,amount,status
301,1,1200.00, completed
302,2,800.00,PENDING
303,3,-50,COMPLETED
304,99,400,COMPLETED
305,1,abc,COMPLETED
301,1,1200.00,COMPLETED
306,3,,COMPLETED
307,4,350,SHIPPED
308,4,250,CANCELLED
309,2,500,completed
"""
customer_data = [
    {"customer_id": 1, "city": "Delhi"},
    {"customer_id": 2, "city": "Mumbai"},
    {"customer_id": 3, "city": "Delhi"},
    {"customer_id": 4, "city": "Pune"},
]
(INPUT / "branch_orders.csv").write_text(branch_csv, encoding="utf-8")
(INPUT / "customers.json").write_text(json.dumps(customer_data, indent=2), encoding="utf-8")
(INPUT / "notes.txt").write_text("Branch training batch: 10 records. Preserve raw input.\n", encoding="utf-8")
print([p.name for p in INPUT.iterdir()])
~~~

These are fixed synthetic input files, so re-running the fixture cell is intentional. For real source data never overwrite raw files or uploaded evidence. The three files are visible in Catalog Explorer under the volume and participant folder.

### Cell 8 - Inspect the files

~~~python
for p in sorted(INPUT.glob("*")):
    if p.is_file():
        print(p.name, p.stat().st_size, "bytes")

with (INPUT / "branch_orders.csv").open(encoding="utf-8", newline="") as fh:
    reader = csv.DictReader(fh)
    print("CSV columns:", reader.fieldnames)
    raw_rows = list(reader)
print("CSV rows:", len(raw_rows), "first:", raw_rows[0])
print("Amount type:", type(raw_rows[0]["amount"]))
with (INPUT / "customers.json").open(encoding="utf-8") as fh:
    customers = json.load(fh)
print("JSON type:", type(customers), "first:", customers[0])
print("Customer ID type:", type(customers[0]["customer_id"]))
print((INPUT / "notes.txt").read_text(encoding="utf-8"))
~~~

Expected 10 CSV rows and 4 customer objects. CSV amount is str; JSON ID is int. CSV has flat fields, JSON supports typed primitives, arrays and nested objects; plain text is useful for logs. None automatically enforces business keys. `list(reader)` is suitable for this small batch, not millions of rows.

| API | Meaning / use case |
|---|---|
| Path / join operator `/` | Portable path handling; joins directory/file segments. |
| glob("*") / iterdir() | Find files in a known input folder. |
| is_file(), stat().st_size | Determine object type and byte size. |
| with path.open(...) | Close file even on exception. |
| encoding="utf-8" | Explicit text encoding. |
| newline="" | Let the CSV reader/writer handle line breaks. |
| csv.DictReader | Convert headers and fields to a dictionary per record. |
| json.load / json.loads | Parse a file / text string into Python objects. |
| read_text / write_text | Read or replace a small UTF-8 file. |

### Cell 9 - Validate and quarantine malformed business records

First-match contract: parse positive integer IDs; validate exact positive amount; normalise allowed status; verify known customer; reject duplicate IDs after first valid row. Maintain source record number for deterministic Spark comparison in Module 5.

~~~python
BRANCH_FIELDS = ["order_id", "customer_id", "amount", "status"]
def write_csv(path, fields, records):
    with Path(path).open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerows(records)

known_ids = {r["customer_id"] for r in customers}
accepted, rejected, seen = [], [], set()
with (INPUT / "branch_orders.csv").open(encoding="utf-8", newline="") as fh:
    reader = csv.DictReader(fh)
    if reader.fieldnames != BRANCH_FIELDS:
        raise ValueError("Unexpected branch header")
    for record_no, row in enumerate(reader, start=1):
        reason = None
        try:
            if None in row or any(row[k] is None for k in BRANCH_FIELDS):
                raise ValueError("Malformed CSV record")
            if not all(re.fullmatch(r"[0-9]+", row[k].strip()) for k in ("order_id", "customer_id")):
                reason = "INVALID_ID"
                raise ValueError(reason)
            oid, cid = int(row["order_id"]), int(row["customer_id"])
            if min(oid, cid) <= 0 or max(oid, cid) > 9223372036854775807:
                reason = "INVALID_ID"
                raise ValueError(reason)
            reason = "INVALID_AMOUNT"
            amount = parse_amount(row["amount"])
            reason = "INVALID_STATUS"
            status = normalize_status(row["status"])
            reason = "UNKNOWN_CUSTOMER"
            if cid not in known_ids:
                raise ValueError(reason)
            reason = "DUPLICATE_ORDER_ID"
            if oid in seen:
                raise ValueError(reason)
            seen.add(oid)
            accepted.append({"source_record_no": record_no, "order_id": oid, "customer_id": cid,
                             "amount": str(amount), "status": status})
        except (ValueError, TypeError):
            rejected.append({"source_record_no": record_no,
                             **{k: row.get(k) for k in BRANCH_FIELDS},
                             "reason": reason or "MALFORMED_RECORD"})

write_csv(OUTPUT / "branch_clean.csv", ["source_record_no", *BRANCH_FIELDS], accepted)
write_csv(OUTPUT / "branch_rejected.csv", ["source_record_no", *BRANCH_FIELDS, "reason"], rejected)
revenue = sum((Decimal(r["amount"]) for r in accepted if r["status"] == "COMPLETED"), Decimal("0.00"))
branch_summary = {"input": len(accepted) + len(rejected), "accepted": len(accepted),
                  "rejected": len(rejected), "completed_revenue": str(revenue)}
(OUTPUT / "branch_summary.json").write_text(json.dumps(branch_summary, indent=2), encoding="utf-8")
print(branch_summary)
display(pd.DataFrame(accepted))
display(pd.DataFrame(rejected))
assert (len(accepted), len(rejected), revenue) == (4, 6, Decimal("1700.00"))
~~~

| Record number | Order ID | Expected decision |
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

`int` converts text to integer; `enumerate(start=1)` preserves record order; `seen.add` records accepted keys; `csv.DictWriter` writes explicit headers and dictionaries; `**` unpacks a dictionary, `*` unpacks fields. `sum` with Decimal start produces exact monetary totals; `assert` is a learning checkpoint, not a replacement for production validation (which should raise explicit errors). Input 10 = 4 + 6. The raw input is unchanged.

## Lab 5 - Pandas data inspection, joins and aggregation

### Scenario

The analyst wants to understand data quality and report revenue by city. Pandas is suitable for small tabular datasets in Python's notebook process. It is not a distributed Spark DataFrame.

### Cell 10 - Profile the raw CSV

~~~python
raw_pd = pd.read_csv(INPUT / "branch_orders.csv", dtype="string")
display(raw_pd.head())
print("Shape:", raw_pd.shape)
print("Types:\n", raw_pd.dtypes)
print("Null counts:\n", raw_pd.isna().sum())
display(raw_pd.loc[raw_pd["order_id"].duplicated(keep=False)])
raw_pd["amount_parsed"] = pd.to_numeric(raw_pd["amount"], errors="coerce")
display(raw_pd.loc[raw_pd["amount_parsed"].isna(), ["order_id", "amount"]])
~~~

Expected 10 x 4 raw shape, two duplicate appearances of order 301, one raw missing amount, two missing after numeric conversion (abc and blank). Numeric conversion here is profiling only; currency remains exact in the validated pipeline.

### Cell 11 - Enrich accepted orders and calculate revenue

~~~python
clean_pd = pd.read_csv(OUTPUT / "branch_clean.csv", dtype={"amount": "string", "status": "string"})
customers_pd = pd.read_json(INPUT / "customers.json")
clean_pd["amount_paise"] = clean_pd["amount"].map(lambda x: int(parse_amount(x) * 100))
enriched_pd = clean_pd.merge(customers_pd, on="customer_id", how="left", validate="many_to_one", indicator=True)
if (enriched_pd["_merge"] != "both").any():
    raise ValueError("Customer lookup failed")
completed_pd = enriched_pd.loc[enriched_pd["status"] == "COMPLETED"].copy()
branch_report = (completed_pd.groupby("city", as_index=False)
                 .agg(completed_orders=("order_id", "size"), revenue_paise=("amount_paise", "sum"))
                 .sort_values("city"))
branch_report["revenue_inr"] = branch_report["revenue_paise"].map(lambda n: f"{n // 100}.{n % 100:02d}")
branch_report = branch_report[["city", "completed_orders", "revenue_inr"]]
display(branch_report)
# Write as one complete CSV object (rather than appending on object storage).
(OUTPUT / "branch_city_sales.csv").write_text(branch_report.to_csv(index=False), encoding="utf-8")
~~~

Expected Delhi 1 / 1200.00, Mumbai 1 / 500.00. `dtype` controls types; `isna` checks nulls; `duplicated(keep=False)` marks every duplicate key; `loc` selects records by condition; `map(lambda ...)` applies a function; `merge` is a relational join; validate="many_to_one" prevents duplicate right dimension keys; `indicator` adds match status; `groupby().agg()` is SQL GROUP BY; `sort_values` is ORDER BY; `index=False` omits the artificial row index. Integer paise prevents binary floating-point summation error for these small amounts. Avoid indiscriminate dropna/drop_duplicates: business records may be lost silently. For very large data use Spark in Module 5.

## Lab 6 - Connect to a database and execute SQL from Python

### Scenario

An enterprise engineer retrieves rows through a database driver rather than hardcoding all operational data. Module 1–3 Oracle is on an Azure VM with its listener correctly bound to 127.0.0.1. Databricks' localhost is its own compute process, not the Azure VM. Do not open Oracle's port to the internet or assume a private routing configuration. For a reliable trial-account demo we import the prior snapshot (or equivalent fixture), populate a temporary SQLite database and exercise the genuine database connection/cursor/bind-variable protocol. SQLite runs in process, so it is not a demonstration of Oracle networking. The optional Oracle API pattern is explained below.

### Cell 12 - Prepare the original Oracle snapshot

The fixture below matches Module 1 original six orders, not the Module 3 combined target. Optionally upload the Module 3 `input/orders.csv` and `input/customers.csv` via Catalog Explorer into this notebook's INPUT folder as `m3_orders.csv` and `m3_customers.csv`, then set USE_UPLOADED_M3=True. The files contain synthetic data only and join on customer_id. If no export is available, leave False. The report must remain 4 completed orders / INR 5500.

~~~python
USE_UPLOADED_M3 = False
ORACLE_FIELDS = ["order_id", "customer_id", "order_date", "amount", "status", "city"]
oracle_fixture = """order_id,customer_id,order_date,amount,status,city
101,1,2026-12-01,1200.00,COMPLETED,Delhi
102,1,2026-12-02,800.00,COMPLETED,Delhi
103,2,2026-12-03,1500.00,COMPLETED,Mumbai
104,2,2026-12-04,600.00,CANCELLED,Mumbai
105,3,2026-12-05,2000.00,COMPLETED,Delhi
106,3,2026-12-06,500.00,PENDING,Delhi
"""
if USE_UPLOADED_M3:
    with (INPUT / "m3_customers.csv").open(encoding="utf-8", newline="") as fh:
        uploaded_customers = list(csv.DictReader(fh))
    city_lookup = {int(r["customer_id"]): r["city"] for r in uploaded_customers}
    if len(city_lookup) != len(uploaded_customers):
        raise ValueError("Duplicate uploaded customer reference")
    with (INPUT / "m3_orders.csv").open(encoding="utf-8", newline="") as fh:
        oracle_rows = [{**r, "city": city_lookup[int(r["customer_id"])]} for r in csv.DictReader(fh)]
    snapshot_source = "Module 3 exported Oracle CSVs"
else:
    oracle_rows = list(csv.DictReader(oracle_fixture.splitlines()))
    snapshot_source = "Synthetic fixture matching Oracle baseline"
print(snapshot_source)
write_csv(INPUT / "oracle_source.csv", ORACLE_FIELDS, oracle_rows)
print("Source count:", len(oracle_rows))
assert len(oracle_rows) == 6
~~~

### Cell 13 - Connect, create a teaching table and query using bind variables

~~~python
import sqlite3
from contextlib import closing
from datetime import date

with closing(sqlite3.connect(":memory:")) as conn:
    cursor = conn.cursor()
    cursor.execute("""CREATE TABLE orders (
        order_id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL,
        order_date TEXT NOT NULL, amount_paise INTEGER NOT NULL CHECK(amount_paise > 0),
        status TEXT NOT NULL, city TEXT NOT NULL)""")
    cursor.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?)", [
        (int(r["order_id"]), int(r["customer_id"]), date.fromisoformat(r["order_date"]).isoformat(),
         int(parse_amount(r["amount"]) * 100), normalize_status(r["status"]), r["city"])
        for r in oracle_rows
    ])
    conn.commit()
    cursor.execute("SELECT order_id, city, amount_paise FROM orders WHERE status = ? ORDER BY order_id", ("COMPLETED",))
    selected = cursor.fetchall()
    print("Completed rows:", selected)
    cursor.execute("SELECT COUNT(*), SUM(amount_paise) FROM orders WHERE status = ?", ("COMPLETED",))
    completed_count, revenue_paise = cursor.fetchone()
    print(completed_count, Decimal(revenue_paise) / 100)
    cursor.execute("SELECT order_id, customer_id, order_date, amount_paise, status, city FROM orders ORDER BY order_id")
    extracted = []
    while True:
        batch = cursor.fetchmany(2)
        if not batch:
            break
        for oid, cid, day, paise, status, city in batch:
            extracted.append(dict(zip(ORACLE_FIELDS, (oid, cid, day, f"{Decimal(paise)/100:.2f}", status, city))))
    cursor.close()

assert (completed_count, revenue_paise, len(extracted)) == (4, 550000, 6)
write_csv(OUTPUT / "oracle_orders.csv", ORACLE_FIELDS, extracted)
print("Exported six records to", OUTPUT / "oracle_orders.csv")
~~~

Expected selected IDs 101, 102, 103, 105; completed revenue 5500; six exported records. `sqlite3.connect` opens a real DB-API connection; `:memory:` creates an ephemeral database in the notebook process. `closing` closes the connection. `cursor.execute` sends one statement; `executemany` applies parameterized DML to multiple rows; `?` is SQLite's bind syntax, passed separately as tuple (`("COMPLETED",)` is a one-item tuple); `commit` commits inserts to this temporary table only. `fetchone/fetchmany/fetchall` retrieve result rows; `fetchmany` illustrates bounded batches. `zip` combines fields with values. No changes occur to real Oracle.

### Oracle integration pattern (discussion, not a required execution cell)

If a trainer has approved private network connectivity to Oracle, the `oracledb` Thin driver can use `oracledb.connect(user=..., password=..., dsn="private-host:1521/FREEPDB1")`, `conn.cursor()`, `cursor.execute("SELECT ... WHERE status=:status", status="COMPLETED")` and `fetchmany(...)`. Install a compatible driver only if necessary, obtain the password from an approved managed secret store, and use a read-only account. Never hardcode secrets in notebooks. No connection from Databricks to Module 1's loopback listener is assumed. For this training the safe handoff is the CSV export, not a public listener.

## Lab 7 - REST API ingestion and JSON response processing

### Scenario

The sales target planning service is a separate source from Oracle. An API response may contain a list of objects, wrong content type, an error status or invalid data. Databricks egress policy may prevent public HTTP requests; the required path uses an explicitly labelled in-memory simulated HTTP response, so the results do not depend on an external service or a second Azure VM. An optional real HTTP GET demonstrates networking if allowed.

| HTTP concept | Meaning |
|---|---|
| Endpoint / resource | URL that represents a business object or collection. |
| GET | Request read-only resource. |
| POST / PUT / PATCH / DELETE | Create, replace, partially update or request deletion. Not used here. |
| 200 / 404 | Success / not found. |
| 401 / 403 | Authentication missing or invalid / access forbidden. |
| 429 / 5xx | Rate limiting / server failure; selected transient cases can be retried. |
| Headers / Content-Type | Metadata and response format. |

### Cell 14 - Optional real HTTP GET

The public JSONPlaceholder endpoint is a demonstration service, not the retailer's API. Run only if the workspace owner permits outbound calls. It receives no training data or credentials. Leave False for participants who have restricted internet or want a completely deterministic lab.

~~~python
RUN_LIVE_GET = False
if RUN_LIVE_GET:
    try:
        response = requests.get("https://jsonplaceholder.typicode.com/posts/1", timeout=(3, 10))
        response.raise_for_status()
        print("HTTP", response.status_code, response.headers.get("Content-Type"))
        print(response.json())
    except requests.RequestException as exc:
        print("Live demo unavailable; continue with fixture:", type(exc).__name__)
else:
    print("Live demo skipped; no external request made.")
~~~

`requests.get` performs an HTTP GET; timeout=(3,10) is a connect/read timeout (not an overall deadline); raise_for_status raises for 4xx/5xx; json decodes JSON; header indicates media type. A production client needs HTTPS, secret management, pagination, rate limits and bounded retries.

### Cell 15 - Implement a mock response and shared validation

~~~python
PLANNING_FIXTURE = {
    "currency": "INR",
    "targets": [{"city": "Delhi", "target_inr": "4500.00"},
                {"city": "Mumbai", "target_inr": "1800.00"},
                {"city": "Pune", "target_inr": "1000.00"}]
}

class FixtureResponse:
    """Small teaching stand-in for requests.Response; no network call."""
    def __init__(self, status_code, payload):
        self.status_code = status_code
        self.headers = {"Content-Type": "application/json"}
        self.body = json.dumps(payload)
    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"Simulated HTTP {self.status_code}")
    def json(self):
        return json.loads(self.body)

def mock_get(endpoint, timeout=(3, 10)):
    if endpoint == "/api/v1/city-targets":
        return FixtureResponse(200, PLANNING_FIXTURE)
    return FixtureResponse(404, {"error": "Resource not found"})

def fetch_targets(endpoint="/api/v1/city-targets", http_get=mock_get):
    response = http_get(endpoint, timeout=(3, 10))
    response.raise_for_status()
    if "application/json" not in response.headers.get("Content-Type", "").lower():
        raise ValueError("Response is not JSON")
    payload = response.json()
    if not isinstance(payload, dict) or payload.get("currency") != "INR":
        raise ValueError("Unexpected JSON or currency")
    targets = payload.get("targets")
    if not isinstance(targets, list) or not targets:
        raise ValueError("Missing or empty targets")
    seen_cities = set()
    for row in targets:
        if not isinstance(row, dict) or not isinstance(row.get("city"), str):
            raise ValueError("Invalid target")
        city = row["city"]
        if not city or city != city.strip() or city in seen_cities:
            raise ValueError("Missing, unnormalised or duplicate city")
        seen_cities.add(city)
        parse_amount(row.get("target_inr"))
    return payload

api_payload = fetch_targets()
(OUTPUT / "api_targets.json").write_text(json.dumps(api_payload, indent=2), encoding="utf-8")
print("Simulated API target count:", len(api_payload["targets"]))
display(pd.DataFrame(api_payload["targets"]))
~~~

Expected three target records. A class groups data and methods; `__init__` sets instance properties, `self` refers to the instance. `http_get` is a callable parameter (dependency injection): test with mock_get, or use a real `requests.get` only with the correct authorised planning endpoint and network. Mock HTTP 404 is intentionally simulated, not a live service failure. `isinstance` protects against unexpected JSON shape; set tracks duplicate cities. This saved nested JSON will be exploded into rows in Module 5.

## Lab 8 - Reusable ingestion pipeline with configuration and logs

### Scenario

Produce one city-level actual versus target report. Use the six-order database export and planning response. Every run has a unique ID, validated results and durable logs. We do not append to log files on object storage; buffer the messages and write each complete log once. We also avoid POSIX rename assumptions for volume files, using a success marker as a teaching publication convention.

### Cell 16 - Define configuration and report function

~~~python
from datetime import datetime, timezone
import uuid
import logging
import io

CONFIG = {"source": str(OUTPUT / "oracle_orders.csv"),
          "endpoint": "/api/v1/city-targets", "currency": "INR"}
(M4 / "config.json").write_text(json.dumps(CONFIG, indent=2), encoding="utf-8")

def build_report(source_path, payload):
    targets = {r["city"]: parse_amount(r["target_inr"]) for r in payload["targets"]}
    zero = Decimal("0.00")
    totals = {city: zero for city in targets}
    counts = {city: 0 for city in targets}
    seen = set()
    n, completed, source_revenue = 0, 0, zero
    with Path(source_path).open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames != ORACLE_FIELDS:
            raise ValueError("Unexpected Oracle snapshot schema")
        for row in reader:
            n += 1
            if None in row or any(row[k] is None for k in ORACLE_FIELDS):
                raise ValueError("Malformed record")
            oid, cid = int(row["order_id"]), int(row["customer_id"])
            if oid <= 0 or cid <= 0 or oid in seen:
                raise ValueError("Invalid or duplicate order ID")
            seen.add(oid)
            date.fromisoformat(row["order_date"])
            amount = parse_amount(row["amount"])
            status = normalize_status(row["status"])
            city = row["city"]
            if city not in targets:
                raise ValueError("Missing planning target for source city")
            if status == "COMPLETED":
                totals[city] += amount
                counts[city] += 1
                completed += 1
                source_revenue += amount
    if n == 0:
        raise ValueError("Source snapshot is empty")
    report = [{"city": city, "completed_orders": counts[city],
               "revenue_inr": f"{totals[city]:.2f}", "target_inr": f"{targets[city]:.2f}",
               "variance_inr": f"{totals[city] - targets[city]:.2f}"} for city in sorted(targets)]
    if sum(r["completed_orders"] for r in report) != completed or sum(Decimal(r["revenue_inr"]) for r in report) != source_revenue:
        raise RuntimeError("Reconciliation failed")
    summary = {"source_orders": n, "completed_orders": completed,
               "completed_revenue_inr": f"{source_revenue:.2f}", "report_cities": len(report)}
    return report, summary
~~~

### Cell 17 - Implement a configurable run

~~~python
def run_id(prefix="run"):
    return f"{prefix}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}"

def run_pipeline(config, identifier):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", identifier):
        raise ValueError("Invalid run identifier")
    folder = OUTPUT / "runs" / identifier
    # Single-writer lab: avoid overwriting a prior run; not a concurrent lock.
    folder.mkdir(parents=True, exist_ok=False)
    log_path = LOGS / f"{identifier}.log"
    buffer = io.StringIO()
    logger = logging.getLogger(f"retail.{identifier}")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    logger.addHandler(handler)
    try:
        logger.info("Run started: %s", identifier)
        if config["currency"] != "INR":
            raise ValueError("Only INR supported in this lab")
        source_text = Path(config["source"]).read_text(encoding="utf-8")
        snapshot = folder / "oracle_orders.csv"
        snapshot.write_text(source_text, encoding="utf-8")
        payload = fetch_targets(config["endpoint"])
        (folder / "api_targets.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
        logger.info("API records=%d", len(payload["targets"]))
        report, summary = build_report(snapshot, payload)
        write_csv(folder / "city_targets.csv", list(report[0]), report)
        (folder / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        logger.info("Validated source=%d completed=%d revenue=%s", summary["source_orders"],
                    summary["completed_orders"], summary["completed_revenue_inr"])
        # Write completed log and required outputs before publication marker.
        log_path.write_text(buffer.getvalue(), encoding="utf-8")
        (folder / "_SUCCESS").write_text("complete\n", encoding="utf-8")
        return folder, report, summary
    except Exception as exc:
        # The lab's synthetic data has no secrets. Production logs should be redacted.
        logger.error("Failed: %s: %s", type(exc).__name__, exc)
        log_path.write_text(buffer.getvalue(), encoding="utf-8")
        raise
    finally:
        logger.removeHandler(handler)
        handler.close()
        buffer.close()
~~~

| Component | Explanation |
|---|---|
| CONFIG / json.dumps | Separate environment/path settings from transformation logic. |
| date.fromisoformat | Validate calendar date. |
| datetime.now(timezone.utc), uuid4 | Generate traceable and practically unique run IDs. |
| logging.getLogger / StreamHandler | Route structured timestamped messages to a buffer. |
| io.StringIO | Text in memory; persist once as a complete object. |
| try / except / finally | Log and propagate failure; release resources every time. |
| _SUCCESS | Explicit marker created only after outputs/log exist; consumers ignore incomplete folders. |

This is a small batch pipeline. It reads small snapshots in memory and is not an atomic multi-file transaction. For large data use Spark, immutable/versioned paths, managed orchestration, checkpointing and transactional tables. Azure Databricks Jobs will eventually supply task dependencies, retries and notifications; do not create a scheduled job during this exercise.

### Cell 18 - Execute and inspect results

~~~python
good_id = run_id()
good_folder, report_rows, summary = run_pipeline(CONFIG, good_id)
display(pd.DataFrame(report_rows))
print(summary)
print((LOGS / f"{good_id}.log").read_text(encoding="utf-8"))
assert (good_folder / "_SUCCESS").exists()
assert summary == {"source_orders": 6, "completed_orders": 4,
                   "completed_revenue_inr": "5500.00", "report_cities": 3}
~~~

| City | Completed | Revenue INR | Target INR | Variance INR |
|---|---:|---:|---:|---:|
| Delhi | 3 | 4000.00 | 4500.00 | -500.00 |
| Mumbai | 1 | 1500.00 | 1800.00 | -300.00 |
| Pune | 0 | 0.00 | 1000.00 | -1000.00 |

Do not confuse the original Oracle 5500 with branch completed revenue 1700 or Module 3 combined 5800. Pune has a target but no completed orders; only absent aggregates are zero-filled, not invalid monetary amounts.

## Lab 9 - Simulate failure, recover and reconcile

### Cell 19 - Simulated API 404

~~~python
bad_api_id = run_id("fail-api")
try:
    run_pipeline({**CONFIG, "endpoint": "/not-found"}, bad_api_id)
except requests.HTTPError as exc:
    print("Expected simulated API failure:", exc)
else:
    raise AssertionError("Expected failure did not occur")
assert not (OUTPUT / "runs" / bad_api_id / "_SUCCESS").exists()
print((LOGS / f"{bad_api_id}.log").read_text(encoding="utf-8"))
~~~

### Cell 20 - Invalid source amount

~~~python
bad_source = OUTPUT / "oracle_orders_bad.csv"
valid_text = (OUTPUT / "oracle_orders.csv").read_text(encoding="utf-8")
bad_source.write_text(valid_text.rstrip("\n") + "\n999,1,2026-12-07,-50,COMPLETED,Delhi\n", encoding="utf-8")
bad_data_id = run_id("fail-data")
try:
    run_pipeline({**CONFIG, "source": str(bad_source)}, bad_data_id)
except ValueError as exc:
    print("Expected invalid data failure:", exc)
else:
    raise AssertionError("Expected failure did not occur")
assert not (OUTPUT / "runs" / bad_data_id / "_SUCCESS").exists()
print((LOGS / f"{bad_data_id}.log").read_text(encoding="utf-8"))
~~~

### Cell 21 - Recover with original input and a new ID

~~~python
recovered_folder, recovered_rows, recovered_summary = run_pipeline(CONFIG, run_id("recovered"))
assert report_rows == recovered_rows and summary == recovered_summary
assert (recovered_folder / "_SUCCESS").exists()
assert Decimal(recovered_summary["completed_revenue_inr"]) == Decimal(revenue_paise) / 100
print("PASS: recovered report matches the original and independent SQLite query")
print("Keep this path for Module 5:", ROOT)
~~~

Expected error message and no success marker for each failed run; recovery produces identical report and matches the independent SQLite query. The real Oracle baseline remains unchanged. `assert` confirms controlled classroom expectations. A failure cell is caught so learners can continue with later notebook cells. In production fail the task, alert data owners, retry only transient failures, and use actual job exit/state mechanisms.

## 2. Troubleshooting

| Issue | Resolution |
|---|---|
| Cannot attach compute | Confirm authorised workspace/compute and permissions in Module 6; no automatic upgrade. |
| No writable volume | Verify catalog/schema/volume and READ/WRITE VOLUME; ask trainer for assigned managed volume. |
| /Volumes path not found | Correct all names and participant folder; verify with Catalog Explorer. |
| Python package missing | Use approved notebook Environment or %pip mechanism before running cells. |
| Variable not defined | Re-run prerequisite cells in order; compute restart resets memory. |
| Permission denied / network restricted | Do not expose services; use assigned paths and deterministic fixture. |
| CSV or money conversion error | Inspect source without replacing invalid values with zero. |
| Duplicate lookup joins | Verify dimension key uniqueness and join cardinality. |
| Missing success marker | Read matching log, fix input, retry as a new run. |
| Oracle connectivity | The required path uses SQLite and exported Oracle snapshot; direct Oracle only with approved private route. |

## 3. Final verification and cost control

| Checkpoint | Expected |
|---|---|
| Notebook runtime | Python, Pandas and Requests available |
| Volume | Assigned ROOT accessible; storage probe succeeds |
| Branch raw / clean / rejected | 10 / 4 / 6; exact source record decisions |
| Branch revenue | Delhi 1200, Mumbai 500; total 1700.00 |
| Database export | Six rows; four completed / 5500.00 |
| Planning fixture | Three targets, INR |
| Final report | Delhi 4000, Mumbai 1500, Pune 0 |
| Failure tests | Two expected errors and no success markers |
| Recovery | Same results and independent SQL reconciliation |

Keep INPUT/branch_orders.csv, INPUT/customers.json, OUTPUT/branch_clean.csv, OUTPUT/branch_rejected.csv, OUTPUT/oracle_orders.csv and OUTPUT/api_targets.json. Module 5 reads them from the same ROOT. Volume files survive notebook session shutdown; Python variables do not. Do not delete the volume or Module 4 data before Module 5. If continuing immediately keep the approved compute available; otherwise detach/terminate classic compute or end the serverless session as appropriate. Do not start a new compute merely to preserve files.

## 4. Next steps

We have learned Python, data structures, file I/O, reusable validation, Pandas, database connections, API ingestion and robust batch workflow from a notebook. Module 5 will use the platform-managed Spark session to express the same transformations with DataFrames and Parquet.

References: [Azure Databricks trial](https://learn.microsoft.com/azure/databricks/getting-started/free-trial), [Unity Catalog volumes](https://learn.microsoft.com/azure/databricks/volumes/volume-files), [serverless limitations](https://learn.microsoft.com/azure/databricks/compute/serverless/limitations), [Python tutorial](https://docs.python.org/3/tutorial/), [Pandas](https://pandas.pydata.org/docs/), [Requests](https://requests.readthedocs.io/en/stable/user/quickstart/), [SQLite](https://docs.python.org/3/library/sqlite3.html), [python-oracledb](https://python-oracledb.readthedocs.io/en/stable/).
