# Module 4 - Python for Data Engineering

**Modern Data Engineering | Day 2 | Participant Lab Guide**

## 1. Lab overview

In Modules 1–3, we created a retail database, learned SQL and PL/SQL, and implemented a traditional ETL workflow. In this module, we learn to build data engineering programs using Python from scratch. We start with individual values and collections, move to files and tabular transformations, connect to the existing Oracle database and a REST API, then assemble a reusable pipeline.

### Continuing retail scenario

A retailer receives daily branch sales CSV files, stores its operational orders in Oracle, and receives city-level revenue targets from a planning REST API. Management needs a reliable, traceable sales report. We will preserve raw data, validate records, quarantine invalid entries and reconcile final aggregates.

~~~text
Branch CSV                Oracle Database           Planning REST API
    |                           |                            |
CSV + Python              python-oracledb                 requests
    |                           |                            |
Validation + quarantine     Order snapshot CSV            Targets JSON
    |                           +-------------+--------------+
Pandas report                                  |
                                      Validate and aggregate
                                               |
                                      Actual vs target CSV
                                      Summary + run logs
                                               |
                                      Module 5: PySpark
~~~

### Learning objectives

- Understand variables, types, collections, operators and control flow.
- Write functions and modules, handle exceptions, and isolate dependencies.
- Read and write CSV, JSON and text files; work with file paths.
- Inspect, clean, filter, join and aggregate tabular data with Pandas.
- Execute SQL from Python with Oracle's Thin driver and bind variables.
- Consume REST API responses safely and persist JSON.
- Build configurable, reusable ingestion code with logging and failure handling.

### Infrastructure and cost control

| Component | Configuration |
|---|---|
| Azure subscription | Existing participant account, including free-trial credits where applicable |
| VM | vm-data-training; Ubuntu 24.04 LTS x64; reuse Module 1 |
| Recommended resources | 2 vCPU, 8 GiB RAM; eligible B/D-series equivalent such as D2as_v6 |
| Oracle | Existing oracle-free container, oracle-data volume, FREEPDB1 / SALES_LAB |
| Oracle network | 127.0.0.1:1521 on the VM only |
| Python | Ubuntu Python 3.12 and a dedicated virtual environment |
| Packages | pandas, oracledb, requests |
| API | Local simulated planning service on 127.0.0.1:8000 |
| Work directory | ~/module4-python |

No additional virtual machine, Databricks compute, commercial ETL software, external API account or public listener is required. Trial credits may be consumed by the existing Azure resources. Do not upgrade a trial account solely because a VM family has no quota; select an eligible equivalent or consult the trainer. Stop/deallocate the VM after the session.

### Prerequisites and how to follow this guide

- Complete Modules 1–3, or have the Module 1 Oracle baseline available. Keep the original source tables unchanged.
- Bash commands run on Ubuntu, not PowerShell or SQL*Plus. SQL commands run at SQL> unless explicitly embedded in Python code.
- Each shell block using `cat > file <<'PY'` creates a file. Paste the complete block including the final terminator on its own line. Alternatively create the file with `nano filename`, paste the code, Ctrl+O, Enter, Ctrl+X.
- When a checkpoint differs, investigate before continuing. Never change source data just to obtain an expected result.
- The basic sequence is beginner-friendly; extension questions are optional if training time is limited.

## Lab 1 - Resume the existing environment and isolate Python dependencies

### Scenario

A data engineer joins a team with an existing Oracle server. Installing project dependencies globally may interfere with other applications. The engineer creates an isolated environment instead.

### Step 1. Start the existing VM and verify Oracle

Start the VM in Azure Portal if stopped. Check its current public IP. From Windows PowerShell, use the key created in Module 1:

~~~powershell
ssh -i "$HOME\Downloads\data-training-key.pem" azureuser@<PUBLIC_IP>
~~~

Replace the key path, username and IP with your existing values. On the VM:

~~~bash
whoami
pwd
free -h
df -h /
sudo docker ps -a
sudo docker start oracle-free
sudo docker logs --tail 30 oracle-free
python3 --version
~~~

| Command | Explanation / use case |
|---|---|
| whoami, pwd | Confirm the current user and directory before creating files. |
| free -h | Inspect available memory; -h displays human-readable units. |
| df -h / | Check free space on the root filesystem. |
| docker ps -a | Lists all containers, including stopped ones. |
| docker start | Resumes the existing container while retaining its volume. |
| docker logs --tail 30 | Inspect the last 30 log lines; wait for readiness. |
| python3 --version | Verify the installed interpreter. |

~~~bash
sudo docker exec -it oracle-free sqlplus sales_lab@//localhost:1521/FREEPDB1
~~~

Enter your existing password. At SQL>:

~~~sql
SHOW USER
SHOW CON_NAME
SELECT COUNT(*) FROM customers;
SELECT COUNT(*) FROM orders;
SELECT COUNT(*), SUM(amount) FROM orders WHERE status='COMPLETED';
SELECT process_status, COUNT(*) FROM order_stage GROUP BY process_status;
EXIT ROLLBACK
~~~

Expected: SALES_LAB, FREEPDB1, 4 customers, 6 orders, 4 completed / 5500 revenue, and 6 NEW stage rows if Module 2 was completed. If the source is different, consult the trainer. Module 4 uses SELECT only.

### Step 2. Create the workspace and virtual environment

~~~bash
sudo apt update
sudo apt install -y python3 python3-venv
mkdir -p ~/module4-python/input ~/module4-python/output ~/module4-python/logs
cd ~/module4-python
python3 -m venv .venv
source .venv/bin/activate
python --version
which python
python -m pip install --upgrade pip
python -m pip install pandas oracledb requests
python -m pip check
python -m pip freeze > requirements.txt
cat requirements.txt
~~~

| Command | Explanation |
|---|---|
| apt update | Refreshes package indexes, without upgrading the entire VM. |
| apt install -y | Installs selected Ubuntu packages; -y accepts the install prompt. |
| mkdir -p | Creates directories and parents if absent. |
| cd | Changes working directory. |
| python3 -m venv .venv | Runs the venv module to create a separate Python environment. |
| source .venv/bin/activate | Changes the current shell's PATH to select the isolated interpreter. |
| which python | Confirms the interpreter now points into .venv/bin. |
| python -m pip | Runs the installer belonging to the selected interpreter. |
| pip install --upgrade pip | Updates pip inside this environment only. |
| pip install pandas oracledb requests | Installs compatible stable releases; pip normally excludes pre-releases. |
| pip check | Checks installed dependency consistency. |
| pip freeze > requirements.txt | Captures installed package versions for reproducibility. The > operator writes to a file. |

Never use sudo pip or --break-system-packages. Ubuntu itself relies on system Python. To recreate a compatible environment use `python -m pip install -r requirements.txt`. A freeze file is an environment snapshot rather than a universal lockfile. If package downloads are blocked, ask the trainer for approved Python 3.12 x64 wheels; do not disable certificate verification.

~~~bash
python -c "import pandas, oracledb, requests; print(pandas.__version__, oracledb.__version__, requests.__version__)"
~~~

The -c flag runs a short code string. import loads a package; __version__ reports its version. Expect three version numbers. After each new SSH login, run `cd ~/module4-python` and `source .venv/bin/activate`.

## Lab 2 - Python variables, collections and control flow

### Scenario

The finance team wants a script to calculate order amounts and include only completed orders in revenue. Before working with thousands of records, we practice with one record and a small list.

### Step 1. Variables, data types and operators

~~~bash
cat > basics.py <<'PY'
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
PY
python basics.py
~~~

Expected net amount 1080.00 and True.

| Concept | Example | Explanation / use case |
|---|---|---|
| Variable | order_id = 101 | Associates a name with a value. |
| int | 101 | Whole numbers: record count, customer ID. |
| str | "Asha" | Text: city, status, source field. |
| float | 0.1 | Approximate binary decimal; not suitable for exact currency. |
| Decimal | Decimal("1200.00") | Exact base-10 input for currency. |
| bool | True / False | Validation and eligibility. |
| None | None | Missing value; not identical to SQL NULL semantics. |
| = and == | x = 5; x == 5 | Assignment versus equality comparison. |
| + - * / | amount * discount | Arithmetic operators. |
| type() | type(amount) | Inspect the current value's type. |
| f-string | f"{net_amount:.2f}" | Interpolate a formatted decimal value. |

Python is dynamically typed and case-sensitive. CSV fields initially arrive as strings: "100" + "20" yields "10020", while int("100") + int("20") yields 120. Use Decimal constructed from strings for monetary values.

### Step 2. Collections and conditions

~~~bash
cat > collections_demo.py <<'PY'
from decimal import Decimal

order = {"id": 101, "amount": "1200", "status": "COMPLETED"}
orders = [order, {"id": 102, "amount": "800", "status": "COMPLETED"}]
orders.append({"id": 104, "amount": "600", "status": "CANCELLED"})
orders.append({"id": 106, "amount": "500", "status": "PENDING"})
known_customers = {1, 2, 3, 4}
allowed_statuses = ("COMPLETED", "PENDING", "CANCELLED")
print(order["id"], order.get("city", "UNKNOWN"))
print(orders[0], len(orders), 2 in known_customers)
print(sorted({r["id"] for r in orders}))

revenue = Decimal("0")
for record in orders:
    if record["status"] == "COMPLETED":
        revenue += Decimal(record["amount"])
    elif record["status"] == "CANCELLED":
        print("Cancelled:", record["id"])
    else:
        print("Not completed:", record["id"])
print("Revenue:", revenue)

attempt = 1
while attempt <= 3:
    print("Practice attempt", attempt)
    attempt += 1

for position, record in enumerate(orders, start=1):
    print(position, record["id"])
PY
python collections_demo.py
~~~

Expected revenue 2000; cancelled 104; pending 106; three practice attempts.

| Concept | Explanation |
|---|---|
| dict | Key-value record, similar to a JSON object. |
| list | Ordered mutable collection; index begins at 0. |
| tuple | Ordered immutable sequence, useful for fixed fields. |
| set | Unique values and membership tests; no guaranteed iteration order. |
| dict[key], dict.get() | Required access raises KeyError if missing; get allows a default. |
| append(), len(), in | Add an item, count items, test membership. |
| comprehension | {r["id"] for r in orders} builds a set from records. |
| if / elif / else | Choose one path based on conditions; comparable to CASE in SQL. |
| for | Iterates through items. |
| while | Repeats while true; ensure the condition eventually becomes false. |
| += | Adds and assigns back to the same variable. |
| enumerate() | Returns a position and record, useful for error traceability. |
| and / or / not | Combine Boolean conditions. |
| break / continue | Exit the loop or skip the current iteration. |

Indentation defines a block; use four spaces. Challenge: count PENDING rows separately while leaving revenue unchanged. SQL works on sets; Python loops process individual records. For large volumes prefer vectorised or distributed processing.

## Lab 3 - Reusable functions, modules and exception handling

### Scenario

Branch systems submit inconsistent amounts and status strings. Instead of repeatedly copying business logic, create one validation module.

~~~bash
cat > rules.py <<'PY'
from decimal import Decimal, InvalidOperation

def parse_amount(value):
    """Convert a source value to an exact positive currency amount."""
    try:
        amount = Decimal(str(value).strip())
        if not amount.is_finite() or amount <= 0:
            raise ValueError("Amount must be finite and positive")
        if amount != amount.quantize(Decimal("0.01")):
            raise ValueError("Amount has more than two decimal places")
        return amount.quantize(Decimal("0.01"))
    except (InvalidOperation, TypeError) as exc:
        raise ValueError("Amount is not a valid currency number") from exc

def normalize_status(value):
    status = str(value).strip().upper()
    if status not in {"COMPLETED", "PENDING", "CANCELLED"}:
        raise ValueError("Unknown order status")
    return status
PY
cat > function_demo.py <<'PY'
from rules import parse_amount, normalize_status

for raw in [" 1200.00 ", "-10", "abc", "", "NaN", "3.141", "800"]:
    try:
        print(repr(raw), "->", parse_amount(raw))
    except ValueError as exc:
        print(repr(raw), "REJECT:", exc)
print(normalize_status(" completed "))
PY
python function_demo.py
~~~

Expected: 1200.00 and 800.00 accepted; negative, invalid, blank, NaN and excess precision rejected; status COMPLETED.

| Concept | Explanation |
|---|---|
| def | Defines a function; call it to execute its body. |
| Parameter / argument | value is the parameter; parse_amount("800") passes an argument. |
| return | Returns a result to the caller. |
| docstring | Describes the function. |
| from ... import | Reuse objects from another module. |
| strip(), upper() | Remove surrounding whitespace and normalise case. |
| try / except | Attempt an operation and handle known exceptions. |
| raise | Signal failure explicitly instead of returning misleading data. |
| raise ... from exc | Preserve the original cause. |
| is_finite(), quantize() | Reject special numeric values and enforce decimal precision. |
| repr() | Diagnostic representation including whitespace/quotes. |

A module is a Python file; a package groups related modules. csv, pathlib and decimal are standard library modules; pandas, requests and oracledb are installed packages. A finally block runs during success or failure; with manages resources such as files/connections automatically. Reusable validation will be imported by the remaining scripts.

## Lab 4 - CSV, JSON, text files and data cleaning

### Scenario

A branch uploads an order file with duplicate, missing, invalid and unknown-status rows. Our job preserves the input, produces a clean file, and quarantines bad records with reasons. This is a separate fictitious branch batch, not a change to Module 2's ORDER_STAGE.

### Step 1. Create deterministic sample data

~~~bash
cat > input/branch_orders.csv <<'CSV'
order_id,customer_id,amount,status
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
CSV
cat > input/customers.json <<'JSON'
[
  {"customer_id": 1, "city": "Delhi"},
  {"customer_id": 2, "city": "Mumbai"},
  {"customer_id": 3, "city": "Delhi"},
  {"customer_id": 4, "city": "Pune"}
]
JSON
cat > input/notes.txt <<'TXT'
Branch batch for Python practice.
Ten raw records; preserve the input.
TXT
ls -lh input
head -n 4 input/branch_orders.csv
wc -l input/branch_orders.csv
~~~

cat with shell redirection creates text files; <<'CSV' passes literal content until the terminator. ls -lh lists file sizes; head -n 4 shows four lines; wc -l counts physical newline characters (11 including header). Real CSV can contain multi-line quoted fields, so line counts are not always record counts.

### Step 2. Inspect paths and file structures

~~~bash
cat > inspect_files.py <<'PY'
from pathlib import Path
import csv
import json

base = Path(__file__).resolve().parent
input_dir = base / "input"
print("Working directory:", Path.cwd())
print("Script directory:", base)
for path in sorted(input_dir.glob("*")):
    if path.is_file():
        print(path.name, path.stat().st_size, "bytes")

with (input_dir / "branch_orders.csv").open(encoding="utf-8", newline="") as fh:
    reader = csv.DictReader(fh)
    print("CSV columns:", reader.fieldnames)
    rows = list(reader)
print("CSV rows:", len(rows), "first:", rows[0])
print("Amount type:", type(rows[0]["amount"]))

with (input_dir / "customers.json").open(encoding="utf-8") as fh:
    customers = json.load(fh)
print("JSON type:", type(customers), "first:", customers[0])
print("Customer ID type:", type(customers[0]["customer_id"]))
print((input_dir / "notes.txt").read_text(encoding="utf-8"))
PY
python inspect_files.py
~~~

Expected 10 CSV records, 4 customer objects, CSV amount str and JSON customer ID int.

| API | Explanation / use case |
|---|---|
| Path | Portable filesystem path abstraction. / joins path components. |
| __file__, resolve(), parent | Locate the script directory independently of the launch directory. |
| Path.cwd() | Reports the current shell working directory. |
| glob("*") | Finds immediate matching directory entries, useful for batch discovery. |
| is_file(), stat().st_size | Verify object type and file size. |
| with ... open() as fh | Context manager closes the file automatically. |
| encoding="utf-8" | Explicit text encoding. |
| newline="" | Lets the CSV parser handle line endings. |
| csv.DictReader | Maps headers to dictionary keys; data values initially strings. |
| json.load(fh) | Parses JSON from a file; json.loads parses a string. |
| read_text() | Reads a small text file into memory. |

CSV stores flat rows without a strong type contract. JSON represents objects, arrays and primitive types. Plain text is useful for notes and logs. None of these formats enforces relational keys automatically. list(reader) is fine for ten rows; streaming or Spark is preferable for huge files.

### Step 3. Implement cleaning and error routing

Rules in first-match order: valid positive IDs, parse exact positive amount, normalise supported status, verify customer reference, reject duplicate IDs after the first accepted record. This contract intentionally belongs to the branch feed, not the precise Module 3 rule precedence.

~~~bash
cat > clean_branch.py <<'PY'
import csv
import json
from pathlib import Path
from decimal import Decimal
from rules import parse_amount, normalize_status

BASE = Path(__file__).resolve().parent
FIELDS = ["order_id", "customer_id", "amount", "status"]
with (BASE / "input/customers.json").open(encoding="utf-8") as fh:
    customers = json.load(fh)
known_ids = {row["customer_id"] for row in customers}
accepted, rejected, seen = [], [], set()

with (BASE / "input/branch_orders.csv").open(encoding="utf-8", newline="") as fh:
    reader = csv.DictReader(fh)
    if reader.fieldnames != FIELDS:
        raise ValueError(f"Unexpected headers: {reader.fieldnames}")
    for record_no, row in enumerate(reader, start=1):
        try:
            if None in row or any(row[field] is None for field in FIELDS):
                raise ValueError("Malformed CSV record")
            order_id = int(row["order_id"])
            customer_id = int(row["customer_id"])
            if order_id <= 0 or customer_id <= 0:
                raise ValueError("IDs must be positive")
            amount = parse_amount(row["amount"])
            status = normalize_status(row["status"])
            if customer_id not in known_ids:
                raise ValueError("Unknown customer")
            if order_id in seen:
                raise ValueError("Duplicate order ID")
            seen.add(order_id)
            accepted.append({"order_id": order_id, "customer_id": customer_id,
                             "amount": str(amount), "status": status})
        except (ValueError, TypeError) as exc:
            rejected.append({"record_no": record_no,
                             **{field: row.get(field) for field in FIELDS},
                             "reason": str(exc)})

def write_csv(path, fieldnames, records):
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

write_csv(BASE / "output/branch_clean.csv", FIELDS, accepted)
write_csv(BASE / "output/branch_rejected.csv", ["record_no", *FIELDS, "reason"], rejected)
revenue = sum((Decimal(r["amount"]) for r in accepted
               if r["status"] == "COMPLETED"), Decimal("0"))
summary = {"input": len(accepted) + len(rejected), "accepted": len(accepted),
           "rejected": len(rejected), "completed_revenue": str(revenue)}
(BASE / "output/branch_summary.json").write_text(
    json.dumps(summary, indent=2) + "\n", encoding="utf-8")
print(summary)
PY
python clean_branch.py
cat output/branch_clean.csv
cat output/branch_rejected.csv
cat output/branch_summary.json
~~~

| Accepted order IDs | Rejected order IDs and reason |
|---|---|
| 301, 302, 308, 309 | 303 negative amount; 304 unknown customer; 305 invalid amount; repeated 301 duplicate; 306 blank amount; 307 unknown status |

Expected: input 10 = accepted 4 + rejected 6; completed revenue 1700.00. The source is unchanged.

| Expression | Explanation |
|---|---|
| int(row["order_id"]) | Converts text to integer; invalid casts raise ValueError. |
| any(...) | Checks whether any condition is true. |
| seen.add(order_id) | Remembers accepted IDs to detect duplicates. |
| **{...}, *FIELDS | Unpacks dictionary keys/values or a sequence into a new structure. |
| open("w") | Creates or overwrites a destination file, never used on the raw input here. |
| DictWriter, writeheader(), writerows() | Write explicit ordered headers and record dictionaries. |
| sum(generator, Decimal("0")) | Aggregates exact currency from completed rows only. |
| json.dumps(..., indent=2) | Serialises an object to formatted JSON text. json.dump writes to a file handle. |

This is a simple full-refresh multi-file exercise. For production consider immutable inputs, schema versioning, and atomic publication. Later labs demonstrate a success marker. Optional: inspect ~/module3-etl/output/run-001/clean_orders.csv and city_sales.csv; that combined snapshot contains 8 orders, Delhi 4300 and Mumbai 1500, distinct from this branch feed.

## Lab 5 - Pandas tabular processing

### Scenario

Analysts need to identify missing values, join branch sales with customers and report city-level completed revenue quickly. Pandas provides an in-memory DataFrame, comparable to a table.

### Step 1. Inspect and profile raw input

~~~bash
cat > pandas_profile.py <<'PY'
import pandas as pd

raw = pd.read_csv("input/branch_orders.csv", dtype="string")
print(raw.head())
print("Shape:", raw.shape)
print("Columns:", raw.columns.tolist())
print("Types:\n", raw.dtypes)
print("Missing:\n", raw.isna().sum())
print(raw.loc[raw["order_id"].duplicated(keep=False)])
raw["amount_parsed"] = pd.to_numeric(raw["amount"], errors="coerce")
print(raw.loc[raw["amount_parsed"].isna(), ["order_id", "amount"]])
PY
python pandas_profile.py
~~~

Expected shape (10, 4), one missing raw amount and two non-numeric/missing converted amounts. Duplicate order 301 appears twice.

| API | Explanation / purpose |
|---|---|
| pd.read_csv(..., dtype="string") | Load CSV preserving fields as strings for explicit conversion. |
| head() | Preview first five records. |
| shape | Row and column counts. |
| columns.tolist(), dtypes | List column labels and inspect types. |
| isna().sum() | Count missing values per column. |
| duplicated(keep=False) | Mark every occurrence of duplicate keys. |
| pd.to_numeric(..., errors="coerce") | Convert numeric strings, invalid values become missing; use here for profiling, not exact currency. |
| loc[mask, columns] | Select rows by condition and chosen columns. |

Do not blindly dropna() or drop_duplicates() from operational data. Investigate the business meaning and retain reject evidence.

### Step 2. Join clean records and aggregate

Use integer paise to aggregate exact currency after validation. The inputs are small enough for one-machine processing.

~~~bash
cat > pandas_report.py <<'PY'
import pandas as pd
from rules import parse_amount

orders = pd.read_csv("output/branch_clean.csv",
                     dtype={"order_id": "int64", "customer_id": "int64",
                            "amount": "string", "status": "string"})
customers = pd.read_json("input/customers.json")
orders["amount_paise"] = orders["amount"].map(lambda x: int(parse_amount(x) * 100))
enriched = orders.merge(customers, on="customer_id", how="left",
                        validate="many_to_one", indicator=True)
if (enriched["_merge"] != "both").any():
    raise ValueError("Customer lookup failed")
completed = enriched.loc[enriched["status"] == "COMPLETED"].copy()
report = (completed.groupby("city", as_index=False)
          .agg(completed_orders=("order_id", "size"), revenue_paise=("amount_paise", "sum"))
          .sort_values("city"))
report["revenue_inr"] = report["revenue_paise"].map(lambda n: f"{n // 100}.{n % 100:02d}")
report = report[["city", "completed_orders", "revenue_inr"]]
print(report.to_string(index=False))
report.to_csv("output/branch_city_sales.csv", index=False)
PY
python pandas_report.py
cat output/branch_city_sales.csv
~~~

| City | Completed orders | INR |
|---|---:|---:|
| Delhi | 1 | 1200.00 |
| Mumbai | 1 | 500.00 |

| API | SQL analogy / use case |
|---|---|
| Series / DataFrame | Single labelled column / in-memory table. |
| map(lambda x: ...) | Apply a conversion to each value; lambda is an anonymous function. |
| merge(how="left") | LEFT JOIN; keep orders even if lookup fails. |
| validate="many_to_one" | Enforces unique dimension keys, avoids accidental multiplication. |
| indicator=True | Adds _merge describing matching behaviour. |
| any() | True if at least one condition is true. |
| copy() | Separate working DataFrame before modification. |
| groupby().agg() | GROUP BY with count and sum. |
| as_index=False | Keep group labels as regular columns. |
| sort_values() | ORDER BY. |
| to_csv(index=False) | Write only business columns, without the DataFrame index. |

For extremely large monetary totals, check integer range and choose suitable decimal storage. Pandas is primarily single-machine; Spark distributes work across partitions. We will introduce this in Module 5.

## Lab 6 - Connect to Oracle Database and run SQL

### Scenario

Instead of manually exporting operational orders, a data engineer uses Python to retrieve database records automatically. The Oracle server remains in the existing Docker container; Python runs on the VM.

~~~text
Python on VM -- oracledb Thin driver -- 127.0.0.1:1521
                                             |
                                     Oracle listener
                                             |
                                       FREEPDB1 PDB
                                             |
                                    SALES_LAB schema
~~~

### Step 1. Check the listener mapping

~~~bash
sudo docker port oracle-free 1521/tcp
ss -ltn | grep ':1521'
~~~

Expected loopback 127.0.0.1:1521. ss -ltn lists listening TCP sockets numerically; grep filters lines. No public inbound rule is necessary. The python-oracledb driver defaults to Thin mode and does not require Oracle Instant Client. If metadata or listener configuration differs, consult the trainer; do not recreate the database.

### Step 2. Execute parameterised SQL

~~~bash
cat > oracle_query.py <<'PY'
import getpass
import oracledb

password = getpass.getpass("Existing SALES_LAB password: ")
with oracledb.connect(user="sales_lab", password=password,
                      dsn="127.0.0.1:1521/FREEPDB1") as conn:
    print("Thin mode:", conn.thin)
    with conn.cursor() as cursor:
        cursor.execute("""SELECT o.order_id, c.city, o.amount, o.status
                          FROM orders o JOIN customers c ON o.customer_id=c.customer_id
                          WHERE o.status=:status ORDER BY o.order_id""",
                       status="COMPLETED")
        print("Columns:", [col[0] for col in cursor.description])
        for row in cursor:
            print(row)
PY
python oracle_query.py
~~~

Expected Thin mode True, completed orders 101, 102, 103, 105, amounts 1200, 800, 1500, 2000. Password prompt does not echo text. Do not store or log the password.

| API | Explanation / use case |
|---|---|
| getpass.getpass() | Prompts interactively without displaying typed secret. |
| oracledb.connect() | Opens Oracle connection using user, password, DSN. |
| DSN | Data source name: host, port, PDB service. |
| conn.cursor() | Creates SQL execution and result retrieval handle. |
| cursor.execute() | Sends statement to database; no SQL*Plus trailing semicolon. |
| :status | Bind placeholder; value passed separately, not concatenated into SQL. |
| cursor.description | Returns column metadata. |
| for row in cursor | Iterates result tuples. |
| fetchone(), fetchmany(n), fetchall() | Retrieve one, a bounded batch, or all remaining rows. Avoid fetchall on large sources. |

Bind values prevent SQL injection through a properly bound value and support reuse; placeholders do not substitute table/column identifiers. Context managers close the cursor and connection even on exceptions. SELECT does not require COMMIT.

### Step 3. Build a reusable database extractor

~~~bash
cat > oracle_extract.py <<'PY'
import csv
import getpass
from pathlib import Path
import oracledb

FIELDS = ["order_id", "customer_id", "order_date", "amount", "status", "city"]

def export_orders(path, dsn="127.0.0.1:1521/FREEPDB1", user="sales_lab"):
    password = getpass.getpass(f"Existing {user} password: ")
    path = Path(path)
    temp = path.with_suffix(".csv.tmp")
    count = 0
    try:
        with oracledb.connect(user=user, password=password, dsn=dsn) as conn:
            with conn.cursor() as cursor:
                cursor.execute("""SELECT o.order_id, o.customer_id,
                    TO_CHAR(o.order_date, 'YYYY-MM-DD'),
                    TO_CHAR(o.amount, 'FM9999999990D00',
                            'NLS_NUMERIC_CHARACTERS = ''.,'''),
                    o.status, c.city
                    FROM orders o JOIN customers c ON c.customer_id=o.customer_id
                    ORDER BY o.order_id""")
                with temp.open("w", encoding="utf-8", newline="") as fh:
                    writer = csv.writer(fh)
                    writer.writerow(FIELDS)
                    while True:
                        batch = cursor.fetchmany(100)
                        if not batch:
                            break
                        writer.writerows(batch)
                        count += len(batch)
        temp.replace(path)
        return count
    finally:
        temp.unlink(missing_ok=True)

if __name__ == "__main__":
    base = Path(__file__).resolve().parent
    count = export_orders(base / "output/oracle_orders.csv")
    print("Exported records:", count)
PY
python oracle_extract.py
head -n 7 output/oracle_orders.csv
~~~

Expected 6 data rows. The query adds city via the customer relationship. TO_CHAR explicitly formats dates and money with a decimal point, independent of default session formatting. fetchmany(100) retrieves records in bounded batches; a production batch size should be tuned. temp.replace(path) replaces the final file only after the complete export succeeds; finally removes partial temporary data. This assumes one writer per destination. `if __name__ == "__main__"` runs the demonstration only when the module is executed, not when its function is imported.

## Lab 7 - REST API ingestion and JSON handling

### Scenario

Sales planning data lives outside Oracle and is exposed by a service. Rather than require API credits or external service availability, we simulate a real HTTP GET endpoint locally. Requests and status codes are real; the data and service are synthetic.

### Step 1. Understand REST

| Term | Meaning |
|---|---|
| Resource / endpoint | Business entity and URL path exposing it. |
| GET | Retrieve a resource without changing it. |
| POST | Usually create resource or initiate processing. |
| PUT/PATCH | Replace or partly update resource. |
| DELETE | Request deletion; not used here. |
| 200 | Successful HTTP response. |
| 401 / 403 | Missing authentication / insufficient permission. |
| 404 | Resource not found. |
| 429 | Rate limit; may contain Retry-After header. |
| 5xx | Server error; selected transient conditions are retryable. |
| JSON | Structured, commonly used API response representation. |
| Headers | Metadata such as content type or authentication. |

Production APIs should use HTTPS and managed credentials, with pagination, timeouts, retries and rate-limit handling. The local mock uses HTTP exclusively on loopback and contains synthetic, non-sensitive data.

### Step 2. Start the planning service

~~~bash
cat > planning_api.py <<'PY'
from http.server import BaseHTTPRequestHandler, HTTPServer
import json

TARGETS = [
    {"city": "Delhi", "target_inr": "4500.00"},
    {"city": "Mumbai", "target_inr": "1800.00"},
    {"city": "Pune", "target_inr": "1000.00"}
]

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/api/v1/city-targets":
            status, payload = 200, {"currency": "INR", "targets": TARGETS}
        else:
            status, payload = 404, {"error": "Resource not found"}
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

if __name__ == "__main__":
    server = HTTPServer(("127.0.0.1", 8000), Handler)
    print("Planning API listening on loopback:8000", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("Stopping planning API")
    finally:
        server.server_close()
PY
python planning_api.py
~~~

Keep this terminal open. Open a second SSH session and run:

~~~bash
cd ~/module4-python
source .venv/bin/activate
curl -i http://127.0.0.1:8000/api/v1/city-targets
curl -i http://127.0.0.1:8000/not-found
~~~

Expected 200 with three targets, then 404. curl -i includes HTTP headers. A class groups behaviour; Handler inherits server request handling, and do_GET implements the GET method. encode produces response bytes, send_header sets metadata, server.serve_forever listens until interrupted. This simple server is not a production API. Do not change the binding to 0.0.0.0 or create an Azure firewall rule.

### Step 3. Write the reusable API client

~~~bash
cat > api_extract.py <<'PY'
import json
from pathlib import Path
import requests
from rules import parse_amount

DEFAULT_URL = "http://127.0.0.1:8000/api/v1/city-targets"

def fetch_targets(url=DEFAULT_URL):
    response = requests.get(url, timeout=(3, 10))
    response.raise_for_status()
    if "application/json" not in response.headers.get("Content-Type", "").lower():
        raise ValueError("API did not return JSON")
    payload = response.json()
    if not isinstance(payload, dict) or payload.get("currency") != "INR":
        raise ValueError("Unexpected currency or JSON structure")
    targets = payload.get("targets")
    if not isinstance(targets, list) or not targets:
        raise ValueError("Missing or empty targets list")
    seen = set()
    for row in targets:
        if not isinstance(row, dict) or not isinstance(row.get("city"), str):
            raise ValueError("Invalid target record")
        city = row["city"]
        if not city or city != city.strip() or city in seen:
            raise ValueError("Missing, unnormalised or duplicate city")
        seen.add(city)
        parse_amount(row.get("target_inr"))
    return payload

if __name__ == "__main__":
    payload = fetch_targets()
    path = Path(__file__).resolve().parent / "output/api_targets.json"
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print("Saved targets:", len(payload["targets"]))
PY
python api_extract.py
cat output/api_targets.json
~~~

| API | Explanation |
|---|---|
| requests.get(..., timeout=(3,10)) | GET with 3-second connect and 10-second read timeout; not an overall job deadline. |
| raise_for_status() | Raises HTTPError for HTTP 4xx/5xx. |
| response.headers | Inspect metadata before parsing. |
| response.json() | Decode JSON into Python objects; parsing alone does not prove HTTP success. |
| isinstance() | Confirm type before accessing fields. |
| requests.RequestException | Parent Requests error type, caught by the pipeline. |

Expected 3 targets: Delhi 4500, Mumbai 1800, Pune 1000. A malformed response must not silently publish a misleading report. Real APIs may require retries with backoff, pagination and authentication; do not log tokens or headers containing secrets.

### Step 4. Observe a failure

~~~bash
python -c "from api_extract import fetch_targets; fetch_targets('http://127.0.0.1:8000/not-found')"
echo $?
~~~

Expected HTTPError and nonzero exit. echo $? shows the immediately preceding command's status in Bash. Keep the API running for Labs 8 and 9.

## Lab 8 - Build a configurable, reusable Python ingestion pipeline

### Scenario

Management wants one command that combines database orders and API targets and produces a city-level performance report. The job must produce a durable log, fail rather than publish incorrect results, and preserve previous successful runs. We will reuse the modules written earlier. A live Oracle query can be requested, or the existing snapshot can be used to repeat an ingestion run without re-querying the database.

### Step 1. Separate configuration from code

~~~bash
cat > config.json <<'JSON'
{
  "oracle_user": "sales_lab",
  "oracle_dsn": "127.0.0.1:1521/FREEPDB1",
  "oracle_snapshot": "output/oracle_orders.csv",
  "api_url": "http://127.0.0.1:8000/api/v1/city-targets",
  "output_root": "output/runs",
  "log_dir": "logs"
}
JSON
~~~

Configuration describes the environment, not the business logic. It contains no password. The interactive refresh uses getpass; a production orchestrator should retrieve credentials from an approved secret manager or connection store. Paths are relative to the configuration file directory.

### Step 2. Write the pipeline

~~~bash
cat > pipeline.py <<'PY'
import argparse
import csv
import json
import logging
import re
import shutil
from datetime import date
from decimal import Decimal
from pathlib import Path
import requests
from api_extract import fetch_targets
from rules import parse_amount, normalize_status

ZERO = Decimal("0.00")

def build_report(csv_path, payload):
    if payload["currency"] != "INR":
        raise ValueError("Currency mismatch")
    targets = {r["city"]: parse_amount(r["target_inr"]) for r in payload["targets"]}
    totals = {city: ZERO for city in targets}
    counts = {city: 0 for city in targets}
    source_count, completed_count = 0, 0
    source_revenue = ZERO
    seen = set()
    required = ["order_id", "customer_id", "order_date", "amount", "status", "city"]
    with csv_path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames != required:
            raise ValueError("Oracle snapshot schema mismatch")
        for row in reader:
            source_count += 1
            if None in row or any(row[k] is None for k in required):
                raise ValueError("Malformed Oracle snapshot row")
            order_id, customer_id = int(row["order_id"]), int(row["customer_id"])
            if order_id <= 0 or customer_id <= 0 or order_id in seen:
                raise ValueError("Invalid or duplicate order key")
            seen.add(order_id)
            date.fromisoformat(row["order_date"])
            amount = parse_amount(row["amount"])
            status = normalize_status(row["status"])
            city = row["city"]
            if city not in targets:
                raise ValueError(f"No target for city: {city!r}")
            if status == "COMPLETED":
                totals[city] += amount
                counts[city] += 1
                completed_count += 1
                source_revenue += amount
    if source_count == 0:
        raise ValueError("Oracle snapshot is empty")
    report = []
    for city in sorted(targets):
        revenue, target = totals[city], targets[city]
        report.append({"city": city, "completed_orders": counts[city],
                       "revenue_inr": f"{revenue:.2f}", "target_inr": f"{target:.2f}",
                       "variance_inr": f"{revenue - target:.2f}"})
    if sum(r["completed_orders"] for r in report) != completed_count:
        raise RuntimeError("Completed-count reconciliation failed")
    if sum((Decimal(r["revenue_inr"]) for r in report), ZERO) != source_revenue:
        raise RuntimeError("Revenue reconciliation failed")
    summary = {"source_orders": source_count, "completed_orders": completed_count,
               "completed_revenue_inr": f"{source_revenue:.2f}", "report_cities": len(report)}
    return report, summary

def main():
    parser = argparse.ArgumentParser(description="Retail sales target ingestion")
    parser.add_argument("--config", type=Path, default=Path("config.json"))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--refresh-oracle", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", args.run_id):
        parser.error("run-id must be 1-64 letters, digits, hyphens or underscores")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    log = logging.getLogger("retail-pipeline")
    try:
        config_path = args.config.resolve()
        config = json.loads(config_path.read_text(encoding="utf-8"))
        base = config_path.parent
        log_dir = base / config["log_dir"]
        log_dir.mkdir(parents=True, exist_ok=True)
        handler = logging.FileHandler(log_dir / f"{args.run_id}.log", encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        log.addHandler(handler)
        log.info("Run started | id=%s", args.run_id)
        out_root = base / config["output_root"]
        out_root.mkdir(parents=True, exist_ok=True)
        run_dir = out_root / args.run_id
        run_dir.mkdir(exist_ok=False)
        snapshot = run_dir / "oracle_orders.csv"
        if args.refresh_oracle:
            from oracle_extract import export_orders
            count = export_orders(snapshot, config["oracle_dsn"], config["oracle_user"])
            log.info("Oracle rows extracted=%d", count)
        else:
            shutil.copy2(base / config["oracle_snapshot"], snapshot)
            log.info("Existing Oracle snapshot copied")
        payload = fetch_targets(config["api_url"])
        (run_dir / "api_targets.json").write_text(
            json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        log.info("API targets extracted=%d", len(payload["targets"]))
        report, summary = build_report(snapshot, payload)
        temp_report = run_dir / "city_targets.csv.tmp"
        with temp_report.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(report[0]))
            writer.writeheader()
            writer.writerows(report)
        temp_report.replace(run_dir / "city_targets.csv")
        (run_dir / "summary.json").write_text(
            json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        (run_dir / "_SUCCESS").write_text("complete\n", encoding="utf-8")
        log.info("Run complete | source=%d completed=%d revenue=%s",
                 summary["source_orders"], summary["completed_orders"], summary["completed_revenue_inr"])
        return 0
    except (ValueError, OSError, KeyError, TypeError, RuntimeError, requests.RequestException) as exc:
        log.error("Run failed | id=%s | %s: %s", args.run_id, type(exc).__name__, exc)
        return 1
    except Exception as exc:
        # Unexpected faults, including database driver failures, stop the run.
        # Log the class without exposing connection details.
        log.error("Unexpected failure | id=%s | %s", args.run_id, type(exc).__name__)
        return 1

if __name__ == "__main__":
    raise SystemExit(main())
PY
~~~

### Step 3. Understand the new commands and design decisions

| Component | Explanation / operational use case |
|---|---|
| argparse.ArgumentParser | Builds a CLI with generated --help and missing-argument validation. |
| add_argument(..., required=True) | Requires unique run ID for traceability. |
| action="store_true" | Boolean command line switch to refresh the database. |
| re.fullmatch() | Validates entire run ID; prevents arbitrary paths through the ID argument. |
| json.loads(path.read_text()) | Parses the configuration file. |
| mkdir(exist_ok=False) | Rejects repeated run IDs, preserves prior validated artifacts. |
| shutil.copy2() | Copies a snapshot and preserves filesystem metadata. |
| date.fromisoformat() | Checks actual calendar date validity. |
| logging.basicConfig() | Sets log severity and timestamp format. |
| FileHandler | Persists logs after processes exit. |
| log.info(), log.error() | Distinguish progress and failure; format numeric and string values. |
| SystemExit(main()) | Makes the script return an exit status to a scheduler or shell. |
| _SUCCESS marker | Indicates all required outputs were written and validated. Consumers must ignore directories without this marker. |

We explicitly reject missing target cities rather than silently losing orders in an inner join. Cities with targets but no completed sales are retained with zero actual revenue. The success marker is a single-machine publication convention, not an ACID transaction. Real production pipelines require atomic/versioned data publication, freshness checks, concurrency controls, independent reconciliation and secret-safe logging. The local report's internal reconciliation compares aggregate outputs to values counted while reading the same snapshot; independent SQL checks are performed in Lab 9.

### Step 4. Run the pipeline

~~~bash
python pipeline.py --help
python pipeline.py --config config.json --run-id run-001
echo $?
ls -lh output/runs/run-001
cat output/runs/run-001/city_targets.csv
cat output/runs/run-001/summary.json
cat logs/run-001.log
~~~

Expected exit 0 and _SUCCESS file. Actual-minus-target report:

| City | Completed orders | Revenue INR | Target INR | Variance INR |
|---|---:|---:|---:|---:|
| Delhi | 3 | 4000.00 | 4500.00 | -500.00 |
| Mumbai | 1 | 1500.00 | 1800.00 | -300.00 |
| Pune | 0 | 0.00 | 1000.00 | -1000.00 |

Summary: source_orders 6, completed_orders 4, completed_revenue_inr 5500.00, report_cities 3. These are original Oracle source totals, not the Module 3 combined 5800 or the branch exercise's 1700.

Execute the same pipeline with a fresh read directly from Oracle (enter password at prompt):

~~~bash
python pipeline.py --config config.json --run-id run-live --refresh-oracle
echo $?
diff output/runs/run-001/city_targets.csv output/runs/run-live/city_targets.csv
diff output/runs/run-001/summary.json output/runs/run-live/summary.json
~~~

Expected no difference if source data is unchanged. diff reports differences; no output and exit code 0 means files match. This proves reproducibility with the same input. Use new IDs on repeated attempts.

## Lab 9 - Simulate failures, reconcile and prepare for orchestration

### Scenario

A pipeline can report the wrong result if it ignores an API error or a corrupt source record. Demonstrate that failures are visible and that successful runs remain untouched.

### Step 1. API failure

~~~bash
python - <<'PY'
from pathlib import Path
import json
cfg = json.loads(Path("config.json").read_text())
cfg["api_url"] = "http://127.0.0.1:8000/not-found"
Path("config-bad-api.json").write_text(json.dumps(cfg, indent=2))
PY
python pipeline.py --config config-bad-api.json --run-id fail-api
echo $?
cat logs/fail-api.log
test ! -e output/runs/fail-api/_SUCCESS && echo "PASS: no success marker"
~~~

Expected exit 1, HTTPError in logs, and no success marker. python - reads code from standard input; test ! -e checks that path does not exist, && runs the next command only on success. The server remains healthy; only the endpoint is intentionally wrong. A copied snapshot may remain for diagnostic use, not publication.

### Step 2. Invalid data

~~~bash
python - <<'PY'
from pathlib import Path
import json
source = Path("output/oracle_orders.csv").read_text(encoding="utf-8")
Path("output/oracle_orders_bad.csv").write_text(
    source + "999,1,2026-12-07,-50,COMPLETED,Delhi\n", encoding="utf-8")
cfg = json.loads(Path("config.json").read_text())
cfg["oracle_snapshot"] = "output/oracle_orders_bad.csv"
Path("config-bad-data.json").write_text(json.dumps(cfg, indent=2))
PY
python pipeline.py --config config-bad-data.json --run-id fail-data
echo $?
cat logs/fail-data.log
test ! -e output/runs/fail-data/_SUCCESS && echo "PASS: no success marker"
~~~

Expected exit 1, positive amount validation error, no success marker. This is a deliberately corrupted copy; Oracle and the valid snapshot are not modified. Fix configuration/source, then retry with a new ID.

### Step 3. Recovery and repeatability

~~~bash
python pipeline.py --config config.json --run-id run-recovered
echo $?
diff output/runs/run-001/city_targets.csv output/runs/run-recovered/city_targets.csv
python pipeline.py --config config.json --run-id run-001
echo $?
~~~

Recovery should succeed and match original output. Reusing run-001 fails because its folder already exists; its original marker and output remain unchanged. Its log records the duplicate attempt. Production orchestrators would separate attempt IDs and policy-driven retries/resume.

### Step 4. Independently verify with Oracle SQL

~~~bash
sudo docker exec -it oracle-free sqlplus sales_lab@//localhost:1521/FREEPDB1
~~~

~~~sql
SELECT COUNT(*) FROM orders;
SELECT COUNT(*), SUM(amount) FROM orders WHERE status='COMPLETED';
SELECT c.city, COUNT(*) AS completed_orders, SUM(o.amount) AS revenue
FROM orders o JOIN customers c ON c.customer_id=o.customer_id
WHERE o.status='COMPLETED' GROUP BY c.city ORDER BY c.city;
SELECT process_status, COUNT(*) FROM order_stage GROUP BY process_status;
EXIT ROLLBACK
~~~

Expected 6 orders, 4 completed / 5500, Delhi 3 / 4000, Mumbai 1 / 1500, stage 6 NEW. Pune does not appear in the SQL completed sales aggregation, but the target-driven report retains Pune with zero sales. This is intentional. Compare SQL results with JSON and CSV outputs.

### Step 5. Operational response

| Fault | Response |
|---|---|
| API connection refused | Verify service/endpoint; bounded retry only if transient. |
| 404 | Validate URL/version; do not retry indefinitely. |
| 429 / 503 | Respect rate limits and apply bounded backoff if appropriate. |
| Invalid schema or currency | Fail, investigate, notify data owner. |
| Invalid row | Branch pipeline quarantines individual rows; strict Oracle snapshot pipeline fails. |
| Missing success marker | Do not use incomplete output. Inspect logs. |
| Unexpected totals | Independently reconcile SQL, investigate source changes. |
| Prior output exists | Choose new run ID; never blindly overwrite validated runs. |

Production next steps: dependency-based scheduling, service identities, read-only database roles, encrypted connections, managed credentials, secrets redaction, bounded retries, alerts, freshness and volume checks, checkpointed incremental ingestion, and storage transactions. These concepts recur in the Spark, Databricks, Airflow and data quality modules.

### Participant challenge (optional)

Add a synthetic target city that has no completed orders to the mock API, restart it and predict the report. Design a policy for an incoming order with no matching target. Should the run fail, quarantine the order or show a missing target? Explain how the policy affects business reporting and tests. Keep Oracle source unchanged. Restore the original mock targets before continuing.

## 2. Troubleshooting reference

| Problem | Resolution |
|---|---|
| Python command not found | Activate .venv; use python3 to create it. |
| venv unavailable | Install python3-venv through apt. |
| externally-managed-environment | Use .venv, not global sudo pip. |
| ModuleNotFoundError | Check which python and python -m pip show package. |
| IndentationError / SyntaxError | Verify complete heredoc, quotes and four-space indentation. |
| FileNotFoundError | Check pwd, input directory and case-sensitive names. |
| Invalid JSON / CSV | Inspect syntax and headers; use the proper parser. |
| ValueError parsing money | Inspect raw text; never replace every invalid amount with zero. |
| Pandas MergeError | Investigate dimension key uniqueness and join cardinality. |
| Oracle DPY connection error | Check container, port binding, listener and service. |
| ORA-01017 | Verify the existing schema password; do not hardcode it. |
| API address already in use | Check ss -ltn and stop only your known API process with Ctrl+C; do not kill unrelated processes. |
| Requests HTTPError | Check exact endpoint and status code. |
| Run directory exists | Use a fresh ID rather than remove earlier outputs. |
| VM quota or credits issue | Eligible equivalent 8 GiB VM; consult trainer before any upgrade. |

## 3. Final verification and Azure cost control

| Checkpoint | Expected |
|---|---|
| Python environment | .venv active; pip check succeeds |
| Branch raw count | 10 |
| Branch accepted / rejected | 4 / 6 |
| Branch completed revenue | 1700.00 |
| Pandas city report | Delhi 1200.00, Mumbai 500.00 |
| Oracle original order / customer count | 6 / 4 |
| Oracle completed count / revenue | 4 / 5500.00 |
| API target count | 3 |
| Final report | Delhi 4000, Mumbai 1500, Pune 0 |
| Success | _SUCCESS + report + summary + snapshots + log |
| Failed API and data runs | Exit 1; no success marker; error log |
| Repeatability | Identical output for unchanged source |
| Oracle stage | 6 NEW; no source changes |

Preserve ~/module4-python, including branch_clean.csv, branch_rejected.csv, oracle_orders.csv, API JSON and per-run outputs. Module 5 can use these files for explicit schema, null handling, joins and Parquet exercises.

If pausing for the day, Ctrl+C in the API terminal to close the local server. In the second shell use deactivate to exit the virtual environment; sudo docker stop oracle-free stops the database while retaining the volume. Exit SSH, stop the VM in Azure Portal and verify Stopped (deallocated). Managed disks and retained resources may still consume credits. Do not delete the VM, Oracle volume or resource group until the course is complete.

## 4. What you have built and what comes next

You started with basic Python statements, built reusable rules, cleaned and inspected several formats, connected to a relational database and an HTTP API, and executed a logged data pipeline with deliberate failures. The next module transfers these concepts to PySpark's distributed DataFrames and columnar storage, before moving to a Databricks lakehouse.

## 5. References and further reading

- [Python 3.12 tutorial](https://docs.python.org/3.12/tutorial/)
- [venv](https://docs.python.org/3.12/library/venv.html)
- [CSV](https://docs.python.org/3.12/library/csv.html)
- [JSON](https://docs.python.org/3.12/library/json.html)
- [pathlib](https://docs.python.org/3.12/library/pathlib.html)
- [Decimal](https://docs.python.org/3.12/library/decimal.html)
- [Python logging](https://docs.python.org/3.12/library/logging.html)
- [argparse](https://docs.python.org/3.12/library/argparse.html)
- [Pandas documentation](https://pandas.pydata.org/docs/)
- [python-oracledb stable documentation](https://python-oracledb.readthedocs.io/en/stable/user_guide/connection_handling.html)
- [Requests quickstart](https://requests.readthedocs.io/en/stable/user/quickstart/)
- [Azure VM quotas](https://learn.microsoft.com/en-us/azure/virtual-machines/quotas)
