# Module 8 – dbt Fundamentals and ELT Transformation

**Participant lab guide | Day 3 | Azure Ubuntu VM + optionally Azure Databricks SQL**

## 1. Lab overview and architecture

A retail analytics team wants versioned SQL transformations, dependency management, data tests and documentation. dbt handles the **T** in ELT: data is already loaded into a query engine, then dbt executes SQL models in that engine. dbt Core is a CLI, not a database, scheduler or generic ingestion engine. Earlier Python/Spark labs did extraction and cleaning. We use the four accepted branch orders, as in Modules 5–7, to teach model dependencies.

**Resource decision:** the required low-resource path is dbt Core with DuckDB on the existing Azure VM (an embedded database, no extra Azure service). An approved Databricks SQL warehouse can instead be used through the dbt-databricks adapter. Use only one target; the Databricks path requires an eligible workspace and SQL warehouse, connection and creation privileges, and can consume credits. Participants unable to provision it use DuckDB and the trainer demonstrates the connection. Neither path requires dbt Cloud or a new VM. We can restart the original Ubuntu VM only for this module after deallocating it at the end of Module 3; Docker is NOT needed to run dbt Core. The Oracle container should remain stopped. Alternatively, a Databricks Lakeflow Jobs dbt task executes dbt on managed compute with a SQL warehouse. Module 11 supplies the actual connected Silver-to-dbt project and optional ADF Job integration; the seed here is only for learning dbt concepts. The primary purpose of dbt is reusable SQL transformation and analytical modelling (staging, intermediate, marts), with automated tests, documentation and lineage as additional capabilities; it is not merely a final validator. ADF manages ingestion and orchestration, Spark cleans raw data and publishes curated Delta tables; production dbt can build downstream marts over those curated data. In the local DuckDB lab, the same four accepted records are reproduced as a seed rather than live Delta integration.

~~~text
Accepted orders CSV -> dbt seed -> staging view -> intermediate view -> mart table
                               tests + docs + dependency graph
                         DuckDB OR approved Databricks SQL warehouse
~~~

## Lab 1 – Prepare the VM and install dbt Core

1. In Azure Portal open Virtual machines > vm-data-training > Start if stopped. Copy the current IP and use your Module 1 private key (restricted SSH). No new VM is required.
2. On the laptop use `ssh -i "$HOME/Downloads/data-training-key.pem" azureuser@YOUR_VM_IP` (replace IP and key path). On Linux/macOS use the same command with your actual key path.
3. In the VM terminal check resources. If Oracle is not needed in this module, stop only the training container; do not delete it or its volume.

~~~bash
free -h
df -h /
sudo docker ps -a
sudo docker stop -t 120 oracle-free
sudo apt update
sudo apt install -y python3-venv git
mkdir -p ~/retail-dbt
cd ~/retail-dbt
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install 'dbt-core>=1.10.5,<2' 'dbt-duckdb>=1.9,<2'
python -m pip check
dbt --version
python -m pip freeze > requirements.lock.txt
~~~

`venv` isolates dependencies; `source` activates it; version ranges select the Python-based dbt Core 1.x family (minimum 1.10.5 for the nested generic test arguments syntax; use Ubuntu 24.04 Python 3.12) (intentionally not the separate dbt v2/Fusion engine). `pip check` detects dependency conflicts; `pip freeze` records the actual versions so a trainer can reproduce the environment. `dbt --version` should show Core and DuckDB plugin. If installation fails, verify Ubuntu Python 3.12, internet access, disk and package compatibility; do not install system-wide with sudo pip. The Oracle stop command is for the lab container only, and can report already stopped.

## Lab 2 – Create a dbt project and profile manually

Use a Bash terminal. We make the files rather than importing a prepared project; `cat > file <<'EOF'` writes exactly the text between the markers. Type the complete command and the terminating EOF on its own line. Alternatively use `nano file`, save Ctrl+O/Enter and exit Ctrl+X.

~~~bash
cd ~/retail-dbt
mkdir -p models/staging models/intermediate models/marts seeds macros tests ~/.dbt
cat > dbt_project.yml <<'EOF'
name: retail_analytics
version: '1.0.0'
config-version: 2
profile: retail_analytics
model-paths: [models]
seed-paths: [seeds]
macro-paths: [macros]
test-paths: [tests]
models:
  retail_analytics:
    staging:
      +materialized: view
    intermediate:
      +materialized: view
    marts:
      +materialized: table
EOF
cat > ~/.dbt/retail_profiles.yml <<'EOF'
retail_analytics:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: retail.duckdb
      schema: main
      threads: 1
EOF
mkdir -p ~/retail-dbt/profiles
cp ~/.dbt/retail_profiles.yml ~/retail-dbt/profiles/profiles.yml
chmod 600 ~/retail-dbt/profiles/profiles.yml
export DBT_PROFILES_DIR="$HOME/retail-dbt/profiles"
dbt debug
~~~

The project YAML sets model paths, project/profile name and default materialisations; the profile tells dbt where to execute SQL. DuckDB opens `retail.duckdb` in this working directory. `threads: 1` limits concurrency for a tiny database. `chmod 600` restricts the profile file. The profile directory is explicitly set so it does not overwrite another default `~/.dbt/profiles.yml`. Expected **All checks passed** including connection test. Run `dbt` from `~/retail-dbt` with the same environment variable in each terminal.

### Optional: connect to an approved Databricks SQL warehouse instead

Only use this path if your trainer has approved the workspace, credits and permissions. No serverless warehouse is assumed free. In Databricks open **SQL Warehouses** > choose an existing approved small warehouse. If none exists and approved, select Create SQL Warehouse, choose a unique name `retail-dbt-<participant>`, smallest available size and shortest permitted auto-stop, limit scaling, review cost then Create. Wait for Running. Open Connection details and record **Server hostname** (without https) and **HTTP path**. Request CAN USE on warehouse, USE CATALOG/SCHEMA and CREATE TABLE/VIEW on a dedicated participant schema. In Catalog Explorer select your assigned catalog > Create schema > `dbt_<participant>` or use the one provisioned by organiser. Do not change permissions yourself.

In the VM venv install the adapter: `python -m pip install 'dbt-databricks>=1.10,<2'`, then `python -m pip check` and `dbt --version`. If the organisation permits personal access tokens, create a short-lived token under your Databricks user settings > Developer > Access tokens > Generate, copy once and keep private. If tokens are disabled use organiser-configured OAuth instead; never enable tokens just for training. In `~/retail-dbt/profiles/profiles.yml`, add the following output under `outputs` (same indentation as `dev`) using nano:

~~~yaml
    cloud:
      type: databricks
      catalog: YOUR_ASSIGNED_CATALOG
      schema: YOUR_PARTICIPANT_DBT_SCHEMA
      host: YOUR_SERVER_HOSTNAME
      http_path: YOUR_HTTP_PATH
      token: "{{ env_var('DBT_DATABRICKS_TOKEN') }}"
      threads: 1
~~~

Replace the four values with real assigned values, including the HTTP path. Do not put the token in YAML or chat. In SSH use:

~~~bash
read -rs -p 'Databricks token: ' DBT_DATABRICKS_TOKEN; echo
export DBT_DATABRICKS_TOKEN
dbt debug --target cloud
~~~

If successful, use `--target cloud` on **every** subsequent dbt command for this path, including seed, run, test and docs generate. Alternatively set `target: cloud` in the profile for this session. The model SQL below is deliberately portable. If warehouse/auth is unavailable, revert to `target: dev`; do not switch engines mid-build. For managed OAuth see [Microsoft instructions](https://learn.microsoft.com/azure/databricks/integrations/configure-oauth-dbt). Stop the warehouse and unset/revoke the short-lived token after cloud exercises. Module 9 uses ADF for cloud orchestration, while dbt remains a separate analytics-engineering exercise. The optional Airflow lab uses the local dev target; do not pass personal tokens to it.

## Lab 3 – Load a seed and declare a source

Small stable fixtures are suitable for dbt seeds; large operational data should be ingested independently. The four rows reproduce Module 5 accepted branch data. The source name describes data we expect to already exist. We seed first, then declare it as a source to illustrate source freshness and lineage (seed itself is version-controlled, not live ingestion).

~~~bash
cd ~/retail-dbt
cat > seeds/branch_sales.csv <<'EOF'
order_id,customer_id,city,amount,status
301,1,Delhi,1200.00,COMPLETED
302,2,Mumbai,800.00,PENDING
308,4,Pune,250.00,CANCELLED
309,2,Mumbai,500.00,COMPLETED
EOF
dbt seed
cat > models/staging/sources.yml <<'EOF'
version: 2
sources:
  - name: retail_raw
    schema: "{{ target.schema }}"
    tables:
      - name: branch_sales
        description: Four accepted branch order records from Module 5
EOF
~~~

`dbt seed` creates/loads a table from the CSV; expected four records. `source()` will reference the declared table rather than hardcoding a database path. In Databricks use Catalog Explorer to inspect the seed table. If schema differs, inspect the logs and correct the target/profile. In production external sources should be loaded by an ingestion pipeline, not repeatedly overwritten with seed.

## Lab 4 – Build staging, intermediate and mart models

~~~bash
cat > models/staging/stg_sales.sql <<'EOF'
select
    cast(order_id as bigint) as order_id,
    cast(customer_id as bigint) as customer_id,
    trim(city) as city,
    cast(amount as decimal(10,2)) as amount,
    upper(trim(status)) as status
from {{ source('retail_raw', 'branch_sales') }}
EOF
cat > models/intermediate/int_completed_sales.sql <<'EOF'
select order_id, customer_id, city, amount
from {{ ref('stg_sales') }}
where status = 'COMPLETED'
EOF
cat > models/marts/mart_city_sales.sql <<'EOF'
select city, count(*) as completed_orders, sum(amount) as revenue_inr
from {{ ref('int_completed_sales') }}
group by city
EOF
dbt run
dbt ls --select +mart_city_sales
dbt show --select mart_city_sales
~~~

`source` resolves external input; `ref` resolves model dependencies and physical names. `dbt run` compiles Jinja into SQL and runs models according to the DAG. `+mart_city_sales` selects the mart and upstream model dependencies. `dbt show` previews rows. Views evaluate on read; table materialisation persists query output and is rebuilt when run; incremental materialisation processes changes per configured strategy instead of full rebuild. Snapshots capture changing attributes (similar to SCD2). The tiny exercise uses a full rebuild; a real incremental model needs `unique_key`, reliable watermark, late-data handling and an idempotent merge. Expected Delhi 1/1200, Mumbai 1/500 (1700 total). Stage four, intermediate two, mart two rows.

## Lab 5 – Add tests and intentionally fail one

~~~bash
cat > models/staging/stg_sales.yml <<'EOF'
version: 2
models:
  - name: stg_sales
    description: One row per accepted order with normalised types
    columns:
      - name: order_id
        data_tests: [not_null, unique]
      - name: customer_id
        data_tests: [not_null]
      - name: status
        data_tests:
          - accepted_values:
              arguments:
                values: ['COMPLETED','PENDING','CANCELLED']
  - name: mart_city_sales
    description: One row per city with completed branch revenue
    columns:
      - name: city
        data_tests: [not_null, unique]
EOF
cat > tests/positive_amount.sql <<'EOF'
select * from {{ ref('stg_sales') }} where amount is null or amount <= 0
EOF
cat > tests/reconcile_city_sales.sql <<'EOF'
select 1 as mismatch
where (select coalesce(sum(revenue_inr),0) from {{ ref('mart_city_sales') }})
   <> (select coalesce(sum(amount),0) from {{ ref('stg_sales') }} where status = 'COMPLETED')
EOF
dbt test
~~~

Generic tests check unique/non-null/valid values. A singular test returns failing rows: zero means pass. The reconciliation test checks that the defined sales measure is preserved. `relationships` tests foreign keys by specifying a referenced table/model and field; here we already validated dimension relationships in Module 7. For a real test failure, temporarily create a deliberately failing test (no source data changes):

~~~bash
cat > tests/intentional_failure.sql <<'EOF'
select * from {{ ref('stg_sales') }} where order_id = 301
EOF
dbt test --select intentional_failure
~~~

Expected FAIL (one row). The command's non-zero status is useful to schedulers/CI. Remove **only** the temporary test file and rerun:

~~~bash
rm tests/intentional_failure.sql
dbt test
dbt build --select +mart_city_sales
~~~

Expected all tests pass. The preceding `dbt seed` is still required because source isn't a model ref to the seed. `dbt build` executes selected resources in dependency order and blocks downstream nodes on certain upstream failures. Check the actual log summary.

## Lab 6 – Macro, documentation, lineage and version control

~~~bash
cat > macros/normalise_status.sql <<'EOF'
{% macro normalise_status(column_name) %}
upper(trim({{ column_name }}))
{% endmacro %}
EOF
dbt compile
dbt docs generate
dbt docs serve --host 127.0.0.1 --port 8081
~~~

The macro centralises a reusable SQL expression; try replacing `upper(trim(status))` in stg_sales.sql with `{{ normalise_status('status') }}` and re-run build when you are comfortable. `compile` creates compiled SQL in target; `docs generate` writes manifest/catalog HTML assets; `docs serve` exposes the documentation locally. In a separate **laptop** terminal establish an SSH tunnel (replace IP/key):

~~~bash
ssh -i ~/Downloads/data-training-key.pem -N -L 8081:127.0.0.1:8081 azureuser@YOUR_VM_IP
~~~

Open [http://localhost:8081](http://localhost:8081) on your laptop, browse `mart_city_sales`, inspect fields and lineage. No inbound 8081 NSG rule is needed. Stop docs server and tunnel using Ctrl+C in their respective terminals. Optional Git: `git init`, create a `.gitignore` for `.venv/`, `target/`, `logs/`, `*.duckdb*`, `profiles/`, and secret files, then `git status`. Do not push tokens, VM keys or data to a public repository.

## Final checkpoint and cleanup

Record the actual dbt and adapter versions, four staged rows, two completed rows, two mart rows and 1700 total, passing tests, lineage screenshots if wanted. Keep `~/retail-dbt`, venv, local database, tests and profile for the capstone and optional Airflow lab. The core ADF lab does not require dbt to be hosted or invoked on the VM. If using optional Airflow, build on the local dev target first. Stop any SQL warehouse and unset credentials; deallocate the VM after the training block. No Azure managed database is needed for the DuckDB path. For production, use an approved warehouse and service-principal OAuth, CI/CD, separate dev and prod schemas, monitored scheduling and secure secret storage.

References: [dbt Core installation](https://docs.getdbt.com/docs/core/pip-install), [dbt-duckdb adapter](https://github.com/duckdb/dbt-duckdb), [Databricks dbt Core](https://learn.microsoft.com/azure/databricks/integrations/dbt), [dbt data tests](https://docs.getdbt.com/docs/build/data-tests).
