# Optional Lab – Apache Airflow for Data Pipeline Orchestration

**Optional enrichment lab | Existing Azure Ubuntu VM | Not required for core training**

The main Module 9 uses Azure Data Factory. This independent, optional lab is for participants who want to install and use Airflow after the required training. It reuses the Module 8 local dbt project and has no dependency on ADF. Modules 10 and 11 do not require its completion.

## 1. Business scenario and lab resources

The retail analyst needs the dbt mart before the morning report. Manually running commands in the right order is unreliable. Airflow orchestrates *when* and *in what order* work runs; compute engines such as Spark, dbt/SQL and Python perform the actual transformations. An orchestrator tracks state, retries, logs and dependencies. A DAG (directed acyclic graph) represents tasks with arrows and no loops.

~~~text
     Airflow scheduler + DAG processor <--- Python DAG files
                    |
                 Executor ---> task processes: Python and dbt CLI
                    |
              Metadata DB (runs/states)
                    |
            API server / browser UI
~~~

We use Airflow **3.4.1** standalone (development-only) with SQLite and a Python venv to minimise resources. The official quick start supports this pattern; Python 3.12 on Ubuntu 24.04 is supported. Airflow requires adequate memory (recommend at least 4 GiB; the existing 8 GiB VM with Oracle stopped is suitable for this small lab subject to actual utilisation). Docker Compose with PostgreSQL and worker services is a production-like teaching alternative but consumes more memory; not required. Do not expose Airflow publicly. No new VM, load balancer, Azure database or paid cloud Airflow service.

## Lab 1 – Install and start Airflow from scratch

1. Start `vm-data-training` from Azure Portal if deallocated. SSH using the same key/IP, as in Module 8. Confirm restricted NSG port 22 only.
2. Verify Module 8 local dbt project/profile and passing tests. If only cloud was used, create/build local dev target per Module 8 first. Stop Oracle to save memory (don't delete container/volume).

~~~bash
free -h
df -h /
sudo docker ps -a
sudo docker stop -t 120 oracle-free
python3 --version
sudo apt update
sudo apt install -y python3-venv curl
mkdir -p ~/retail-airflow
cd ~/retail-airflow
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
AIRFLOW_VERSION=3.4.1
PYTHON_VERSION=$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
python -m pip install "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-standard --constraint "$CONSTRAINT_URL"
python -m pip check
airflow version
~~~

`python -m venv` separates Airflow dependencies from dbt; the constraints file pins packages tested with that Airflow release; provider supplies operators. `$(...)` captures interpreter minor version. Expected Airflow 3.4.1; if constraints URL fails, verify Python version and access to official source; do not bypass constraints with random dependency versions.

Create a reusable environment file and folders, then start all local components:

~~~bash
mkdir -p ~/retail-airflow/home/dags
cat > ~/retail-airflow/lab-env.sh <<'EOF'
source "$HOME/retail-airflow/.venv/bin/activate"
export AIRFLOW_HOME="$HOME/retail-airflow/home"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__API__HOST=127.0.0.1
export AIRFLOW__API__PORT=8080
EOF
source ~/retail-airflow/lab-env.sh
airflow standalone
~~~

`AIRFLOW_HOME` isolates configuration, metadata and DAGs; `LOAD_EXAMPLES=False` keeps UI uncluttered; bind the API to loopback. `standalone` initialises the metadata DB and starts scheduler, DAG processor, API server and triggerer. Wait for Airflow ready and generated admin password; don't post credentials. Keep this terminal open. No public 8080 rule is needed even if binding differs; only SSH is exposed.

3. In a second laptop terminal make the SSH tunnel (replace placeholders; Windows PowerShell also supports this syntax):

~~~bash
ssh -i ~/Downloads/data-training-key.pem -N -L 8080:127.0.0.1:8080 azureuser@YOUR_VM_IP
~~~

`-N` creates no remote shell; `-L` forwards your local loopback port to the VM's loopback port. Open [http://localhost:8080](http://localhost:8080). Sign in as `admin` using the generated password shown in the standalone logs. If already generated, on the VM read the private file using `cat ~/retail-airflow/home/simple_auth_manager_passwords.json.generated` without sharing its content. If port is occupied on laptop, forward 8082 instead (`8082:127.0.0.1:8080`) and browse localhost:8082. Use a third SSH shell for editing DAGs while standalone runs.

## Lab 2 – Write your first DAG

In the second VM SSH session (not the tunnel), set identical environment and create a Python file manually. The DAG must live in the configured `dags` directory. Dags are parsed repeatedly; avoid network calls or heavy data processing at module import time.

~~~bash
source ~/retail-airflow/lab-env.sh
cat > "$AIRFLOW_HOME/dags/retail_intro.py" <<'EOF'
from datetime import timedelta
import pendulum
from airflow.sdk import DAG, get_current_context
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator

def extract():
    print("Extracted four accepted orders")
    return 4

def validate():
    ctx = get_current_context()
    count = ctx['ti'].xcom_pull(task_ids='extract')
    conf = ctx['dag_run'].conf or {}
    if conf.get('simulate_failure', False):
        raise ValueError('Intentional validation error for classroom demo')
    if count != 4:
        raise ValueError(f'Expected 4, received {count}')
    print(f'Validated {count} orders')

with DAG(
    dag_id='retail_intro',
    start_date=pendulum.datetime(2026, 1, 1, tz='UTC'),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={'retries': 1, 'retry_delay': timedelta(seconds=20)},
    tags=['retail-training'],
) as dag:
    a = PythonOperator(task_id='extract', python_callable=extract)
    b = PythonOperator(task_id='validate', python_callable=validate, execution_timeout=timedelta(minutes=2))
    c = BashOperator(task_id='publish', bash_command='echo "Data ready for reporting"')
    a >> b >> c
EOF
airflow dags list-import-errors
~~~

| Code | Why it matters |
|---|---|
| `DAG` | Defines the workflow and metadata |
| PythonOperator | Calls a Python callable |
| BashOperator | Executes a shell command; non-zero exit normally fails task |
| `>>` | Dependencies (extract before validate before publish) |
| `schedule=None` | Only manually triggered; avoids unattended cost |
| `catchup=False` | Does not create all past scheduled runs when enabled |
| retries/retry_delay | Try one additional time after a short wait |
| execution_timeout | Prevents a task running indefinitely |
| XCom | Passes small metadata (count 4) between tasks, not a full file/dataframe |

Wait for parser, refresh Dags in the browser until `retail_intro` appears. If import errors, inspect CLI output and logs; check indentation and provider installation. The workflow is an introductory simulation, not the actual extraction yet.

## Lab 3 – Trigger success and failure runs, inspect task logs

1. In UI select Dags > retail_intro. Unpause it (schedule is None so it does not auto-run). Select Trigger/Run and confirm default empty configuration `{}`. Open Grid/Graph or run details. Watch `extract -> validate -> publish` turn successful. Click validate > Logs. Expected `Validated 4 orders`. Locate rendered parameters/XCom where available.
2. Trigger again using JSON config `{"simulate_failure": true}`. If the UI hides the configuration field, use the VM terminal:

~~~bash
airflow dags trigger retail_intro --conf '{"simulate_failure":true}'
~~~

Observe first validation attempt fail, retry after 20 seconds and finally fail; publish is upstream_failed/skipped according to UI status. Inspect task logs. A retry cannot fix a deterministic quality failure; correct the source/configuration first. Trigger a new normal run with `{}` and ensure it succeeds. Clearing a task can rerun it in the same historical run, but doesn't correct bad inputs. For production make tasks idempotent and use backfill only for deliberate date ranges. Airflow Connections store endpoint/auth configuration (prefer secret backends), Variables store non-secret global config; XCom is run/task-scoped. A daily schedule `0 2 * * *` means 02:00 in the DAG timezone (UTC here); change back to `None` after discussing, do not activate automatic training runs. Branching chooses conditional paths; default trigger rule all_success blocks publishing if validation fails; failure notifications should go to an approved monitoring channel.

## Lab 4 – Orchestrate the real dbt workflow from Module 8

The same existing Azure VM contains the dbt project, venv and seed file. Execute actual dbt commands as dependent tasks, with an upstream source contract check. Make sure the previous docs server or interactive dbt command is stopped to avoid competing DuckDB writes. In the VM terminal create another file:

~~~bash
cat > "$AIRFLOW_HOME/dags/retail_dbt.py" <<'EOF'
from pathlib import Path
import csv
from datetime import timedelta
import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator

PROJECT = Path.home() / 'retail-dbt'
COMMAND = 'cd "$HOME/retail-dbt" && export DBT_PROFILES_DIR="$PWD/profiles" && .venv/bin/dbt '

def check_seed():
    with (PROJECT / 'seeds/branch_sales.csv').open(newline='', encoding='utf-8') as fh:
        rows = list(csv.DictReader(fh))
    ids = [r['order_id'] for r in rows]
    if len(rows) != 4 or len(set(ids)) != 4 or any(not x for x in ids):
        raise ValueError('Seed contract failed')
    print('Seed file contains 4 unique order records')
    return len(rows)

with DAG(
    dag_id='retail_dbt',
    start_date=pendulum.datetime(2026, 1, 1, tz='UTC'),
    schedule=None, catchup=False, max_active_runs=1,
    default_args={'retries': 1, 'retry_delay': timedelta(seconds=30), 'execution_timeout': timedelta(minutes=10)},
    tags=['retail-training'],
) as dag:
    check = PythonOperator(task_id='check_source', python_callable=check_seed)
    load = BashOperator(task_id='load_seed', bash_command=COMMAND + 'seed --target dev', do_xcom_push=False)
    build = BashOperator(task_id='build_models', bash_command=COMMAND + 'build --target dev --select +mart_city_sales', do_xcom_push=False)
    test = BashOperator(task_id='test_models', bash_command=COMMAND + 'test --target dev', do_xcom_push=False)
    report = BashOperator(task_id='preview_report', bash_command=COMMAND + 'show --target dev --select mart_city_sales', do_xcom_push=False)
    check >> load >> build >> test >> report
EOF
airflow dags list-import-errors
~~~

The BashOperator explicitly calls the dbt environment executable, so Airflow's own Python libraries do not need dbt. `&&` prevents continuing when `cd`/setup fails. `--target dev` ensures no Databricks token or warehouse is used; each local write task is sequential. Disabling XCom for CLI output avoids storing long logs in the metadata DB. This DAG loads the same seed then rebuilds and tests the mart; it is a real local analytics workflow. Refresh Dags, unpause retail_dbt and trigger manually. All five tasks should succeed. In preview_report logs expect Delhi 1200 and Mumbai 500. If dbt reports a missing project/profile, check absolute path, Linux user and venv; activate the dbt session separately and run debug. Check `airflow dags list-import-errors` and actual task logs before clearing tasks.

## Lab 5 – Relate Airflow to Databricks and production workloads

The local workflow is a low-resource implementation. In production a Databricks provider can trigger a pre-created Databricks job using its job ID and an approved connection with service-principal OAuth, wait for completion, then trigger dbt and validation. Do not place tokens in DAG source or use credentials in XCom. Because corporate partner OAuth, network, compute and job permissions differ, the remote connection remains a trainer walkthrough; the core capstone demonstrates ADF Notebook activity runs separately. A production Airflow deployment uses a supported external metadata database, executor, secrets backend, robust RBAC/monitoring and service-specific retries. SQLite standalone is not production.

## End-of-lab checkpoint

- Airflow 3.4.1 starts on the existing VM; browser reachable through SSH only.
- `retail_intro` succeeds, an intentional validation failure retries and blocks publish, recovery succeeds.
- `retail_dbt` executes real local dbt seed/build/test and shows the report (1700 revenue).
- Pause DAGs before leaving, Ctrl+C standalone and tunnel terminals. Retain the project, DAG files and metadata directory only if you wish to revisit this optional lab. Deallocate VM when no longer using it. Never run auto schedules for class unless explicitly authorised.

References: [Airflow quick start](https://airflow.apache.org/docs/apache-airflow/stable/start.html), [Airflow prerequisites](https://airflow.apache.org/docs/apache-airflow/stable/installation/prerequisites.html), [Airflow public API for DAG authors](https://airflow.apache.org/docs/apache-airflow/stable/public-airflow-interface.html).
