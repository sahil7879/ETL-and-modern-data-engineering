# Fast-track End-to-End Azure Data Engineering Lab - Apache Airflow

**Standalone alternative | Existing Azure VM + Databricks workspace | December 2026**


## Before the first run

This guide builds its own Azure SQL database, tables, sample data, storage account, container, directories, access connector, credential, external location, schema, volumes, compute, notebooks, jobs, dbt files and local Power BI report. Start here with an empty project. You need your own Azure login, SSH access to the Ubuntu VM, access to the East US 2 Databricks workspace, and a Windows computer for Power BI Desktop. The setup below covers the case where either Azure resource is missing.

Airflow runs on the existing VM. You create its environment, connections and DAG here. The first run lands and validates two CSVs. The final run also starts the Silver job, runs dbt on the VM and publishes Gold. No Data Factory is required.

### First login and infrastructure

1. In Chrome open [Azure Portal](https://portal.azure.com). Open Subscriptions and record your own subscription and tenant. Search Virtual machines and Azure Databricks. If both resources exist, verify their region and skip both creation instructions. Avoid starting a second VM or workspace. Use your actual SSH username and private key. Never paste credentials into a notebook.
2. **Only if the VM is missing**, open Virtual machines > Create > Azure virtual machine. Use a separate resource group rg-retail-base in East US 2, Ubuntu Server 24.04 LTS x64, a small available general-purpose size within quota (2 vCPUs and 8 GiB if available), SSH public key, username azureuser and Generate new key pair. Choose Standard SSD for the OS disk and no extra disks. Use a public IP for this SSH exercise and initially select no inbound ports. Review pricing before Create. Download the private key once and keep it private. On the VM Networking page open the network security group and add an inbound rule with source My IP or your single public IPv4 address /32, destination TCP port 22, Allow, unused priority such as 300. Confirm SSH succeeds using the command in the VM section. Set Auto-shutdown for the end of class. Deallocate while idle.
3. **Only if the workspace is missing**, check your subscription type first. Azure Free Trial subscriptions cannot create a new Azure Databricks workspace. On that account stop at the ingestion exercise if you have no existing workspace. Keep the spending limit. For an already eligible subscription, select Azure Databricks > Create > your base resource group > unique workspace name > East US 2 > Premium with Unity Catalog > review networking defaults and cost > Review + create > Create > Launch Workspace. Keep the managed resource group separate from disposable lab storage.
4. In the Databricks account console open Workspaces and inspect the workspace's Metastore field. If blank and you are the Databricks account admin, open Catalog > Metastores. Select the East US 2 metastore or create one in that region if none exists. Enter a unique name, leave optional metastore storage blank and create. Under Workspaces assign this workspace, then reopen Catalog Explorer. Do not detach an existing metastore. Azure subscription ownership alone cannot grant missing Databricks account privileges. Without access to the metastore, stop before the governed storage steps.
5. Verify the account can create storage credentials, external locations, schemas, volumes and a warehouse. Create those objects only when their numbered sections are reached. No tables, profiles, SQL scripts or sample files need to be supplied separately. In Section 10 install Power BI Desktop before opening a new blank report.

### Keep this run separate

Replace the uppercase word SUFFIX everywhere with six lowercase letters or digits, for example k8r2x7. Substitute the same suffix everywhere. If a name is taken, record the replacement. Use the exact names below wherever a later screen shows a generic example. Use your own account's existing demo-catalog if available. If it is absent, Section 5 creates it. If it belongs to a disposable exercise, use a new catalog named demo-airflow-catalog by replacing every occurrence of demo-catalog in this document's inputs, SQL, notebook cells, YAML and Power BI navigation before running. This avoids depending on storage scheduled for removal.

| Object | Name for this run |
|---|---|
| SQL logical server | sql-airflow-SUFFIX |
| Database on this new server | retail_source |
| ADLS Gen2 account | stretailairflowSUFFIX |
| Access Connector | ac-airflow-SUFFIX |
| Spark compute if using classic | retail-airflow-single |
| Warehouse | retail-airflow-sql |
| VM project directory | ~/airflow_retail_dbt |
| Power BI file | retail_airflow.pbix |
| Airflow working directory | ~/fast-airflow |

## 1. Business scenario and architecture

Our retailer wants trustworthy sales reports from a transactional database. This standalone practical replaces running all the individual modules today; it does not depend on their intermediate files. Follow the steps in order; create resources only once.

~~~text
Azure SQL retail_source (BranchRaw + Customers)
  -> Airflow full extract -> ADLS Bronze (two CSV files)
  -> Databricks PySpark -> Silver Delta + Silver Parquet + quarantine
  -> dbt build -> mart_city_sales (candidate) + six tests
  -> validation notebook -> Gold Parquet -> published_city_sales (Delta)
  -> Databricks SQL warehouse -> Power BI Desktop DirectQuery
~~~

Run the workflow manually first. Verify a new transaction and an update. Next enable a 15-minute schedule and a five-minute active report refresh. Finally change only Azure SQL and observe the report. The SQL warehouse executes dbt queries. Airflow runs dbt Core on the Ubuntu VM.

The first run uses 100 orders and 19 customers. Those numbers are baseline observations. Every run rereads both tables and replaces the dedicated snapshots. An update replaces the old amount or status, and replaying a batch adds no duplicate sales. This small batch lab has no CDC or immediate insert trigger. Keep one writer, avoid edits while copying, and leave the SQL firewall and service identities in place until scheduling stops. The two source queries are separate snapshots. A transaction committed during extraction may need the following cycle.

Only completed, valid, deduplicated orders with a customer match contribute to revenue. Pending and cancelled orders stay in Silver. Rejected rows go to quarantine. For duplicate business order IDs the lowest valid source_record_no wins. Use UPDATE to revise a transaction. This exercise requires nonempty inputs and at least one valid completed order. Empty results stop publication so the last successful report stays visible.

### Resources, versions and time budget

Allow roughly 3–4 hours if access and quota are ready; provisioning and troubleshooting can take longer. Use your own account; start with the new lab resources below.

| Resource | What to create or reuse |
|---|---|
| Ubuntu VM | Run Airflow on the Ubuntu VM during the lab. Ubuntu 24.04, Python 3.12, recommend 8 GiB RAM, 4 GiB minimum. |
| Databricks workspace | Existing, Unity Catalog enabled; catalog demo-catalog. |
| Compute | Start only when needed: available serverless or small single-node classic UC compute, current supported LTS and auto-termination. No separate PySpark installation. |
| Azure SQL | One logical server and database retail_source, free offer if eligible. |
| Storage | Standard StorageV2, HNS enabled; one private container medallion. |
| Airflow | 3.4.1 standalone, official constraints, standard and Databricks providers, ODBC Driver 18, pyodbc and Azure SDK. |
| Access Connector | Create one system-assigned managed identity connector in East US 2; no storage key. |
| Unity Catalog | One external location, three external volumes, dedicated schema. |
| SQL warehouse | Create one 2X-Small Pro/Serverless after Silver; 1 cluster, shortest auto-stop; stop after Power BI. |
| dbt | VM-based CLI is the diagram route; current compatible stable dbt Core/adapter 1.x. Managed Job optional. Ubuntu 24.04 Python 3.12 venv. No Docker/dbt Cloud. |
| Power BI | Current Power BI Desktop on Windows, official Azure Databricks connector. |

Trial credit and compute availability vary. Keep paid continuation and anonymous access disabled. Enable the schedule only during the supervised test in Section 10.

| Setting | Example (replace only actual values consistently) |
|---|---|
| Catalog | demo-catalog (hyphen is intentional) |
| Schema | fasttrack_airflow_participant01 |
| Participant / batch | airflow_participant01 / airflow01 |
| Resource group | rg-modern-data-airflow (new, East US 2) |
| Storage/SQL server/connector | unique names; record after creation |
| Container | medallion |
| External location | airflow_loc_participant01 |
| External volumes | bronze, silver, gold |
| DAG / notebook / Job | retail_airflow_pipeline / airflow_retail_transform / airflow_retail_silver_job; airflow_retail_publish_gold / airflow_retail_gold_job |
| dbt candidate and Power BI source | mart_city_sales and published_city_sales respectively |

Participants using a different ID must change schema, storage folder, dbt YAML and notebook paths together. Do not reuse another person's folder. Dedicated schema is an exercise boundary; your personal subscription and your own scoped grants isolate the training data.

### Start here - your own Azure Free Trial account (East US 2)

Continue after checking the Ubuntu VM and Databricks workspace in East US 2. Everything else is created in this guide, including SQL objects, the lake folders, identity assignments, workflow, notebooks, dbt project files and dashboard. No shared accounts or previously completed modules. You operate your own account; Azure RBAC and Unity Catalog permissions are technical requirements, not a separate approval process.

1. Open Chrome > https://portal.azure.com > Subscriptions > your subscription > Overview. Verify state Active, type Free Trial or other actual offer, and remaining credit via Cost Management + Billing. Keep the spending limit enabled. Under Access control (IAM) > Check access > View my access, verify you can create resources and assign roles (Owner, or equivalent role assignment rights). In Azure Portal > Quotas > Compute > East US 2 check total regional and VM-family vCPU quota; no quota increase or account upgrade is assumed.
2. Select Azure Databricks > your existing workspace > Overview > Launch Workspace; confirm it opens in East US 2, Catalog Explorer opens, you can create a notebook and use Unity Catalog, and your account has the workspace/metastore privileges needed below. **Microsoft documents that creating a new Azure Databricks workspace requires a subscription that is not an Azure Free Trial subscription.** A Databricks 14-day Premium DBU trial is a different offer and VM, storage and networking charges can still apply. If the existing workspace or compute cannot run on your account, the fully connected lab is blocked; complete SQL/ADLS/ingestion independently instead. Do not upgrade to pay-as-you-go, remove spending limit or create another workspace just to make this exercise work. Databricks Free Edition is not a drop-in Azure workspace replacement for ADLS external locations/ADF.
3. Search Resource groups > + Create. Choose your own subscription, name **rg-modern-data-airflow**, Region **East US 2** (Azure CLI identifier eastus2). Review + create > Create. Keep the existing VM/workspace in their original resource groups. Put only newly created resources in this separate lab group. Select East US 2 for SQL server, storage, and connector; if a free SQL offer is already pinned to another region, don't create a paid database by accident. Check availability and pause if the required region is unavailable.
4. Cost Management > Budgets > Add: optional small lab budget (e.g., equivalent of US$5 in the account billing currency), alerts at 50%, 80%, 100%, your email. A budget is a notification, NOT a hard stop. Keep the free-trial spending limit; inspect Cost analysis by resource and region. Cost data may be delayed. The portal's actual pricing estimate is authoritative for your chosen SKU.

| Resource | Low-cost classroom choice |
|---|---|
| VM | Existing Ubuntu VM only; boot only for the active lab, use same VM for dbt. Existing disks/IP may still cost when deallocated. |
| SQL Database | Free General Purpose serverless offer, when available: 100,000 vCore-seconds + 32 GB data + 32 GB backup per month; choose auto-pause at free limit, not paid continuation. If unavailable, compare Basic 5 DTU with smallest suitable serverless paid tier in portal; no paid selection is required or assumed. |
| ADLS Gen2 | Standard StorageV2, HNS, LRS, Hot tier, private container, HTTPS, no SFTP, NFS, premium tier, extra replication, private endpoint or extra file-event infrastructure. |
| Airflow | Install in Python venv on existing VM. One local standalone instance during lab, no dedicated database/server, one temporary schedule, no extra VM. |
| Databricks notebook | On-demand serverless if available on existing workspace, otherwise one small single-node classic Unity Catalog compute, supported LTS, dedicated to your user, auto-termination 10-15 min (or smallest allowed). No multi-node cluster for 100 rows. |
| SQL warehouse | Create one 2X-Small Pro/Serverless after Silver; 1 cluster, shortest auto-stop; stop after Power BI. |
| Power BI | Desktop on Windows with DirectQuery and active page refresh. |

Do not leave browser query tools connected unnecessarily: SQL serverless auto-pause can be prevented by active connections. Avoid duplicate Debug/Trigger runs. Deliberate quality checks stay intact; all cloud charges depend on subscription, compute availability, run duration and region.

References: [Azure Databricks free trial requirements](https://learn.microsoft.com/azure/databricks/getting-started/free-trial), [Azure SQL free tier](https://learn.microsoft.com/azure/azure-sql/database/free-tier), [SQL warehouse sizing and auto-stop](https://learn.microsoft.com/azure/databricks/compute/sql-warehouse/create-sql-warehouse).



## 2. Create Azure SQL Database (15–25 min)

### Step 2.1 - Provision the database and logical server

Open Google Chrome and sign in at [Azure Portal](https://portal.azure.com) with your own Azure account. Use the **Directory + subscriptions** filter at the top to select your training tenant and subscription. Use the new lab resource group created in Start here, in East US 2. A resource group groups related resources for management and cleanup; it is not a database.

1. Search **SQL databases** in the top search bar. Select the service, not SQL virtual machines or SQL managed instances. Click **+ Create** (Single database). On Basics, subscription and resource group must be your own subscription and new lab resource group; Database name: `retail_source`.
2. Next to **Server**, select **Create new**. Set Server name to a globally unique value such as `sql-airflow-SUFFIX` (replace the placeholder), Location to the East US 2. This is a *logical server* providing a network endpoint and authentication boundary; no separate VM to install. Choose Microsoft Entra authentication (recommended) and select Set admin > select your own Entra user > Select. For an optional SQL authentication fallback, configure both SQL and Entra authentication and record the chosen SQL admin username/password securely. An Entra administrator is still needed to create the managed identity database user later. Do not place credentials in notebooks or screenshots. Click OK.
3. Back on database Basics, choose No for an elastic pool and choose **Configure database** under Compute + storage. If the free database offer appears, apply it, select the free-limit auto-pause option rather than paid continuation, and confirm the displayed price. If not eligible, stop before selecting a paid SKU. The Basic 5 DTU tier is a possible low-cost paid alternative only if you independently choose to use credit; check the displayed estimate. No paid continuation is necessary. A free subscription does not guarantee all services are free.
4. Networking tab: select the public endpoint described below. For the simple classroom public-endpoint route choose Public endpoint/Selected networks (labels may vary) and Add current client IP address = Yes, only if available. Keep encryption defaults. Do not create a private endpoint or managed VNet for this small public-endpoint lab.
5. Review the remaining tabs, leave optional sample data disabled (blank database), verify resource names and pricing under **Review + create**, click Create and wait for deployment succeeded > Go to resource. On the database Overview, record the database name and server link. Click server link (or search SQL servers > your server) > Overview; copy fully qualified hostname (e.g. `sql-retail-demo.database.windows.net`).
6. On the logical SQL server, open Security > Networking. Confirm public network access is Selected networks (for public-endpoint route). Under Firewall rules select Add your client IPv4 address or enter the single current client IP as both start and end, give rule a name such as `lab-client`, then Save. If connecting from a different network, add that workstation's actual public egress IP; do not use an unrestricted IP range. This allows network traffic, but does not grant database permissions. Microsoft Entra ID > confirm the configured admin is correct.

### Step 2.2 - Connect to Azure SQL using the Portal Query editor

No database client or installation on your laptop is required for this lab.

1. In Azure Portal search **SQL databases** again > select **retail_source** (not the logical server and not system database master). In the database left menu select **Query editor** (may be marked preview).
2. Select **Continue as your Entra account** under Microsoft Entra authentication; complete the sign-in prompt. If authorized SQL login was configured, the SQL server authentication form accepts the database admin username/password; click OK. The identity used to log in must already be allowed inside this database. Portal Reader access alone is not a SQL login.
3. If the editor reports your IP is not allowed, select its Allowlist IP link (if present and authorized), or return to SQL server > Networking and add the IP as described above. Wait a few minutes, return to Query editor and Connect again. A paused serverless database may need time to resume. On a corporate network, portal Query editor also needs HTTPS connectivity. Never disable firewall or TLS to fix login.
4. Once connected, expand Tables at left (empty for a new database). Click New query if needed. Paste only the following SQL (not the Markdown fence), click **Run** in the toolbar, then read the Results and Messages tabs. Each subsequent SQL block is run the same way: replace the previous text with the next block, click Run, verify success. If a block fails, read the first error; don't rerun blindly.

~~~sql
SELECT DB_NAME() AS current_database, USER_NAME() AS database_user;
SELECT name FROM sys.schemas WHERE name = 'dbo';
SELECT SCHEMA_NAME(schema_id) AS schema_name, name AS table_name FROM sys.tables ORDER BY name;
~~~

Expected: current_database = retail_source, dbo exists, and no BranchRaw/Customers yet for a new database. A **schema** is a namespace inside a database; `dbo` is the built-in schema in SQL Server. We deliberately use `dbo.BranchRaw` and `dbo.Customers` consistently in SQL, Airflow and downstream notebooks. There is no need to create dbo. To understand creating a custom schema, the command would be `CREATE SCHEMA retail AUTHORIZATION dbo;` (optional illustration; do not use retail for this pipeline). A table is placed inside its schema using CREATE TABLE schema.table. If the existing two tables are present, run the count queries in the next section instead of repeating CREATE TABLE/INSERT. If only one exists or contents are unexpected, inspect and resolve the interrupted lab run before continuing. Do not drop unrelated objects.

**Checkpoint:** SQL database name, exact server FQDN and successful query against retail_source are recorded. Continue with the source data below in this same Query editor window.

Add the VM SQL firewall rule after starting the VM in Section 4. Leave broad Azure services access disabled.

### Create source tables once

Start in the new empty retail_source database and execute the CREATE/INSERT block, then the expansion below. No earlier module is required. If retrying this same lab, check counts first; do not duplicate inserts.

~~~sql
CREATE TABLE dbo.BranchRaw (
    source_record_no int PRIMARY KEY,
    order_id varchar(30), customer_id varchar(30),
    amount varchar(30), status varchar(30)
);
INSERT INTO dbo.BranchRaw VALUES
 (1,'301','1','1200.00',' completed'),
 (2,'302','2','800.00','PENDING'),
 (3,'303','3','-50','COMPLETED'),
 (4,'304','99','400','COMPLETED'),
 (5,'305','1','abc','COMPLETED'),
 (6,'301','1','1200.00','COMPLETED'),
 (7,'306','3',NULL,'COMPLETED'),
 (8,'307','4','350','SHIPPED'),
 (9,'308','4','250','CANCELLED'),
 (10,'309','2','500','completed');
CREATE TABLE dbo.Customers (customer_id int PRIMARY KEY, city varchar(50) NOT NULL);
INSERT INTO dbo.Customers VALUES (1,'Delhi'),(2,'Mumbai'),(3,'Delhi'),(4,'Pune');
~~~

**Checkpoint after creating the source tables:** click Run in Query editor, check Messages for success, refresh the Tables list. Run this separate query to inspect rows:
~~~sql
SELECT TOP (10) * FROM dbo.BranchRaw ORDER BY source_record_no;
SELECT * FROM dbo.Customers ORDER BY customer_id;
SELECT COUNT(*) AS raw_rows FROM dbo.BranchRaw;
SELECT COUNT(*) AS customer_rows FROM dbo.Customers;
~~~
Expect 10 and 4 for the initial seed; if already 100 and 19, skip expansion. Create defines tables in the dbo schema, INSERT populates rows, SELECT retrieves them. The raw amount intentionally remains VARCHAR to permit invalid values.

### Expand to 100 orders and 19 customers

~~~sql
INSERT INTO dbo.Customers (customer_id, city)
SELECT v.customer_id, v.city
FROM (VALUES
 (5,'Delhi'),(6,'Mumbai'),(7,'Pune'),(8,'Bengaluru'),(9,'Hyderabad'),
 (10,'Delhi'),(11,'Mumbai'),(12,'Pune'),(13,'Bengaluru'),(14,'Hyderabad'),
 (15,'Delhi'),(16,'Mumbai'),(17,'Pune'),(18,'Bengaluru'),(19,'Hyderabad')
) AS v(customer_id, city)
WHERE NOT EXISTS (SELECT 1 FROM dbo.Customers c WHERE c.customer_id=v.customer_id);
;WITH Numbers AS (
 SELECT 1 AS n UNION ALL SELECT n+1 FROM Numbers WHERE n < 90
)
INSERT INTO dbo.BranchRaw (source_record_no,order_id,customer_id,amount,status)
SELECT 10+n, CAST(400+n AS varchar(30)), CAST(5+((n-1)%15) AS varchar(30)),
       CAST(100+10*((n-1)%5) AS varchar(30)), 'COMPLETED'
FROM Numbers
WHERE NOT EXISTS (SELECT 1 FROM dbo.BranchRaw b WHERE b.source_record_no=10+n)
OPTION (MAXRECURSION 100);
SELECT COUNT(*) AS raw_rows FROM dbo.BranchRaw;
SELECT COUNT(*) AS customer_rows FROM dbo.Customers;
~~~

Expected 100 and 19. VARCHAR preserves malformed amounts and duplicates. Source_record_no identifies physical rows; order_id may repeat. Recursive CTE generates 90 numbers, modulo cycles IDs and amounts, NOT EXISTS avoids duplicate generated keys. Do not clean at source.

## 3. Create ADLS Gen2 (10 min)

### Step 3.1 - Create the storage account

Create a new dedicated storage account and container for this standalone Airflow guide. No ADF resources are required. Open Azure Portal in a new Chrome tab; keep the SQL Query editor tab available.

1. Search **Storage accounts** > select the service > **+ Create**. Basics: subscription and resource group from Section 2; Storage account name: unique lowercase letters/digits, 3-24 characters (example `stretailairflowSUFFIX`); Region: East US 2; Performance: Standard; Redundancy: Locally-redundant storage (LRS); Access tier Hot for this synthetic lab.
2. On **Advanced**, find Data Lake Storage Gen2 and tick **Enable hierarchical namespace**. This is what makes this account ADLS Gen2 and permits real directories. Keep secure transfer required; disallow anonymous blob access. On Networking choose public endpoint enabled from all networks for this synthetic lab (authentication is required; the container remains private). Do not enable anonymous access or create private endpoints. If selected networks/private endpoint policies apply, coordinate network access for VM outbound IP and Databricks before continuing.
3. Click Review + create > confirm configuration/cost and click Create. Wait for deployment complete > Go to resource. Overview/Configuration should show StorageV2 and hierarchical namespace enabled. If not, do not attempt to convert existing production storage. Under Settings > Endpoints copy the Data Lake/DFS URL, `https://YOUR_STORAGE_ACCOUNT.dfs.core.windows.net`. Record the actual storage account name (not connection string, storage key or resource ID).

### Step 3.2 - Create a private container and directories

1. From the storage account menu select **Data storage > Containers > + Container**. Name: `medallion`. Anonymous access level: Private (no anonymous access). Create. If retrying this lab and the container already exists, open it rather than creating a duplicate.
2. To create directories with your own Entra user: storage account or dedicated container > **Access control (IAM)** > Check access/My access. You need Storage Blob Data Contributor. If missing, as the Owner of your own subscription, open **Add > Add role assignment**, choose Storage Blob Data Contributor (not Storage Account Contributor), Next > User, group, or service principal > Select members > choose your own user > Select > Review + assign. Allow a few minutes. On a shared account use the authorized individual scope/ACL, not another participant's files.
3. Data storage > Containers > medallion. If the banner offers an authentication method, switch to **Microsoft Entra user account**. Use **Add directory** (or + Directory), name `airflow_participant01`, click Create. Open that directory by clicking its name.
4. Inside it create `bronze`, `silver`, and `gold` separately using Add directory. Open bronze and create `airflow01`. Use the breadcrumb to return to the participant folder when necessary. Directory names are case-sensitive: lowercase exactly as shown.
5. Verify the browser shows this hierarchy. At this point all three layers are empty. Airflow will write the raw CSVs, so don't upload them manually.

~~~text
Storage account
  medallion (private container)
    airflow_participant01/
      bronze/airflow01/
      silver/
      gold/
~~~

**Checkpoint:** Medallion is visible, HNS is on, and all four directory levels are present. If creating folders gives AuthorizationPermissionMismatch, confirm data-plane RBAC, authentication selected and role propagation. If a firewall error appears, check network settings; don't expose the container. Record both the container name and the participant path. Later we will grant the service identities permission independently; your own access does not allow Airflow or Databricks to read/write automatically.

## 4. Prepare the existing Ubuntu VM, install Airflow and authorize access (25–40 min)

**No ADF factory, linked service or integration runtime is needed.** Airflow schedules Python tasks on the VM; the tasks genuinely read Azure SQL and upload CSVs using the Azure SDK. The VM's system-assigned identity authenticates to SQL and ADLS. Databricks Access Connector is a separate identity for Spark. Airflow then invokes a Databricks Job and waits for Spark/dbt success.

### 4.1 Enable VM managed identity and permissions
Expand VM > Settings/Security > Identity > System assigned > On > Save > Yes. For the role assignment, storage container > Access control (IAM) > Add > Add role assignment > Storage Blob Data Contributor > Next > Managed identity > Select members > subscription > Virtual machine > exact VM > Select > Review + assign. Wait for role propagation. Return to retail_source Query editor as Entra admin for the CREATE USER and GRANT block below.


1. Azure Portal > Virtual machines > existing Ubuntu VM > Start if deallocated. Overview > record public/private connectivity and VM name. Security > Identity (sometimes under Settings) > System assigned > Status On > Save > confirm. Record Object (principal) ID. If already enabled, reuse. Do not create a new identity unnecessarily.
2. Storage account > medallion > IAM > Add role assignment > Storage Blob Data Contributor > Members > Managed identity > Virtual machine > choose exactly your VM > Review + assign. Use dedicated container/account; scope the role to your new dedicated container. VM needs write/read for its Bronze path. Wait for propagation. A management-plane Contributor role alone does not grant blob access.
3. Azure SQL retail_source > Query editor as Entra administrator. Replace bracketed value with exact VM managed identity display name (normally VM name). Run once; if already exists verify grants. Entra directory lookup may require administrator assistance.

~~~sql
CREATE USER [YOUR_VM_NAME] FROM EXTERNAL PROVIDER;
GRANT SELECT ON dbo.BranchRaw TO [YOUR_VM_NAME];
GRANT SELECT ON dbo.Customers TO [YOUR_VM_NAME];
~~~

4. For a VM with its own standard public IP and no NAT gateway, copy the public IPv4 address from VM > Overview. For a subnet using a NAT gateway, open VM > Networking > virtual network > Subnets > your subnet > NAT gateway > Outbound IP and record the actual egress address. In SQL server > Security > Networking > Firewall rules add a rule named lab-vm with the same address as start and end. Save and wait for propagation. If the VM test in Section 4.5 shows a different client IP, check the outbound route before changing the single-IP rule.

SQL server > Networking: add only VM's actual outbound public IP if using selected public networks (use the actual NAT egress IP if applicable); Query Editor can use your current workstation IP. Or use your configured private connectivity. VM needs outbound TCP 1433 for SQL and HTTPS 443 to Azure storage, Entra and Databricks; network/firewall may need configuration. Do not open inbound SQL or Airflow 8080. Leave Allow Azure services disabled; this lab uses a VM, not Azure IR.
5. Find the VM application ID in Microsoft Entra ID > Enterprise applications > filter Managed identities > your VM > Properties. Match the Object ID to the VM Identity page and copy the Application ID. In Databricks workspace Settings > Identity and access > Service principals > add/assign the VM system-assigned managed identity to workspace (use application/client ID, not object ID, as required). Grant workspace access now. After creating both jobs in Section 8, open each Job > Permissions > Add > select the VM service principal > CAN MANAGE RUN > Save. This identity only submits and monitors Job; Run As identity separately needs volume, table and warehouse rights. If workspace assignment is blocked, use short-lived PAT in Airflow connection as described later, not in DAG code.

### 4.2 SSH and install OS dependencies (Ubuntu 24.04, Python 3.12)
**Connect to the VM first:** Azure Portal > Virtual machines > existing Ubuntu VM > Overview > Start if stopped/deallocated > wait Running > Connect > Native SSH. Record current public IP and actual VM username. On your Windows laptop open PowerShell, substitute actual existing key path, IP and username:
~~~powershell
ssh -i "C:\Users\YOUR_USER\Downloads\YOUR_KEY.pem" azureuser@YOUR_VM_IP
~~~
If connection fails, verify permitted SSH inbound rule from your own client IP, actual username, current public IP and existing key; do not open SSH to the world. Use existing private route if required. The successful prompt is Linux, e.g. azureuser@vm:~$. Run Bash commands below on the VM, not local PowerShell. In nano paste the exact file content, Ctrl+O, Enter to save, Ctrl+X to exit.


SSH using the existing VM key and current IP. Airflow needs at least 4 GiB memory, recommend existing 8 GiB if available. Do not provision a second VM. No Docker is required. Use the dedicated AIRFLOW_HOME below.

~~~bash
free -h
df -h /
cat /etc/os-release
python3 --version
sudo apt update
sudo apt install -y python3-venv nano curl ca-certificates unixodbc unixodbc-dev odbcinst
mkdir -p ~/fast-airflow
cd ~/fast-airflow
curl -fsSL https://packages.microsoft.com/config/ubuntu/24.04/packages-microsoft-prod.deb -o packages-microsoft-prod.deb
sudo dpkg -i packages-microsoft-prod.deb
sudo apt update
sudo ACCEPT_EULA=Y apt install -y msodbcsql18
odbcinst -q -d
~~~

For other Ubuntu versions use the official Microsoft package URL matching /etc/os-release. curl downloads official repository configuration; dpkg registers it; apt installs ODBC Driver 18; ACCEPT_EULA accepts the driver's license (review first). Expected [ODBC Driver 18 for SQL Server]. Driver 18 supports encrypted SQL and system-assigned managed identity using Authentication=ActiveDirectoryMsi. No SQL username/password is needed. Do not set TrustServerCertificate=yes or install older ODBC drivers merely to suppress TLS errors.

### 4.3 Install Airflow and SDKs in a venv

~~~bash
cd ~/fast-airflow
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
AIRFLOW_VERSION=3.4.1
PYTHON_VERSION=$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
python -m pip install "apache-airflow==${AIRFLOW_VERSION}" \
  apache-airflow-providers-standard apache-airflow-providers-databricks \
  azure-identity azure-storage-file-datalake pyodbc --constraint "$CONSTRAINT_URL"
python -m pip check
airflow version
python -m pip show apache-airflow-providers-databricks azure-identity azure-storage-file-datalake pyodbc
python -m pip freeze > requirements-tested.txt
~~~

Airflow 3.4.1 is current stable at authoring; official constraints select provider/SDK versions tested against Airflow and Python, rather than forcing incompatible latest transitive packages. PyPI lists Databricks provider 7.27.0 as of 24 December 2026. The Airflow 3.4.1 constraints may resolve a different provider. Record the actual version above and retain the compatible set. Keep the resolved compatible version. This guide uses Airflow 3 SDK (not deprecated Airflow 2 imports), standard provider and Databricks provider. If installation fails, verify Python 3.12, internet/proxy, disk space, constraints URL; do not randomly upgrade Airflow. dbt dependencies stay separate (managed Databricks task or separate VM venv).

### 4.4 Create environment and start Airflow securely

~~~bash
mkdir -p ~/fast-airflow/home/dags
cat > ~/fast-airflow/lab-env.sh <<'EOF'
source "$HOME/fast-airflow/.venv/bin/activate"
export AIRFLOW_HOME="$HOME/fast-airflow/home"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__API__HOST=127.0.0.1
export AIRFLOW__API__PORT=8080
export RETAIL_SQL_SERVER=YOUR_SERVER.database.windows.net
export RETAIL_SQL_DATABASE=retail_source
export RETAIL_STORAGE_ACCOUNT=YOUR_STORAGE_ACCOUNT
export RETAIL_PARTICIPANT=airflow_participant01
EOF
nano ~/fast-airflow/lab-env.sh
source ~/fast-airflow/lab-env.sh
python -c "import os; assert all(not os.environ[k].startswith('YOUR_') for k in ('RETAIL_SQL_SERVER','RETAIL_STORAGE_ACCOUNT'))" && airflow standalone
~~~

Edit actual SQL hostname, storage name, participant folder; Ctrl+O, Enter, Ctrl+X. Never put tokens/passwords in this file. Airflow standalone starts scheduler, DAG processor, API server, triggerer and SQLite metadata for this class only, not production. Keep terminal open. Wait for admin password in logs. If port is occupied by earlier standalone, stop that instance before starting this one. Keep NSG only restricted SSH, do not expose 8080.

From a separate laptop terminal, open SSH local forwarding (replace key and IP):

~~~bash
ssh -i YOUR_KEY.pem -N -L 8080:127.0.0.1:8080 azureuser@YOUR_VM_IP
~~~

Browse http://localhost:8080, log in as admin using generated password shown privately in standalone output (or private $AIRFLOW_HOME/simple_auth_manager_passwords.json.generated on VM). If local 8080 busy, use -L 8082:127.0.0.1:8080 and localhost:8082. The tunnel protects UI, no additional Azure NSG rule. Use a separate SSH session for remaining commands, source same lab-env.sh each time. If Airflow UI is unavailable, check standalone logs and port binding. Do not expose it publicly.

### 4.5 Test SQL and ADLS from the actual VM

In second VM SSH session run the following, after sourcing environment. No credentials printed; this proves VM identity/network access. Existing Bronze directory must already exist from Section 3.

~~~bash
source ~/fast-airflow/lab-env.sh
python - <<'PY'
import os, pyodbc
from azure.identity import ManagedIdentityCredential
from azure.storage.filedatalake import DataLakeServiceClient
server = os.environ['RETAIL_SQL_SERVER']
database = os.environ['RETAIL_SQL_DATABASE']
conn = pyodbc.connect('DRIVER={ODBC Driver 18 for SQL Server};'
    f'SERVER=tcp:{server},1433;DATABASE={database};'
    'Authentication=ActiveDirectoryMsi;Encrypt=yes;TrustServerCertificate=no;', timeout=30)
try:
    cur = conn.cursor()
    print('Orders:', cur.execute('SELECT COUNT(*) FROM dbo.BranchRaw').fetchval())
    print('Customers:', cur.execute('SELECT COUNT(*) FROM dbo.Customers').fetchval())
finally:
    conn.close()
credential = ManagedIdentityCredential()
service = DataLakeServiceClient(account_url=f"https://{os.environ['RETAIL_STORAGE_ACCOUNT']}.dfs.core.windows.net", credential=credential)
directory = service.get_file_system_client('medallion').get_directory_client(f"{os.environ['RETAIL_PARTICIPANT']}/bronze/airflow01")
print('ADLS directory exists:', directory.exists())
service.close(); credential.close()
PY
~~~

Expected Orders 100, Customers 19, directory exists True. SQL failure: verify VM identity enabled, Entra database principal SELECT, actual IP/SQL firewall, hostname and SQL resume. ADLS failure: check correct storage account, Storage Blob Data Contributor role, folder and firewall. Do not open storage anonymously. Resolve this checkpoint first.

### 4.6 Configure Airflow Databricks connection

In a separate SSH session on the VM, verify provider imports before editing the DAG. If an import fails, return to Section 4.3 and check the virtual environment and pip check output.

~~~bash
source ~/fast-airflow/lab-env.sh
python -c "from airflow.sdk import DAG, task, get_current_context; from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator; from airflow.providers.standard.operators.bash import BashOperator; print('PROVIDERS_OK')"
~~~

Open Airflow UI > Admin > Connections > + Add. Connection ID `databricks_fast_airflow`, Connection Type Databricks, Host = actual Azure Databricks workspace URL (https://adb-...azuredatabricks.net, no notebook path). Leave login/password empty for VM managed identity. Extra JSON:

~~~json
{"use_azure_managed_identity": true}
~~~

To find the workspace resource ID, open Azure Portal > Azure Databricks > workspace > Properties > Resource ID. If the connection requires it, add `azure_resource_id` with actual Azure resource ID. The VM identity must be assigned to workspace and authorized to run both Jobs. Save. If Connection Type missing, verify installed Databricks provider and restart standalone after dependency changes. If authorized managed identity connection is unavailable, clear extra and enter short-lived Databricks PAT in the Password field (no login needed), save, never put PAT in DAG or command history. Revoke when done. If neither auth method is available, complete the manual handoff in your own workspace; it is not automated Airflow integration.

### 4.7 Create the Airflow DAG, first run with ingestion only

In second SSH session create file with nano. First use extraction-only DAG as provided below; once Section 8 creates Databricks Jobs, add the three downstream tasks. This avoids circular dependencies: real landing files are needed for notebook test, notebook outputs are needed for dbt models.

~~~bash
source ~/fast-airflow/lab-env.sh
nano "$AIRFLOW_HOME/dags/retail_airflow_pipeline.py"
~~~

Paste entire Python code below (not Bash). Save with Ctrl+O, Enter, Ctrl+X.

~~~python
from datetime import timedelta
import csv
import io
import os
import re
import pendulum
from airflow.sdk import DAG, task, get_current_context

def directory_client():
    from azure.identity import ManagedIdentityCredential
    from azure.storage.filedatalake import DataLakeServiceClient
    account = os.environ['RETAIL_STORAGE_ACCOUNT']
    participant = os.environ['RETAIL_PARTICIPANT']
    if not re.fullmatch(r'airflow_[a-z0-9_]+', participant):
        raise ValueError('Use assigned airflow_ participant folder')
    credential = ManagedIdentityCredential()
    service = DataLakeServiceClient(account_url=f'https://{account}.dfs.core.windows.net', credential=credential)
    directory = service.get_file_system_client('medallion').get_directory_client(f'{participant}/bronze/airflow01')
    return credential, service, directory

def copy_query(sql, filename, count_sql):
    import pyodbc
    server = os.environ['RETAIL_SQL_SERVER']
    database = os.environ['RETAIL_SQL_DATABASE']
    conn = pyodbc.connect('DRIVER={ODBC Driver 18 for SQL Server};'
        f'SERVER=tcp:{server},1433;DATABASE={database};'
        'Authentication=ActiveDirectoryMsi;Encrypt=yes;TrustServerCertificate=no;', timeout=30)
    try:
        cur = conn.cursor()
        expected = cur.execute(count_sql).fetchval()
        cur.execute(sql)
        buf = io.StringIO(newline='')
        writer = csv.writer(buf, lineterminator='\n')
        writer.writerow([c[0] for c in cur.description])
        count = 0
        for row in cur:
            writer.writerow(row)  # None becomes empty field; preserve dirty strings
            count += 1
        if count <= 0 or count != expected:
            raise ValueError(f'{filename}: expected {expected}, received {count}')
        payload = buf.getvalue().encode('utf-8')
    finally:
        conn.close()
    credential, service, directory = directory_client()
    try:
        directory.get_file_client(filename).upload_data(payload, overwrite=True)
    finally:
        service.close(); credential.close()
    print(f'COPIED {filename}: {count} rows, {len(payload)} bytes')
    return count

with DAG(
    dag_id='retail_airflow_pipeline',
    start_date=pendulum.datetime(2025,1,1,tz='UTC'),
    schedule=None, catchup=False, max_active_runs=1,
    default_args={'retries': 1, 'retry_delay': timedelta(seconds=30)},
    tags=['training','azure','retail'],
) as dag:
    @task
    def copy_branch():
        return copy_query('SELECT CAST(source_record_no AS varchar(10)) AS source_record_no, '
                          'order_id, customer_id, amount, status FROM dbo.BranchRaw ORDER BY source_record_no',
                          'branch_numbered.csv', 'SELECT COUNT(*) FROM dbo.BranchRaw')

    @task
    def copy_customers():
        return copy_query('SELECT CAST(customer_id AS varchar(10)) AS customer_id, city '
                          'FROM dbo.Customers ORDER BY customer_id', 'customers.csv', 'SELECT COUNT(*) FROM dbo.Customers')

    @task(retries=0)
    def validate_landing(orders, customers):
        context = get_current_context()
        if (context['dag_run'].conf or {}).get('simulate_failure', False):
            raise ValueError('Intentional classroom quality gate failure')
        if min(orders, customers) <= 0:
            raise ValueError('Unexpected extraction counts')
        credential, service, directory = directory_client()
        try:
            for filename, header, expected in [
                ('branch_numbered.csv', ['source_record_no','order_id','customer_id','amount','status'], orders),
                ('customers.csv', ['customer_id','city'], customers)]:
                payload = directory.get_file_client(filename).download_file().readall().decode('utf-8')
                reader = csv.reader(io.StringIO(payload, newline=''))
                if next(reader, None) != header:
                    raise ValueError(f'Wrong CSV header: {filename}')
                rows = list(reader)
                if len(rows) != expected or any(len(r) != len(header) for r in rows):
                    raise ValueError(f'Wrong CSV shape: {filename}')
                print(f'LANDING_OK {filename}: {len(rows)} rows')
        finally:
            service.close(); credential.close()
        return 'LANDING_OK'

    branch = copy_branch()
    customers = copy_customers()
    branch >> customers
    landing_check = validate_landing(branch, customers)
~~~

TaskFlow @task makes Python tasks; returns are small XCom metadata (counts only), not datasets. CSV writer quotes fields and preserves source values; uploads use ADLS DFS endpoint with VM identity. Rows are intentionally tiny; production large extracts would stream/chunk, use paging or managed ingestion instead of in-memory buffers. `>>` creates dependency, validation depends on both copies. schedule=None, no backfills, max_active_runs=1, fixed batch overwrites own files only. Copy retries transient failure, gate does not retry a deterministic mismatch. No cloud calls at DAG parse time.

Validate/import:

~~~bash
python -m py_compile "$AIRFLOW_HOME/dags/retail_airflow_pipeline.py"
airflow dags list-import-errors
airflow dags list
~~~

Wait for DAG processor refresh in UI; Dags > retail_airflow_pipeline > unpause if needed > Trigger DAG (no config). Grid shows copy_branch, copy_customers, validate_landing green; open task log to see 100, 19, LANDING_OK. Inspect actual files in storage account/medallion/airflow_participant01/bronze/airflow01. This initial extraction run produces files for notebook testing; next add Silver Job, dbt CLI and Gold publication tasks.

## 5. Connect ADLS to Unity Catalog: one external location, three external volumes (20–30 min)

### Step 5.1 - Connect a separate Azure identity to ADLS

Airflow VM's identity writes the raw files; Databricks must use a separate Access Connector identity to read and publish. You will not copy storage keys into Spark configuration.

1. In Azure Portal search **Access Connector for Azure Databricks** > Create. Select your own subscription, resource group, East US 2, unique name `ac-airflow-SUFFIX`. Managed Identity tab > System-assigned On > Review + create > Create. Wait > Go to resource.
2. In connector Overview or Properties click the copy icon beside **Resource ID**. It starts `/subscriptions/...` and ends `/providers/Microsoft.Databricks/accessConnectors/<name>`. Do not copy the shorter object/principal ID here. Save the full ID in your non-secret configuration notes.
3. Open storage account > medallion container > Access control (IAM) > + Add role assignment > Storage Blob Data Contributor > Next > Managed identity > Select members > select subscription > resource type Access Connector for Azure Databricks > exact connector > Select > Review + assign. Confirm role assignment. This identity needs read/write for all three lab folders; restrict the scope to your new lab storage. Wait for propagation. Also verify network access from Databricks to this storage.

### Step 5.2 - Launch Databricks and register storage credential

1. Azure Portal search Azure Databricks > select the existing workspace > Overview > **Launch Workspace**. Sign in to the same tenant. Do not create another workspace.
2. In Databricks left sidebar click **Catalog** (Data icon). In Catalog Explorer click + > Create a credential; alternatively Connect > Credentials > Create. For credential type choose Azure Managed Identity / storage credential, name `airflow_cred_participant01`; paste the complete Access Connector resource ID from Step 5.1. Leave read-only disabled because we also write Silver and Gold. Click Create. If the menu or permission is missing, sign in to your own workspace as its admin and check metastore privileges; if UC is unavailable the integrated route is blocked. No secret-key workaround.
3. Catalog > + > Create an external location (or Connect > External Locations > Create). Name `airflow_loc_participant01`; Storage Type Azure Data Lake Storage; URL:

~~~text
abfss://medallion@YOUR_STORAGE_ACCOUNT.dfs.core.windows.net/airflow_participant01/
~~~

4. Select the new airflow_cred_participant01 credential; use read/write access. Under file events disable automatic file events for this batch exercise (otherwise extra Azure queue/Event Grid roles may be required). Click Test connection/Validate if offered; then Create. Requires CREATE EXTERNAL LOCATION on metastore and credential. Do not choose the whole storage account or overlap Databricks managed storage. A credential tells WHO can access storage; external location tells WHERE that identity may access.

### Step 5.3 - Create schema and three external volumes

1. Catalog Explorer > look for **demo-catalog**. If it already exists in your own workspace, open it and create the new schema below (we reuse only the catalog namespace, not existing data). If absent: in Azure Portal storage > medallion > airflow_participant01 create a new directory **managed_catalog** beside bronze, silver and gold. In Databricks Catalog Explorer > + > Create catalog > Standard catalog > Name demo-catalog; specify managed storage location `abfss://medallion@YOUR_STORAGE_ACCOUNT.dfs.core.windows.net/airflow_participant01/managed_catalog/` using the external location just created. Click Create. Your identity needs CREATE CATALOG and CREATE MANAGED STORAGE on that external location. This separate directory holds managed Delta tables; never choose bronze/silver/gold themselves. If you cannot create a catalog, check your workspace/metastore privileges. In the portal create a sibling directory managed_schema under medallion/airflow_participant01. In Catalog Explorer select demo-catalog > Create schema > name fasttrack_airflow_participant01. In the storage location field select this lab's external location and enter abfss://medallion@YOUR_STORAGE_ACCOUNT.dfs.core.windows.net/airflow_participant01/managed_schema/ with the actual account name. Click Create. This dedicated managed storage path requires CREATE MANAGED STORAGE on your external location and CREATE SCHEMA plus USE CATALOG on the catalog. Keep managed_schema separate from managed_catalog and all three volume paths. It starts empty; do not use data from older exercises.
2. Select the schema > **Create > Volume**. Name `bronze`, Type **External** (not Managed). External location airflow_loc_participant01; edit path to subdirectory `bronze` so full URI ends /airflow_participant01/bronze/. Click Create.
3. Repeat exactly for `silver` -> /airflow_participant01/silver/ and `gold` -> /airflow_participant01/gold/. Each maps to a different directory. Do not place a volume on the external location root or underneath another volume. When you select each volume, verify Location/Details shows correct full ADLS path.
4. Catalog Explorer > demo-catalog > fasttrack_airflow_participant01 > Volumes > bronze > airflow01. Look for exactly branch_numbered.csv and customers.csv. No file has been copied again: the volume reads the same ADLS directory that ingestion wrote. Silver and Gold are initially empty.
5. If the creator can't create volumes, your signed-in identity needs USE CATALOG, USE SCHEMA, CREATE VOLUME and CREATE EXTERNAL VOLUME on external location. Notebook executor needs parent USE, READ VOLUME on bronze, READ and WRITE VOLUME on silver/gold, and CREATE TABLE/MODIFY for lab tables; dbt needs SELECT/MODIFY/CREATE TABLE and warehouse access as applicable. In Catalog Explorer select object > Permissions > Grant, choose correct identity and exact privileges (admin only). Don't grant broad admin.

### Step 5.4 - Check the mapping

| Layer | ADLS subdirectory under airflow_participant01/ | Databricks path |
|---|---|---|
| Bronze | bronze/airflow01/ | /Volumes/demo-catalog/fasttrack_airflow_participant01/bronze/airflow01/ |
| Silver | silver/ | /Volumes/demo-catalog/fasttrack_airflow_participant01/silver/ |
| Gold | gold/ | /Volumes/demo-catalog/fasttrack_airflow_participant01/gold/ |

**Checkpoint:** three external volumes, two Bronze files visible. If ADLS has files but volume is empty, compare complete URI, container, participant and batch; verify connector's IAM role and parent USE/READ VOLUME privileges. Do not use legacy DBFS mounts. A manual upload fallback is not a connected external-volume pipeline.

## 6. Create the Silver transformation notebook (30–40 min)

### Create compute for the notebook (do this just before executing Spark)

In your existing Databricks workspace click **Compute** > Create compute if no suitable running compute exists. If notebook serverless is available and selectable, use it instead (no classic VM cluster to create); check cost/availability first. Otherwise choose the simple form, name **retail-airflow-single**, select Single node (no workers), a currently supported LTS Runtime (prefer the most recent offered compatible LTS; 16.4/17.3/18 LTS if offered), Standard runtime (not ML/GPU), Dedicated access mode assigned to yourself (Unity Catalog-compatible) if available for this single-node configuration. Select smallest suitable x64 general-purpose node with quota, ideally 2-4 vCPUs and 8-16 GiB; check available list and DBU/VM cost. Set Auto terminate after 10-15 minutes or minimum selectable. Do not choose autoscaling or multiple workers for this dataset; do not choose an unavailable family or upgrade the account. Click Create compute, wait Running and attach notebook from top right. For a retry, restart the compute you created here. Do not create compute merely for catalog UI operations. For a Databricks Job choose this same eligible existing compute (if supported) or serverless; never keep an extra classic cluster running. Stop it after the Silver test if waiting a long time, then restart only for the subsequent job/Gold export; finally terminate it.


Workspace > your user folder > Create > Notebook, Python, name airflow_retail_transform. Attach the small UC-compatible lab compute.  Run each cell below with Shift+Enter. All overwrites affect only this dedicated schema and fixed airflow01 export paths. Do not run concurrent instances. No extra library installation.

### How to enter and execute notebook cells

Open Workspace > Users > your own folder > Create > Notebook; choose Python and the exact notebook name specified above. Use compute selector at top right: choose existing suitable Unity Catalog compute, Start/Connect if needed and wait running. Do not choose a SQL warehouse to run PySpark. Use + Code between cells, paste only code (not Markdown fences); name/number cells as desired. Run each cell with Shift+Enter or triangle Run cell and inspect output before continuing. Stop on an error or assertion. SQL inside spark.sql runs against Unity Catalog, not Azure SQL Database. To fix variables, rerun configuration and then downstream cells in order.

### Cell 1 - configuration

~~~python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from decimal import Decimal
import re

CATALOG = "demo-catalog"
SCHEMA = "fasttrack_airflow_participant01"
BATCH = "airflow01"
assert re.fullmatch(r"[A-Za-z0-9_-]+", CATALOG)
assert re.fullmatch(r"[A-Za-z0-9_]+", SCHEMA) and SCHEMA.startswith("fasttrack_")
q = chr(96)
def table(name):
    return f"{q}{CATALOG}{q}.{q}{SCHEMA}{q}.{q}{name}{q}"

BRONZE, SILVER, REJECT = [table(n) for n in
    ("bronze_orders", "silver_orders", "quarantine_orders")]
root = f"/Volumes/{CATALOG}/{SCHEMA}"
bronze_path = f"{root}/bronze/{BATCH}"
silver_path = f"{root}/silver/{BATCH}/orders"
print("Spark:", spark.version)
display(dbutils.fs.ls(bronze_path))
~~~

Backticks (chr(96)) quote SQL identifiers including hyphenated catalog names. Volume paths instead use raw names. Expected two files. Use the three external volumes just created in Section 5.

### Cell 2 - ingest Bronze (extract/load already performed by Airflow)

~~~python
raw_schema = "source_record_no LONG, order_id STRING, customer_id STRING, amount STRING, status STRING"
customer_schema = "customer_id LONG, city STRING"
raw = (spark.read.schema(raw_schema).option("header", True)
       .option("enforceSchema", False).option("mode", "FAILFAST")
       .csv(f"{bronze_path}/branch_numbered.csv"))
customers = (spark.read.schema(customer_schema).option("header", True)
             .option("enforceSchema", False).option("mode", "FAILFAST")
             .csv(f"{bronze_path}/customers.csv"))
n_raw, n_customers = raw.count(), customers.count()
assert n_raw > 0 and n_customers > 0
assert raw.select("source_record_no").distinct().count() == n_raw
assert raw.filter(F.col("source_record_no").isNull() |
                  (F.col("source_record_no") <= 0)).count() == 0
assert customers.select("customer_id").distinct().count() == n_customers
assert customers.filter(F.col("customer_id").isNull() |
                        F.col("city").isNull() | (F.trim("city") == "")).count() == 0
print("Snapshot", n_raw, n_customers)

bronze = raw.withColumn("batch_id", F.lit(BATCH)).withColumn("ingested_at", F.current_timestamp())
bronze.write.format("delta").mode("overwrite").saveAsTable(BRONZE)
display(spark.table(BRONZE).orderBy("source_record_no").limit(12))
~~~

Explicit schema keeps bad amounts as strings. FAILFAST detects incorrect CSV structure; it does not validate business values. Managed Bronze table has 100 records and audit fields. Customer reference contains 19 unique IDs. Original CSVs remain in the bronze external volume.

### Cell 3 - validate, type cast and join

~~~python
typed = (spark.table(BRONZE)
    .withColumn("order_key", F.expr("try_cast(trim(order_id) AS BIGINT)"))
    .withColumn("customer_key", F.expr("try_cast(trim(customer_id) AS BIGINT)"))
    .withColumn("amount_value", F.expr("try_cast(trim(amount) AS DECIMAL(10,2))"))
    .withColumn("status_value", F.upper(F.trim("status"))))
lookup = customers.select(F.col("customer_id").alias("customer_key"),
                          F.col("city").alias("lookup_city"))
joined = typed.join(lookup, "customer_key", "left")
id_ok = (F.trim("order_id").rlike(r"^[0-9]+$") &
         F.trim("customer_id").rlike(r"^[0-9]+$") &
         (F.col("order_key") > 0) & (F.col("customer_key") > 0))
amount_ok = ((F.col("amount_value") > 0) &
             F.trim("amount").rlike(r"^[0-9]+(?:\.[0-9]{1,2})?$"))
status_ok = F.col("status_value").isin("COMPLETED", "PENDING", "CANCELLED")
classified = joined.withColumn("reason",
    F.when(~F.coalesce(id_ok, F.lit(False)), "INVALID_ID")
     .when(~F.coalesce(amount_ok, F.lit(False)), "INVALID_AMOUNT")
     .when(~F.coalesce(status_ok, F.lit(False)), "INVALID_STATUS")
     .when(F.col("lookup_city").isNull(), "UNKNOWN_CUSTOMER")
     .otherwise(F.lit(None).cast("string")))
display(classified.select("source_record_no", "order_id", "amount", "status", "reason")
        .orderBy("source_record_no").limit(12))
~~~

try_cast returns NULL for malformed conversion rather than failing under ANSI mode; SQL expression works without newer Python Column.try_cast. trim and upper standardize text, left join preserves unknown IDs, regex checks format, when chooses rejection reason. coalesce handles SQL three-valued Boolean logic.

### Cell 4 - deterministic deduplication, Silver, quarantine

~~~python
ranked = (classified.filter(F.col("reason").isNull())
    .withColumn("rn", F.row_number().over(
        Window.partitionBy("order_key").orderBy("source_record_no"))))
reject_cols = ["source_record_no", "order_id", "customer_id", "amount", "status", "reason"]
rejected = (classified.filter(F.col("reason").isNotNull()).select(*reject_cols)
    .unionByName(ranked.filter("rn > 1")
       .withColumn("reason", F.lit("DUPLICATE_ORDER_ID")).select(*reject_cols)))
silver = ranked.filter("rn = 1").select(
    "source_record_no", F.col("order_key").alias("order_id"),
    F.col("customer_key").alias("customer_id"),
    F.col("amount_value").alias("amount"), F.col("status_value").alias("status"),
    F.col("lookup_city").alias("city"))

n_ok, n_bad = silver.count(), rejected.count()
assert n_ok + n_bad == n_raw
assert silver.select("order_id").distinct().count() == n_ok
decisions = silver.select("source_record_no").unionByName(rejected.select("source_record_no"))
assert decisions.distinct().count() == n_raw
assert decisions.exceptAll(raw.select("source_record_no")).count() == 0
assert raw.select("source_record_no").exceptAll(decisions).count() == 0
assert silver.filter(F.col("status") == "COMPLETED").count() > 0

rejected.write.format("delta").mode("overwrite").saveAsTable(REJECT)
silver.write.format("delta").mode("overwrite").saveAsTable(SILVER)
silver.write.mode("overwrite").parquet(silver_path)
display(spark.table(SILVER).limit(10))
display(spark.table(REJECT).orderBy("source_record_no"))
~~~

The window keeps one valid row per order. Each source record must appear exactly once in Silver or quarantine. On the initial seed, inspect rejects 3, 4, 5, 6, 7 and 8. Subsequent runs can have different counts.

### Cell 5 - verify the current Silver snapshot

~~~python
saved = spark.table(SILVER)
assert saved.count() == n_ok
assert spark.table(REJECT).count() == n_bad
assert spark.read.parquet(silver_path).count() == n_ok
n_completed = saved.filter("status = 'COMPLETED'").count()
print(f"SILVER_GATE_PASS raw={n_raw} accepted={n_ok} rejected={n_bad} completed={n_completed}")
~~~

The initial log should show 100, 94, 6 and 92. Stop on a failed assertion. Leave Gold modelling to dbt.

## 7. SQL Warehouse and dbt (30–45 min)

### Step 1 - warehouse

Use the VM installation in Step 3. Keep the Airflow and dbt environments separate.

In Databricks > SQL Warehouses > Create SQL Warehouse (one new warehouse only). Name retail-airflow-sql; choose 2X-Small or the smallest available (not the default X-Large), Pro or Serverless if available, min/max clusters 1, shortest selectable Auto Stop. Review the displayed cost > Create, wait Running. Copy Server hostname and HTTP path from Connection details. SQL Editor > New query > select this warehouse > run the verification SQL below. Use this same warehouse for dbt and Power BI. On a retry, restart the warehouse you created here.


Your user needs CAN USE on the warehouse, USE CATALOG/SCHEMA, SELECT and appropriate CREATE TABLE/MODIFY rights on the new lab schema. Continue with the following query:

~~~sql
SELECT COUNT(*) AS accepted FROM `demo-catalog`.fasttrack_airflow_participant01.silver_orders;
SELECT COUNT(*) AS completed FROM `demo-catalog`.fasttrack_airflow_participant01.silver_orders WHERE status = 'COMPLETED';
~~~

Expected 94 accepted and 92 completed. Warehouse Connection details > record Server hostname (without https://) and HTTP path for Power BI/CLI. Warehouse charges may apply; stop later.

### Step 2 - create a dbt project manually

Read all six file blocks. Create each file in Step 3 using the exact relative path shown. The tests reconcile each city with the current Silver data.

**airflow_retail_dbt/dbt_project.yml**
~~~yaml
name: fast_retail
version: '1.0.0'
config-version: 2
profile: fast_retail
model-paths: [models]
test-paths: [tests]
quoting:
  database: true
  schema: true
  identifier: true
models:
  fast_retail:
    +materialized: view
~~~

**models/sources.yml**
~~~yaml
version: 2
sources:
  - name: retail
    database: demo-catalog
    schema: fasttrack_airflow_participant01
    quoting:
      database: true
      schema: true
      identifier: true
    tables:
      - name: silver_orders
~~~

**models/stg_completed_orders.sql**
~~~sql
select order_id, customer_id, city, amount
from {{ source('retail', 'silver_orders') }}
where status = 'COMPLETED'
~~~

**models/mart_city_sales.sql**
~~~sql
{{ config(materialized='table') }}
select city, count(*) as completed_orders, sum(amount) as revenue_inr
from {{ ref('stg_completed_orders') }}
group by city
~~~

**models/schema.yml**
~~~yaml
version: 2
models:
  - name: stg_completed_orders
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

**tests/reconcile_gold.sql**
~~~sql
with expected as (
    select city, count(*) as completed_orders, sum(amount) as revenue_inr
    from {{ source('retail', 'silver_orders') }}
    where status = 'COMPLETED'
    group by city
), actual as (
    select city, completed_orders, revenue_inr from {{ ref('mart_city_sales') }}
)
select coalesce(e.city,a.city) as mismatch_city
from expected e full outer join actual a on e.city = a.city
where e.city is null or a.city is null
   or not (e.completed_orders <=> a.completed_orders)
   or not (e.revenue_inr <=> a.revenue_inr)
union all
select 'EMPTY_MART' where not exists (select 1 from actual)
~~~

The five column tests and this reconciliation must pass. The query returns one row for each mismatch. The candidate can change before dbt finishes testing, so only connect the report to published_city_sales.

### Step 3 - install and configure dbt on existing VM
**Connect to the VM first:** Azure Portal > Virtual machines > existing Ubuntu VM > Overview > Start if stopped/deallocated > wait Running > Connect > Native SSH. Record current public IP and actual VM username. On your Windows laptop open PowerShell, substitute actual existing key path, IP and username:
~~~powershell
ssh -i "C:\Users\YOUR_USER\Downloads\YOUR_KEY.pem" azureuser@YOUR_VM_IP
~~~
If connection fails, verify permitted SSH inbound rule from your own client IP, actual username, current public IP and existing key; do not open SSH to the world. Use existing private route if required. The successful prompt is Linux, e.g. azureuser@vm:~$. Run Bash commands below on the VM, not local PowerShell. In nano paste the exact file content, Ctrl+O, Enter to save, Ctrl+X to exit.


Open a fresh SSH session for dbt. The dbt project has its own Python virtual environment. Use the same Ubuntu login throughout.

~~~bash
sudo apt update
sudo apt install -y python3 python3-venv nano
mkdir -p ~/airflow_retail_dbt/models ~/airflow_retail_dbt/tests ~/airflow_retail_dbt/profiles
cd ~/airflow_retail_dbt
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install 'dbt-core>=1.10.5,<2' 'dbt-databricks==1.13.2'
python -m pip check
dbt --version
python -m pip freeze > requirements-tested.txt
~~~

From the project directory, run these editor commands one at a time. For each file paste the matching block from Step 2, then press Ctrl+O, Enter and Ctrl+X. For the last file use the profile below. Keep the folder structure exactly as shown.

~~~bash
nano dbt_project.yml
nano models/sources.yml
nano models/stg_completed_orders.sql
nano models/mart_city_sales.sql
nano models/schema.yml
nano tests/reconcile_gold.sql
nano profiles/profiles.yml
~~~

~~~yaml
fast_retail:
  target: cloud
  outputs:
    cloud:
      type: databricks
      catalog: demo-catalog
      schema: fasttrack_airflow_participant01
      host: YOUR_WAREHOUSE_HOSTNAME
      http_path: YOUR_WAREHOUSE_HTTP_PATH
      token: "{{ env_var('DBT_DATABRICKS_TOKEN') }}"
      threads: 1
~~~

Replace your actual values. PAT only if allowed (Databricks user Settings > Developer > Access tokens > Generate short-lived token). This VM route needs a workspace that allows a short-lived PAT. If tokens are disabled, stop here until you have a supported authentication method. Enter privately:

~~~bash
export DBT_PROFILES_DIR="$PWD/profiles"
read -rs -p 'Databricks token: ' DBT_DATABRICKS_TOKEN; echo
export DBT_DATABRICKS_TOKEN
dbt debug && dbt parse --no-partial-parse && dbt ls --resource-type test
unset DBT_DATABRICKS_TOKEN
~~~

Check the terminal output before proceeding. Expect a successful connection, a successful project parse and six tests in the list. If one fails, correct the host, HTTP path, file names or YAML indentation and repeat the entire block including token entry. The final unset clears the credential and can hide a previous error in the shell exit status. The actual build runs in Section 8.

### Step 4 - create the publication notebook

Workspace > Users > your folder > Create > Notebook > Python. Name it airflow_retail_publish_gold. Paste this single cell. Let the orchestrator run it only after dbt build succeeds. The job user needs SELECT on Silver and the candidate, CREATE TABLE and MODIFY on its reporting table, and READ VOLUME plus WRITE VOLUME on gold.

~~~python
from pyspark.sql import functions as F

ns = "`demo-catalog`.`fasttrack_airflow_participant01`"
fields = ["city", "completed_orders", "revenue_inr"]
candidate = spark.table(f"{ns}.mart_city_sales").select(*fields)
expected = (spark.table(f"{ns}.silver_orders")
            .filter("status = 'COMPLETED'").groupBy("city")
            .agg(F.count("*").alias("completed_orders"),
                 F.sum("amount").alias("revenue_inr")).select(*fields))
def verify(frame):
    assert frame.count() > 0
    assert frame.exceptAll(expected).count() == 0
    assert expected.exceptAll(frame).count() == 0

verify(candidate)
path = "/Volumes/demo-catalog/fasttrack_airflow_participant01/gold/airflow01/city_sales"
candidate.write.mode("overwrite").parquet(path)
verify(spark.read.parquet(path).select(*fields))
totals = candidate.agg(F.count("*"), F.sum("completed_orders"), F.sum("revenue_inr")).first()
report = f"{ns}.published_city_sales"
candidate.withColumn("published_at_utc", F.current_timestamp()).write.format("delta").mode("overwrite").saveAsTable(report)
print(f"GOLD_PUBLISHED cities={totals[0]} orders={totals[1]} revenue={totals[2]}")
~~~

The final Delta overwrite is the report publication point. If validation fails before that commit, the previous reporting table stays available. Gold Parquet and Delta are separate writes. A failed export can leave incomplete files, so Power BI reads the published Delta table. Check its timestamp if a task loses its connection after the commit.

## 8. Complete Airflow orchestration (VM dbt route)

1. In Databricks Jobs & Pipelines > Create > Job airflow_retail_silver_job. Add one Notebook task transform > select airflow_retail_transform > the small UC-compatible lab compute. Set Run As authorized principal, maximum concurrent runs 1, no schedule. Save and record numeric Job ID.
2. Create second Job airflow_retail_gold_job with one Notebook task publish_gold > select airflow_retail_publish_gold > the small UC-compatible lab compute. Run As needs SELECT on mart and Gold volume rights. Max concurrent runs 1, no schedule. Record its numeric Job ID. Grant Airflow connection identity CAN MANAGE RUN on both Jobs.
3. Airflow UI > Admin > Connections > + Add: ID dbt_fast_cli, type Generic, Password = short-lived Databricks PAT for dbt warehouse user. Never put token in DAG, YAML, shell history or logs. This route requires a valid dbt credential throughout the test. If PAT access is disabled, resolve authentication before scheduling. Keep dbt and Airflow venvs separate.
4. Before editing, sign in as the same Ubuntu user running standalone. Check the job IDs against the **Jobs** pages, as each run has a different run ID. Verify the dbt executable and profile are accessible from this account.

~~~bash
test -x "$HOME/airflow_retail_dbt/.venv/bin/dbt" && test -r "$HOME/airflow_retail_dbt/profiles/profiles.yml" && echo DBT_FILES_OK
~~~

Continue only after DBT_FILES_OK. Edit the existing DAG in the Airflow environment.

~~~bash
source ~/fast-airflow/lab-env.sh
nano "$AIRFLOW_HOME/dags/retail_airflow_pipeline.py"
~~~

Add imports at top:

~~~python
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.standard.operators.bash import BashOperator
~~~

After landing_check = validate_landing(branch, customers), add inside the existing with DAG block (four-space indent). Replace BOTH example Job IDs:

~~~python
    run_silver = DatabricksRunNowOperator(
        task_id='run_silver',
        databricks_conn_id='databricks_fast_airflow',
        job_id=123456789,
        wait_for_termination=True,
        polling_period_seconds=30,
        deferrable=False,
        retries=0,
        execution_timeout=timedelta(minutes=90),
    )
    run_dbt_cli = BashOperator(
        task_id='run_dbt_cli',
        bash_command='cd "$HOME/airflow_retail_dbt" && source .venv/bin/activate && export DBT_PROFILES_DIR="$PWD/profiles" && dbt build',
        env={"DBT_DATABRICKS_TOKEN": "{{ conn.dbt_fast_cli.password }}"},
        append_env=True,
        retries=0,
        execution_timeout=timedelta(minutes=30),
    )
    publish_gold = DatabricksRunNowOperator(
        task_id='publish_gold',
        databricks_conn_id='databricks_fast_airflow',
        job_id=987654321,
        wait_for_termination=True,
        polling_period_seconds=30,
        deferrable=False,
        retries=0,
        execution_timeout=timedelta(minutes=90),
    )
    landing_check >> run_silver >> run_dbt_cli >> publish_gold
~~~

Databricks operators wait for remote completion. BashOperator runs dbt on VM, SQL executes in warehouse. A failed dbt build exits nonzero; Gold publication is blocked. If a task times out, check/cancel active remote run before retry.

5. Validate DAG:

~~~bash
python -m py_compile "$AIRFLOW_HOME/dags/retail_airflow_pipeline.py"
airflow dags list-import-errors
airflow dags list
~~~

Wait for Graph refresh:

~~~text
copy_branch -> copy_customers -> validate_landing -> run_silver -> run_dbt_cli -> publish_gold
~~~

Trigger once with empty configuration. Verify all six tasks succeed, including six dbt tests and GOLD_PUBLISHED. Keep schedule=None until Section 10. To run manually again, open Dags > retail_airflow_pipeline > Trigger, use empty configuration and inspect the latest run's Grid and task logs.

## 9. Build the live report and test the pipeline manually

### 9.1 Connect the validated table

1. In Databricks SQL Editor choose the same warehouse as dbt. Run this query and keep it for troubleshooting.

~~~sql
SELECT COUNT(*) AS cities, SUM(completed_orders) AS orders,
       SUM(revenue_inr) AS revenue_inr, MAX(published_at_utc) AS last_publish
FROM `demo-catalog`.fasttrack_airflow_participant01.published_city_sales;
~~~

2. Confirm five cities, 92 completed orders and INR 12,500. Record last_publish. If the table is missing, inspect the publication task and the dbt target schema. Verify your reporting identity has CAN USE on the warehouse, USE CATALOG, USE SCHEMA and SELECT on the table.
3. On Windows install Power BI Desktop from Microsoft Store. Open a blank report. If you already built an Import report, save it separately and start a fresh DirectQuery report. In Databricks SQL Warehouses > retail-airflow-sql > Connection details copy Server hostname without https:// and the HTTP path.
4. Power BI Desktop > Home > Get data > More > Azure Databricks > Connect. Paste the two values, select **DirectQuery** and sign in with your Microsoft Entra account. In Navigator expand demo-catalog > fasttrack_airflow_participant01 > **published_city_sales**. Check only this table and select Load. Avoid the intermediate mart_city_sales and local CSV files.
5. In Model view select the table and confirm Storage mode is DirectQuery. In Report view add a clustered column chart with city on X and Sum of revenue_inr on Y. Add three Cards for Sum of revenue_inr, Sum of completed_orders and Distinct count of city. Format revenue as INR and display units as None. Add a table with city, completed_orders, revenue_inr and published_at_utc. Choose the timestamp itself instead of Date hierarchy. Clear filters and save as retail_airflow.pbix.
6. Click an empty area of the canvas > Format page > Page refresh. Turn it on, choose Fixed interval and set five minutes. If unavailable, check the connector and DirectQuery storage mode. Leave this report page active and the computer awake. Publishing to Power BI Service is outside this Desktop exercise. A closed PBIX cannot display automatic updates. Repeated polling can keep the SQL warehouse billable.

### 9.2 Manual change test

Keep the pipeline schedule disabled. Open Azure Portal > SQL databases > retail_source > Query editor. Verify the baseline order 302 is PENDING for INR 800 and customer 1 is Delhi. Run the following in the dedicated lab database. The checks prevent overwriting unrelated records and make the insert safe to repeat after a successful test.

~~~sql
SET XACT_ABORT ON;
BEGIN TRANSACTION;
IF EXISTS (SELECT 1 FROM dbo.BranchRaw WHERE source_record_no=101 OR order_id='1001')
   AND NOT EXISTS (SELECT 1 FROM dbo.BranchRaw WHERE source_record_no=101 AND order_id='1001'
                   AND customer_id='1' AND amount='2500.00' AND status='COMPLETED')
BEGIN
    ROLLBACK TRANSACTION;
    THROW 50001, 'Test key 101 or order 1001 already in use', 1;
END;
IF NOT EXISTS (SELECT 1 FROM dbo.BranchRaw WHERE source_record_no=101)
    INSERT INTO dbo.BranchRaw (source_record_no,order_id,customer_id,amount,status)
    VALUES (101,'1001','1','2500.00','COMPLETED');
UPDATE dbo.BranchRaw SET status='COMPLETED'
WHERE source_record_no=2 AND order_id='302' AND status='PENDING';
COMMIT TRANSACTION;
SELECT * FROM dbo.BranchRaw WHERE source_record_no IN (2,101);
~~~

Manually start the entire workflow once using Airflow > Dags > retail_airflow_pipeline > Trigger with empty configuration. Monitor the copy, Silver, dbt and publication stages. Confirm the report reaches INR 15,800. Delhi gains INR 2,500 and Mumbai gains INR 800. Rerun the same workflow without changing SQL. The timestamp advances while orders and revenue remain unchanged. No append or double counting is expected.

### 9.3 Controlled failure and recovery

Record the timestamp now. Pause after the expected failure to check the report before you start the recovery run.

Before enabling the schedule, manually trigger the DAG with {"simulate_failure": true}. Confirm validate_landing fails and the three downstream tasks are blocked. Trigger again with empty configuration to recover.

Use the Section 9.1 query to compare last_publish immediately before and after the failure. Do this before starting recovery. During the failed run the existing report should retain INR 15,800 and the earlier timestamp. Recovery should advance the timestamp with the same totals. If failure changed the report, check that Power BI is connected to published_city_sales and that no second job is running.

## 10. Prove full automation

### 10.1 Enable exactly one schedule

Check the manual run duration first. If it took 15 minutes or more, use a 30-minute interval or longer (replace */15 with */30 for half-hourly runs).

1. Wait for the manual run to finish. In the Airflow UI pause retail_airflow_pipeline while editing. In a separate VM SSH terminal run the following.

~~~bash
source ~/fast-airflow/lab-env.sh
nano "$AIRFLOW_HOME/dags/retail_airflow_pipeline.py"
~~~

2. In the existing DAG constructor replace the line containing schedule=None with this one line. Keep the existing start_date and indentation.

~~~python
    schedule="*/15 * * * *", catchup=False, max_active_runs=1,
~~~

3. Save and exit. Verify the file and imports.

~~~bash
python -m py_compile "$AIRFLOW_HOME/dags/retail_airflow_pipeline.py"
airflow dags list-import-errors
~~~

4. Wait for DAG discovery. Confirm all six tasks are still visible. Unpause and verify Next Run in the UI. The UTC schedule runs at minutes 00, 15, 30 and 45. Leave airflow standalone, the VM and the UI tunnel running. The dbt token must remain valid. Set a reminder to pause the DAG after two cycles. If a run starts immediately, let it finish before editing SQL.

For slower runs, allow at least twice the measured run time between starts and enough time for both tests. Allow time for the next run, compute startup, execution and the next page refresh. One active run limits overlapping writes. It does not prevent a queue when processing is slower than the schedule.

### 10.2 Change only Azure SQL

After the last manual run, note the time, report total and last_publish. Make sure no run is active. Run this block once in retail_source before the next scheduled extraction. Leave Power BI on its active report page. Do not click Trigger, Run all, dbt build or Power BI Refresh during either automated test.

~~~sql
IF EXISTS (SELECT 1 FROM dbo.BranchRaw WHERE source_record_no=102 OR order_id='1002')
    THROW 50002, 'Test row already present. Check the last run before retrying.', 1;
INSERT INTO dbo.BranchRaw (source_record_no,order_id,customer_id,amount,status)
VALUES (102,'1002','4','700.00','COMPLETED');
SELECT * FROM dbo.BranchRaw WHERE source_record_no=102;
~~~

Watch the scheduled run and the next automatic page refresh. Customer 4 is in Pune. Pune should increase from INR 2,160 to INR 2,860 and the total should reach INR 16,500. Record the scheduled run ID and publication time. Wait until this result is visible before the update-only test.

~~~sql
UPDATE dbo.BranchRaw SET amount='900.00'
WHERE source_record_no=102 AND order_id='1002' AND amount='700.00';
SELECT @@ROWCOUNT AS updated_rows;
~~~

Expect one updated row. On the next scheduled run Pune becomes INR 3,060. The report total increases by INR 200 while the order count stays at 95. This proves the full reload picks up edits even when the source row count stays constant.

| Checkpoint | Raw | Silver | Rejected | Completed | Revenue INR |
|---|---:|---:|---:|---:|---:|
| Baseline | 100 | 94 | 6 | 92 | 12,500 |
| Manual insert and status change | 101 | 95 | 6 | 94 | 15,800 |
| Replay without changes | 101 | 95 | 6 | 94 | 15,800 |
| Scheduled insert | 102 | 96 | 6 | 95 | 16,500 |
| Scheduled amount change | 102 | 96 | 6 | 95 | 16,700 |

### 10.3 Verify and troubleshoot

Accept the automation test only when both scheduled runs show six passing dbt tests, a new GOLD_PUBLISHED log and the expected five-city report with a later publication timestamp, without any manual refresh. Save the two scheduled run IDs, source rows and screenshots of the updated cards. The guide uses periodic full loads. A change just after extraction waits for the next cycle. Repeated runs with unchanged inputs still update publication time.

- If no run appears, check trigger activation or DAG pause status, UTC times and end time. For Airflow also check the VM and scheduler.
- If copies fail, compare source counts, CSV headers and file timestamps with the current run. Check SQL firewall rules, identity grants and storage access. Avoid editing the source during extraction.
- If Silver succeeds but Gold stays old, inspect dbt tests and the publication notebook. A stale report is expected after a failed check. Correct the source or permissions, then wait for the next run.
- If the SQL query in 9.1 has changed but the report has not, check the active page, DirectQuery mode, page refresh, filters, credentials and warehouse state. Verify you selected the published table in the correct schema.

## 11. Stop the demonstration

Pause retail_airflow_pipeline. Change the cron argument back to schedule=None, save and verify the DAG reloads. Wait for running tasks to finish. Keep standalone and the tunnel running until the optional reset is complete.

Keep the source rows to review results. To repeat the full baseline exercise, first stop scheduling and verify the two test keys belong only to this exercise. Run the following optional reset only in your dedicated training database. It affects the two test inserts and the original pending order.

~~~sql
SET XACT_ABORT ON;
BEGIN TRANSACTION;
DELETE FROM dbo.BranchRaw
WHERE (source_record_no=101 AND order_id='1001' AND customer_id='1' AND amount='2500.00' AND status='COMPLETED')
   OR (source_record_no=102 AND order_id='1002' AND customer_id='4' AND amount IN ('700.00','900.00') AND status='COMPLETED');
UPDATE dbo.BranchRaw SET status='PENDING'
WHERE source_record_no=2 AND order_id='302' AND customer_id='2' AND amount='800.00' AND status='COMPLETED';
COMMIT TRANSACTION;
~~~

If resetting, run the pipeline manually once before stopping its services and verify the original totals. Otherwise skip the reset and continue cleanup.

Turn off Page refresh, save and close Power BI Desktop, then stop the warehouse and idle compute. Stop standalone with Ctrl+C and close the tunnel. Keeping the schedule or page open may consume trial credits.

### Automation references

- [Power BI automatic page refresh](https://learn.microsoft.com/power-bi/create-reports/desktop-automatic-page-refresh)
- [Azure Databricks connector](https://learn.microsoft.com/azure/databricks/partners/bi/power-bi/desktop)
- [Airflow cron schedules](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/cron.html)

### Stop billing and remove this lab's resources

If you created a VM or workspace in rg-retail-base during this exercise, treat it separately. Deallocate the VM and stop compute. Delete only lab-owned base resources once you have exported your work and verified they have no other users or dependencies. Retain the original VM and workspace if you started with them.

1. Verify the Gold dashboard, save PBIX and any required results locally. Check that no DAG runs are active. Revoke the short-lived PAT(s) in Databricks Settings > Developer > Access tokens.
2. Databricks > SQL Warehouses > lab warehouse > Stop; if no longer needed Delete the warehouse. Compute > lab cluster > Terminate (do not terminate other unrelated jobs); check no active jobs. For serverless ensure runs complete/cancel any unwanted active run. Stop only after the final report refresh.
3. Azure Portal > Virtual machines > existing VM > Stop > confirm Stopped (deallocated), not simply guest OS shutdown. Do not delete the pre-existing VM/disks or workspace. Disk, public IP and storage may continue billing.
4. In Catalog Explorer, open demo-catalog > Details. If managed storage points into this lab account and you plan to keep the catalog or run another guide against it, retain its storage, credential, external location and connector. Never delete their group while another schema depends on them. Remove temporary job permissions and lab-only service principal grants once finished.

5. Close SQL Query editor and remove temporary SQL server firewall rules; Remove the VM egress IP rule when finished. If the new lab resources are no longer needed: first remove only your lab volumes and schema/tables and external location/credential in Catalog Explorer (ensure no other schema or files depend on them). For a catalog created solely for this lab, remove it only after exporting and deleting its child lab objects. Never delete an existing shared catalog. If retaining results for review, stop compute and keep resources until ready to delete.
6. Azure Portal > Resource groups > **rg-modern-data-airflow** > Overview: confirm it contains ONLY the lab-created SQL server/database, storage account, and connector, NOT the existing VM, workspace or their managed resource groups. If all are disposable and backup/exports are complete, click Delete resource group, type its exact name and confirm. Deleting an RG permanently removes its data. Alternatively delete individually only lab-created resources. Check Cost Management > Cost analysis and remaining credit later; usage reporting can lag.


### Release and connection checks, 24 December 2026

Use a supported LTS from the workspace selector, such as 18 LTS where available. The VM instructions use the dbt Core 1.x adapter workflow. Check the resolved versions with dbt --version and python -m pip check. Keep the Airflow and dbt environments separate.

- [Databricks Runtime support](https://learn.microsoft.com/azure/databricks/release-notes/runtime/)
- [Airflow installation constraints](https://airflow.apache.org/docs/apache-airflow/stable/installation/installing-from-pypi.html)
- [Databricks provider](https://pypi.org/project/apache-airflow-providers-databricks/)

### Infrastructure references

- [Ubuntu VM setup](https://learn.microsoft.com/azure/virtual-machines/linux/quick-create-portal)
- [Unity Catalog setup](https://learn.microsoft.com/azure/databricks/data-governance/unity-catalog/setup-uc)
- [Schema storage](https://learn.microsoft.com/azure/databricks/sql/language-manual/sql-ref-syntax-ddl-create-schema)

### Official current references

- [Azure SQL Query editor quickstart](https://learn.microsoft.com/azure/azure-sql/database/connect-query-portal)
- [Create external volumes](https://learn.microsoft.com/azure/databricks/volumes/utility-commands)

- [Databricks supported LTS runtimes](https://learn.microsoft.com/azure/databricks/runtime/), [ADLS creation](https://learn.microsoft.com/azure/storage/blobs/create-data-lake-storage-account), [Azure SQL free offer](https://learn.microsoft.com/azure/azure-sql/database/free-tier)
- [Airflow 3.4.1 quick start](https://airflow.apache.org/docs/apache-airflow/stable/start.html), [ODBC Driver 18](https://learn.microsoft.com/sql/connect/odbc/linux-mac/installing-the-microsoft-odbc-driver-for-sql-server), [ODBC managed identity](https://learn.microsoft.com/sql/connect/odbc/using-azure-active-directory), [Unity Catalog ADLS](https://learn.microsoft.com/azure/databricks/getting-started/starter-journey/access-your-data/cloud-object-storage/azure), [volumes](https://learn.microsoft.com/azure/databricks/volumes/utility-commands)
- [dbt Job task](https://learn.microsoft.com/azure/databricks/jobs/dbt), [Airflow Databricks operator](https://airflow.apache.org/docs/apache-airflow-providers-databricks/stable/_api/airflow/providers/databricks/operators/databricks/index.html), [Airflow Databricks connection](https://airflow.apache.org/docs/apache-airflow-providers-databricks/stable/connections/databricks.html), [dbt adapter releases](https://pypi.org/project/dbt-databricks/), [dbt Core releases](https://pypi.org/project/dbt-core/)
- [Power BI Desktop connector](https://learn.microsoft.com/azure/databricks/partners/bi/power-bi/desktop)
