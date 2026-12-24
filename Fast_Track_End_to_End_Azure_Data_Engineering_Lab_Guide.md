# Fast-track End-to-End Azure Data Engineering Lab

**One-day participant guide | Existing Azure VM and Databricks workspace | December 2026**

## Before the first run

This guide builds its own Azure SQL database, tables, sample data, storage account, container, directories, access connector, credential, external location, schema, volumes, compute, notebooks, jobs, dbt files and local Power BI report. Start here with an empty project. You need your own Azure login, access to the East US 2 Databricks workspace, and a Windows computer for Power BI Desktop. The setup below covers the case where either Azure resource is missing.

Create a factory, three linked services and three datasets. ADF copies each snapshot and invokes one Databricks job containing Silver, managed dbt and publication. The existing VM can stay deallocated throughout this route.

### First login and infrastructure

1. In Chrome open [Azure Portal](https://portal.azure.com). Open Subscriptions and record your own subscription and tenant. Search Virtual machines and Azure Databricks. If both resources exist, verify their region and skip both creation instructions. Avoid starting a second VM or workspace. Use your actual SSH username and private key. Never paste credentials into a notebook.
2. Skip VM creation. This pipeline runs dbt in Databricks.
3. **Only if the workspace is missing**, check your subscription type first. Azure Free Trial subscriptions cannot create a new Azure Databricks workspace. On that account stop at the ingestion exercise if you have no existing workspace. Keep the spending limit. For an already eligible subscription, select Azure Databricks > Create > your base resource group > unique workspace name > East US 2 > Premium with Unity Catalog > review networking defaults and cost > Review + create > Create > Launch Workspace. Keep the managed resource group separate from disposable lab storage.
4. In the Databricks account console open Workspaces and inspect the workspace's Metastore field. If blank and you are the Databricks account admin, open Catalog > Metastores. Select the East US 2 metastore or create one in that region if none exists. Enter a unique name, leave optional metastore storage blank and create. Under Workspaces assign this workspace, then reopen Catalog Explorer. Do not detach an existing metastore. Azure subscription ownership alone cannot grant missing Databricks account privileges. Without access to the metastore, stop before the governed storage steps.
5. Verify the account can create storage credentials, external locations, schemas, volumes and a warehouse. Create those objects only when their numbered sections are reached. No tables, profiles, SQL scripts or sample files need to be supplied separately. In Section 10 install Power BI Desktop before opening a new blank report.

### Keep this run separate

Replace the uppercase word SUFFIX everywhere with six lowercase letters or digits, for example k8r2x7. Substitute the same suffix everywhere. If a name is taken, record the replacement. Use the exact names below wherever a later screen shows a generic example. Use your own account's existing demo-catalog if available. If it is absent, Section 5 creates it. If it belongs to a disposable exercise, use a new catalog named demo-adf-catalog by replacing every occurrence of demo-catalog in this document's inputs, SQL, notebook cells, YAML and Power BI navigation before running. This avoids depending on storage scheduled for removal.

| Object | Name for this run |
|---|---|
| SQL logical server | sql-adf-SUFFIX |
| Database on this new server | retail_source |
| ADLS Gen2 account | stretailadfSUFFIX |
| Access Connector | ac-adf-SUFFIX |
| Spark compute if using classic | retail-adf-single |
| Warehouse | retail-adf-sql |
| Workspace project directory | Users > your folder > fast_retail_dbt |
| Power BI file | retail_adf.pbix |
| Data factory | adf-fast-SUFFIX |

## 1. Business scenario and architecture

Our retailer wants trustworthy sales reports from a transactional database. This standalone practical replaces running all the individual modules today; it does not depend on their intermediate files. Follow the steps in order; create resources only once.

~~~text
Azure SQL retail_source (BranchRaw + Customers)
  -> ADF full extract -> ADLS Bronze (two CSV files)
  -> Databricks PySpark -> Silver Delta + Silver Parquet + quarantine
  -> dbt build -> mart_city_sales (candidate) + six tests
  -> validation notebook -> Gold Parquet -> published_city_sales (Delta)
  -> Databricks SQL warehouse -> Power BI Desktop DirectQuery
~~~

Run the workflow manually first. Verify a new transaction and an update. Next enable a 15-minute schedule and a five-minute active report refresh. Finally change only Azure SQL and observe the report. The SQL warehouse executes dbt queries. ADF starts a Databricks job with a managed dbt task. This avoids a manual SSH handoff.

The first run uses 100 orders and 19 customers. Those numbers are baseline observations. Every run rereads both tables and replaces the dedicated snapshots. An update replaces the old amount or status, and replaying a batch adds no duplicate sales. This small batch lab has no CDC or immediate insert trigger. Keep one writer, avoid edits while copying, and leave the SQL firewall and service identities in place until scheduling stops. The two source queries are separate snapshots. A transaction committed during extraction may need the following cycle.

Only completed, valid, deduplicated orders with a customer match contribute to revenue. Pending and cancelled orders stay in Silver. Rejected rows go to quarantine. For duplicate business order IDs the lowest valid source_record_no wins. Use UPDATE to revise a transaction. This exercise requires nonempty inputs and at least one valid completed order. Empty results stop publication so the last successful report stays visible.

### Resources, versions and time budget

Allow roughly 3–4 hours if access and quota are ready; provisioning and troubleshooting can take longer. Use your own account; start with the new lab resources below.

| Resource | What to create or reuse |
|---|---|
| Ubuntu VM | Keep deallocated. This route runs dbt in the Databricks job. |
| Databricks workspace | Existing, Unity Catalog enabled; catalog demo-catalog. |
| Compute | Start only when needed: available serverless or small single-node classic UC compute, current supported LTS and auto-termination. No separate PySpark installation. |
| Azure SQL | One logical server and database retail_source, free offer if eligible. |
| Storage | Standard StorageV2, HNS enabled; one private container medallion. |
| ADF | V2 factory, managed identity, built-in Azure IR; Azure SQL connector 2.0. |
| Access Connector | Create one system-assigned managed identity connector in East US 2; no storage key. |
| Unity Catalog | One external location, three external volumes, dedicated schema. |
| SQL warehouse | Create one 2X-Small Pro/Serverless after Silver; 1 cluster, shortest auto-stop; stop after Power BI. |
| dbt | Managed Databricks dbt task with a Pro or Serverless SQL warehouse. |
| Power BI | Current Power BI Desktop on Windows, official Azure Databricks connector. |

Trial credit and compute availability vary. Keep paid continuation and anonymous access disabled. Enable the schedule only during the supervised test in Section 10.

| Setting | Example (replace only actual values consistently) |
|---|---|
| Catalog | demo-catalog (hyphen is intentional) |
| Schema | fasttrack_participant01 |
| Participant / batch | participant01 / fast01 |
| Resource group | rg-modern-data-adf (new, East US 2) |
| Storage/SQL server/ADF/connector | unique names; record after creation |
| Container | medallion |
| External location | fast_loc_participant01 |
| External volumes | bronze, silver, gold |
| Pipeline and job | pl_fast_retail and fast_retail_job. Notebooks fast_retail_transform and fast_retail_publish_gold. |
| dbt candidate and Power BI source | mart_city_sales and published_city_sales respectively |

Participants using a different ID must change schema, storage folder, dbt YAML and notebook paths together. Do not reuse another person's folder. Dedicated schema is an exercise boundary; your personal subscription and your own scoped grants isolate the training data.

### Start here - your own Azure Free Trial account (East US 2)

Continue after checking the Databricks workspace in East US 2. Everything else is created in this guide, including SQL objects, the lake folders, identity assignments, workflow, notebooks, dbt project files and dashboard. No shared accounts or previously completed modules. You operate your own account; Azure RBAC and Unity Catalog permissions are technical requirements, not a separate approval process.

1. Open Chrome > https://portal.azure.com > Subscriptions > your subscription > Overview. Verify state Active, type Free Trial or other actual offer, and remaining credit via Cost Management + Billing. Keep the spending limit enabled. Under Access control (IAM) > Check access > View my access, verify you can create resources and assign roles (Owner, or equivalent role assignment rights). In Azure Portal > Quotas > Compute > East US 2 check total regional and VM-family vCPU quota; no quota increase or account upgrade is assumed.
2. Select Azure Databricks > your existing workspace > Overview > Launch Workspace; confirm it opens in East US 2, Catalog Explorer opens, you can create a notebook and use Unity Catalog, and your account has the workspace/metastore privileges needed below. **Microsoft documents that creating a new Azure Databricks workspace requires a subscription that is not an Azure Free Trial subscription.** A Databricks 14-day Premium DBU trial is a different offer and VM, storage and networking charges can still apply. If the existing workspace or compute cannot run on your account, the fully connected lab is blocked; complete SQL/ADLS/ingestion independently instead. Do not upgrade to pay-as-you-go, remove spending limit or create another workspace just to make this exercise work. Databricks Free Edition is not a drop-in Azure workspace replacement for ADLS external locations/ADF.
3. Search Resource groups > + Create. Choose your own subscription, name **rg-modern-data-adf**, Region **East US 2** (Azure CLI identifier eastus2). Review + create > Create. Keep the existing VM/workspace in their original resource groups. Put only newly created resources in this separate lab group. Select East US 2 for SQL server, storage, connector and factory (where applicable); if a free SQL offer is already pinned to another region, don't create a paid database by accident. Check availability and pause if the required region is unavailable.
4. Cost Management > Budgets > Add: optional small lab budget (e.g., equivalent of US$5 in the account billing currency), alerts at 50%, 80%, 100%, your email. A budget is a notification, NOT a hard stop. Keep the free-trial spending limit; inspect Cost analysis by resource and region. Cost data may be delayed. The portal's actual pricing estimate is authoritative for your chosen SKU.

| Resource | Low-cost classroom choice |
|---|---|
| VM | Leave deallocated for the entire ADF lab. |
| SQL Database | Free General Purpose serverless offer, when available: 100,000 vCore-seconds + 32 GB data + 32 GB backup per month; choose auto-pause at free limit, not paid continuation. If unavailable, compare Basic 5 DTU with smallest suitable serverless paid tier in portal; no paid selection is required or assumed. |
| ADLS Gen2 | Standard StorageV2, HNS, LRS, Hot tier, private container, HTTPS, no SFTP, NFS, premium tier, extra replication, private endpoint or extra file-event infrastructure. |
| Data Factory (ADF only) | V2, built-in Azure IR, no managed VNet/SHIR, no Mapping Data Flow cluster or recurring trigger. Pay-per-use activities/copy only. |
| Databricks notebook | On-demand serverless if available on existing workspace, otherwise one small single-node classic Unity Catalog compute, supported LTS, dedicated to your user, auto-termination 10-15 min (or smallest allowed). No multi-node cluster for 100 rows. |
| SQL warehouse | Create one 2X-Small Pro/Serverless after Silver; 1 cluster, shortest auto-stop; stop after Power BI. |
| Power BI | Desktop on Windows with DirectQuery and active page refresh. |

At the start, Azure Portal > Virtual machines > existing VM > Stop > confirm Stopped (deallocated); leave it deallocated throughout this guide. Do not leave browser query tools connected unnecessarily: SQL serverless auto-pause can be prevented by active connections. Avoid duplicate Debug/Trigger runs. Deliberate quality checks stay intact; all cloud charges depend on subscription, compute availability, run duration and region.

References: [Azure Databricks free trial requirements](https://learn.microsoft.com/azure/databricks/getting-started/free-trial), [Azure SQL free tier](https://learn.microsoft.com/azure/azure-sql/database/free-tier), [SQL warehouse sizing and auto-stop](https://learn.microsoft.com/azure/databricks/compute/sql-warehouse/create-sql-warehouse).



## 2. Create Azure SQL Database (15–25 min)

### Step 2.1 - Provision the database and logical server

Open Google Chrome and sign in at [Azure Portal](https://portal.azure.com) with your own Azure account. Use the **Directory + subscriptions** filter at the top to select your training tenant and subscription. Use the new lab resource group created in Start here, in East US 2. A resource group groups related resources for management and cleanup; it is not a database.

1. Search **SQL databases** in the top search bar. Select the service, not SQL virtual machines or SQL managed instances. Click **+ Create** (Single database). On Basics, subscription and resource group must be your own subscription and new lab resource group; Database name: `retail_source`.
2. Next to **Server**, select **Create new**. Set Server name to a globally unique value such as `sql-adf-SUFFIX` (replace the placeholder), Location to the East US 2. This is a *logical server* providing a network endpoint and authentication boundary; no separate VM to install. Choose Microsoft Entra authentication (recommended) and select Set admin > select your own Entra user > Select. For an optional SQL authentication fallback, configure both SQL and Entra authentication and record the chosen SQL admin username/password securely. An Entra administrator is still needed to create the managed identity database user later. Do not place credentials in notebooks or screenshots. Click OK.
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

Expected: current_database = retail_source, dbo exists, and no BranchRaw/Customers yet for a new database. A **schema** is a namespace inside a database; `dbo` is the built-in schema in SQL Server. We deliberately use `dbo.BranchRaw` and `dbo.Customers` consistently in SQL, ADF and downstream notebooks. There is no need to create dbo. To understand creating a custom schema, the command would be `CREATE SCHEMA retail AUTHORIZATION dbo;` (optional illustration; do not use retail for this pipeline). A table is placed inside its schema using CREATE TABLE schema.table. If the existing two tables are present, run the count queries in the next section instead of repeating CREATE TABLE/INSERT. If only one exists or contents are unexpected, inspect and resolve the interrupted lab run before continuing. Do not drop unrelated objects.

**Checkpoint:** SQL database name, exact server FQDN and successful query against retail_source are recorded. Continue with the source data below in this same Query editor window.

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

Open Azure Portal in a new Chrome tab; keep the SQL Query editor tab available.

1. Search **Storage accounts** > select the service > **+ Create**. Basics: subscription and resource group from Section 2; Storage account name: unique lowercase letters/digits, 3-24 characters (example `stretailadfSUFFIX`); Region: East US 2; Performance: Standard; Redundancy: Locally-redundant storage (LRS); Access tier Hot for this synthetic lab.
2. On **Advanced**, find Data Lake Storage Gen2 and tick **Enable hierarchical namespace**. This is what makes this account ADLS Gen2 and permits real directories. Keep secure transfer required; disallow anonymous blob access. On Networking choose public endpoint enabled from all networks for this synthetic lab (authentication is required; the container remains private). Do not enable anonymous access or create private endpoints. If selected networks/private endpoint policies apply, coordinate network access for ADF Azure integration runtime and Databricks before continuing.
3. Click Review + create > confirm configuration/cost and click Create. Wait for deployment complete > Go to resource. Overview/Configuration should show StorageV2 and hierarchical namespace enabled. If not, do not attempt to convert existing production storage. Under Settings > Endpoints copy the Data Lake/DFS URL, `https://YOUR_STORAGE_ACCOUNT.dfs.core.windows.net`. Record the actual storage account name (not connection string, storage key or resource ID).

### Step 3.2 - Create a private container and directories

1. From the storage account menu select **Data storage > Containers > + Container**. Name: `medallion`. Anonymous access level: Private (no anonymous access). Create. If retrying this lab and the container already exists, open it rather than creating a duplicate.
2. To create directories with your own Entra user: storage account or dedicated container > **Access control (IAM)** > Check access/My access. You need Storage Blob Data Contributor. If missing, as the Owner of your own subscription, open **Add > Add role assignment**, choose Storage Blob Data Contributor (not Storage Account Contributor), Next > User, group, or service principal > Select members > choose your own user > Select > Review + assign. Allow a few minutes. On a shared account use the authorized individual scope/ACL, not another participant's files.
3. Data storage > Containers > medallion. If the banner offers an authentication method, switch to **Microsoft Entra user account**. Use **Add directory** (or + Directory), name `participant01`, click Create. Open that directory by clicking its name.
4. Inside it create `bronze`, `silver`, and `gold` separately using Add directory. Open bronze and create `fast01`. Use the breadcrumb to return to the participant folder when necessary. Directory names are case-sensitive: lowercase exactly as shown.
5. Verify the browser shows this hierarchy. At this point all three layers are empty. ADF will write the raw CSVs, so don't upload them manually.

~~~text
Storage account
  medallion (private container)
    participant01/
      bronze/fast01/
      silver/
      gold/
~~~

**Checkpoint:** Medallion is visible, HNS is on, and all four directory levels are present. If creating folders gives AuthorizationPermissionMismatch, confirm data-plane RBAC, authentication selected and role propagation. If a firewall error appears, check network settings; don't expose the container. Record both the container name and the participant path. Later we will grant the service identities permission independently; your own access does not allow ADF or Databricks to read/write automatically.

## 4. Create Azure Data Factory and source copy (20–30 min)

### Step 4.1 - Create the factory and find its identity

1. In Azure Portal search **Data factories** > + Create. Basics: subscription/resource group as above, region East US 2, globally unique name `adf-fast-SUFFIX`, version V2 if shown. Under Git configuration choose Configure Git later (no repository needed). Leave managed VNet/private endpoints off for this simple public-endpoint demo. Review + create > Create > wait > Go to resource.
2. On ADF Overview check name and region. Open Settings > **Identity** (may be Managed identities). System assigned should be On; ADF normally creates it automatically. Record the display name (normally the factory's exact name) and Object/principal ID. If a switch is offered but off, turn it On > Save > Confirm. This identity is the factory's service account; it is not the person signed into the portal.
3. To give it storage access, return to your storage account > Containers > medallion > Access control (IAM) (or IAM at the dedicated storage account). Click **+ Add > Add role assignment**. Search/select **Storage Blob Data Contributor** > Next > Assign access to: Managed identity > Select members. Select the correct subscription > Managed identity type Data Factory > select the exact factory created above > Select > Review + assign > Review + assign again if prompted. In Role assignments search for the factory name and verify the role. Wait for propagation. ADF may now write the CSVs to the private container; no account key needed.
4. SQL access is different: SQL Server Networking must permit the integration runtime and SQL has its own database permissions. In your SQL logical server > Security > Networking, if you use public endpoint + AutoResolve Azure IR, enable **Allow Azure services and resources to access this server** and Save for this synthetic lab; disable it after the final ADF pipeline run. This is a broad Azure network permission, not unrestricted internet access; SQL authentication is still required. No private endpoint or extra integration runtime is required; if an account policy forbids this network setting, the connected copy cannot run on this route. A workstation-IP rule alone is not enough for Azure IR.

### Step 4.2 - Grant ADF read-only access inside retail_source

Return to **SQL databases > retail_source > Query editor**, sign in as Entra admin. Paste this block, replacing both bracketed names in all three lines with the actual factory identity display name (keep brackets). Execute ONCE.

~~~sql
CREATE USER [adf-fast-actual-name] FROM EXTERNAL PROVIDER;
GRANT SELECT ON dbo.BranchRaw TO [adf-fast-actual-name];
GRANT SELECT ON dbo.Customers TO [adf-fast-actual-name];
~~~

CREATE USER maps the Entra managed identity to a contained database principal; GRANT SELECT allows reads only on the two tables. If it already exists, skip CREATE USER and run the GRANT statements. Confirm the principal:

~~~sql
SELECT name, type_desc FROM sys.database_principals WHERE name = 'adf-fast-actual-name';
SELECT dp.name AS principal_name, p.permission_name, OBJECT_NAME(p.major_id) AS object_name
FROM sys.database_permissions p JOIN sys.database_principals dp
ON p.grantee_principal_id = dp.principal_id
WHERE dp.name = 'adf-fast-actual-name';
~~~

Replace the literal name in both queries with the same factory display name you just used in CREATE USER. Expect SELECT grants for BranchRaw and Customers. If lookup fails, confirm your own Entra admin is configured on the logical server and the managed identity name is exact. If using the SQL authentication fallback, create a dedicated contained SQL user with SELECT only, store its password in the linked service, never use admin credentials.

**Fallback only if system-assigned identity cannot authenticate to Azure SQL:** If SQL authentication was not enabled during server creation, SQL server > Microsoft Entra ID > ensure Entra-only authentication is off for your personal lab (keep your Entra admin), then SQL server > Reset administrator password if needed. In retail_source Query editor as Entra administrator, create a separate contained read-only user. Replace the password placeholder with your own unique strong password privately; do not reuse the sample literal or put it in training files.

~~~sql
CREATE USER [retail_copy_reader] WITH PASSWORD = '<YOUR_UNIQUE_STRONG_PASSWORD>';
GRANT SELECT ON dbo.BranchRaw TO [retail_copy_reader];
GRANT SELECT ON dbo.Customers TO [retail_copy_reader];
~~~

In the Azure SQL linked service select SQL authentication, enter retail_copy_reader and its password. This uses only the two SELECT grants and no admin password. Keep the same firewall and encrypted connection. Use one authentication route, not both. Remove the user when the lab ends if you keep the database.

### Step 4.3 - Open ADF Studio and create the TWO connections

Azure Portal > Data factories > your factory > Overview > **Launch Studio**. Studio opens in a new Chrome tab (or open [ADF Studio](https://adf.azure.com) and choose your factory). In left rail:
- **Author** (pencil): build datasets and pipelines.
- **Monitor**: execution history and activity errors.
- **Manage** (toolbox/gear): connections, integration runtimes and triggers.
- Under Manage > Integration runtimes, verify `AutoResolveIntegrationRuntime`. This built-in Azure IR moves data between cloud services; no VM install is needed.

**Connection 1: Azure SQL Database (source)**

1. Manage > Linked services > + New. Search **Azure SQL Database** (not SQL Server or managed instance) > Continue.
2. Name `ls_fast_sql`. Select AutoResolveIntegrationRuntime; connector version 2.0 / Recommended if version is shown. Select From Azure subscription, subscription, actual SQL logical server, then database `retail_source` (or enter FQDN and database manually if allowed).
3. Authentication type = **System-assigned managed identity**; encryption required/mandatory, certificate verification enabled (Trust server certificate = False). Click **Test connection**. Expect success; then Create. Failure 18456/login/token-identified principal: check the SQL grants from Step 4.2; timeout: check networking and pause/resume; wrong database: check retail_source. A successful test proves connection, not necessarily table access.
4. If you configured a dedicated SQL read-only user, select the corresponding authentication option instead; never paste credentials in a query.

**Connection 2: ADLS Gen2 (destination)**

1. Manage > Linked services > + New > search Azure Data Lake Storage Gen2 > Continue.
2. Name `ls_fast_adls`; Connect via AutoResolveIntegrationRuntime; Authentication type System-assigned managed identity. Choose From Azure subscription, then subscription and your actual storage account; if manual URL requested, use `https://YOUR_STORAGE_ACCOUNT.dfs.core.windows.net`, not the blob endpoint or abfss path.
3. Click Test connection > expect successful > Create. If required select a container/file path for testing, use medallion. On failure verify Step 4.1 role, access scope, correct account name, firewall; wait, then test again.
4. Manage > Linked services should list BOTH ls_fast_sql and ls_fast_adls. In ADF live mode changes need Publish all before a triggered production run. Debug can use unpublished changes.

**What we just did:** SQL is the source and ADLS is the sink. Linked services define endpoints + authentication; datasets specify table, file format and path; the Copy activity connects the datasets and executes data transfer. ADF is not a database or storage system.

### Step 4.4 - Create SQL source datasets

1. Author > Factory Resources > + > Dataset > search Azure SQL Database > Continue. Name `ds_fast_branch`; linked service `ls_fast_sql`; Table name `dbo.BranchRaw` (schema dbo, table BranchRaw). If Import schema is offered, choose From connection/store > OK. Click Preview data in Connection if available; expect order rows with raw text values. If table dropdown won't list tables, use Enter manually with schema/table and verify SELECT permission.
2. Repeat + Dataset with Azure SQL Database; name `ds_fast_customers`, linked service ls_fast_sql, schema dbo, table Customers. Preview data; expect customer_id and city. Do not create a new linked service for each table.
3. Create destination dataset: Author > + > Dataset > Azure Data Lake Storage Gen2 > DelimitedText > Continue. Name `ds_fast_csv`; linked service ls_fast_adls. File system = medallion; Directory = participant01/bronze/fast01; file = branch_numbered.csv temporarily; First row as header = checked. Import schema = None (this single dataset serves two differently shaped files). OK.
4. In ds_fast_csv editor > Parameters > + New: Name `p_file`, Type String, optional default branch_numbered.csv. In Connection click filename field > Add dynamic content > enter the following expression (not quotes) > OK.

~~~text
@dataset().p_file
~~~

5. Verify File system medallion, directory participant01/bronze/fast01, filename dynamic expression, column delimiter comma, encoding UTF-8, quote double quote, first row as header checked. Leave escape/null defaults (empty field for null); do not import a fixed schema in this shared sink. In the pipeline each activity supplies a different literal filename. This prevents both copies from overwriting the same file.

### Step 4.5 - Build the pipeline and Copy activities

The final sequence is source_totals -> copy_branch -> copy_customers -> check_copy_counts -> run_retail_job. Add the Job activity in Section 8. For the initial Debug run stop at check_copy_counts. In pipeline Properties set Concurrency to 1 so two runs cannot overwrite the same CSVs simultaneously.

1. Author > + > Pipeline. In Properties name `pl_fast_retail`. Activities pane > Move & transform > drag **Copy data** into blank canvas. Select activity; General tab Name `copy_branch`.
2. Source tab > Source dataset `ds_fast_branch` > Use query: Query. Paste this exact SELECT in the query box. Click Preview data if offered.

~~~sql
SELECT CAST(source_record_no AS varchar(10)) AS source_record_no,
       order_id, customer_id, amount, status
FROM dbo.BranchRaw ORDER BY source_record_no;
~~~

3. Sink tab > Sink dataset = ds_fast_csv. Dataset properties > p_file = `branch_numbered.csv` (literal, not dynamic expression). Under Mapping leave auto-map by column name with no fixed sink schema; if you use Import schemas, verify ONLY the five query columns with correct names/order, never numeric casts on the raw amount. No staging/delete source. Settings default; leave fault tolerance/skip incompatible rows off.
4. Drag a second Copy data activity onto canvas. General Name `copy_customers`. Select copy_branch, drag its green **On success** connector to copy_customers; the line arrow means customers runs only if orders succeeds. Source tab select ds_fast_customers > Use query and paste:

~~~sql
SELECT CAST(customer_id AS varchar(10)) AS customer_id, city
FROM dbo.Customers ORDER BY customer_id;
~~~

5. Sink tab select same ds_fast_csv; p_file = `customers.csv`. Auto-map only customer_id and city. Verify the two activities target distinct filenames.
#### Check each run against Azure SQL

Drag a Lookup activity onto the canvas. Name it source_totals. On Settings choose ds_fast_branch, enable First row only, select Query and paste the following SQL. Place it before copy_branch and connect its green Success arrow to copy_branch. The SQL identity already has SELECT on both tables.

~~~sql
SELECT (SELECT COUNT(*) FROM dbo.BranchRaw) AS orders_n,
       (SELECT COUNT(*) FROM dbo.Customers) AS customers_n;
~~~

Add an If Condition called check_copy_counts after copy_customers using its green Success connector. Under Activities > Expression > Add dynamic content paste the whole expression.

~~~text
@and(and(greater(int(activity('source_totals').output.firstRow.orders_n),0),greater(int(activity('source_totals').output.firstRow.customers_n),0)),and(and(equals(activity('copy_branch').output.rowsRead,int(activity('source_totals').output.firstRow.orders_n)),equals(activity('copy_branch').output.rowsRead,activity('copy_branch').output.rowsCopied)),and(equals(activity('copy_customers').output.rowsRead,int(activity('source_totals').output.firstRow.customers_n)),equals(activity('copy_customers').output.rowsRead,activity('copy_customers').output.rowsCopied))))
~~~

In True add a one-second Wait named counts_ok. In False add Fail named unexpected_counts, code ROW_COUNT, message Source and copy counts differ. Return to the pipeline root. A mismatch stops downstream processing. In Monitor inspect the Lookup firstRow and both Copy outputs. If a concurrent insert changed counts, retry after writes finish. The next scheduled full snapshot also picks up the change.

6. Select **Validate** at pipeline toolbar; fix any reported invalid datasets/expressions. Click **Debug** (executes a real copy, consumes usage). Output pane appears; wait for Lookup, both copies and the condition green/Succeeded. Click each activity Output (glasses/details icon): check rowsRead and rowsCopied = 100 and 19 respectively; error count zero. If Debug fails, click Error and fix the specific issue before retrying. Select **Publish all** > review changes > Publish. Leave the schedule off until Section 10.
7. In Azure Portal go to storage account > Containers > medallion > participant01 > bronze > fast01. Refresh. Both branch_numbered.csv and customers.csv should appear with nonzero sizes. Click each blob > Download/Open as text if needed; first lines should be:
   - branch_numbered.csv: source_record_no,order_id,customer_id,amount,status
   - customers.csv: customer_id,city
   ADF created these files from real SQL queries, not local manual uploads. Do not correct the malformed records. No need for another debug run if files and counts are correct.
8. Publish all also persists linked services/datasets. Use Monitor > Pipeline runs for published executions (Debug runs may appear separately); later we attach the Databricks Job to this exact pipeline.

**Checkpoint:** both tests passed, two green Copy activities, 100 orders and 19 customers copied, two real CSVs in Bronze. Stop here if anything differs. ADF will not clean business data; Spark does that next.

## 5. Connect ADLS to Unity Catalog: one external location, three external volumes (20–30 min)

### Step 5.1 - Connect a separate Azure identity to ADLS

ADF's identity writes the raw files; Databricks must use a separate Access Connector identity to read and publish. You will not copy storage keys into Spark configuration.

1. In Azure Portal search **Access Connector for Azure Databricks** > Create. Select your own subscription, resource group, East US 2, unique name `ac-adf-SUFFIX`. Managed Identity tab > System-assigned On > Review + create > Create. Wait > Go to resource.
2. In connector Overview or Properties click the copy icon beside **Resource ID**. It starts `/subscriptions/...` and ends `/providers/Microsoft.Databricks/accessConnectors/<name>`. Do not copy the shorter object/principal ID here. Save the full ID in your non-secret configuration notes.
3. Open storage account > medallion container > Access control (IAM) > + Add role assignment > Storage Blob Data Contributor > Next > Managed identity > Select members > select subscription > resource type Access Connector for Azure Databricks > exact connector > Select > Review + assign. Confirm role assignment. This identity needs read/write for all three lab folders; restrict the scope to your new lab storage. Wait for propagation. Also verify network access from Databricks to this storage.

### Step 5.2 - Launch Databricks and register storage credential

1. Azure Portal search Azure Databricks > select the existing workspace > Overview > **Launch Workspace**. Sign in to the same tenant. Do not create another workspace.
2. In Databricks left sidebar click **Catalog** (Data icon). In Catalog Explorer click + > Create a credential; alternatively Connect > Credentials > Create. For credential type choose Azure Managed Identity / storage credential, name `fast_cred_participant01`; paste the complete Access Connector resource ID from Step 5.1. Leave read-only disabled because we also write Silver and Gold. Click Create. If the menu or permission is missing, sign in to your own workspace as its admin and check metastore privileges; if UC is unavailable the integrated route is blocked. No secret-key workaround.
3. Catalog > + > Create an external location (or Connect > External Locations > Create). Name `fast_loc_participant01`; Storage Type Azure Data Lake Storage; URL:

~~~text
abfss://medallion@YOUR_STORAGE_ACCOUNT.dfs.core.windows.net/participant01/
~~~

4. Select credential fast_cred_participant01; use read/write access. Under file events disable automatic file events for this batch exercise (otherwise extra Azure queue/Event Grid roles may be required). Click Test connection/Validate if offered; then Create. Requires CREATE EXTERNAL LOCATION on metastore and credential. Do not choose the whole storage account or overlap Databricks managed storage. A credential tells WHO can access storage; external location tells WHERE that identity may access.

### Step 5.3 - Create schema and three external volumes

1. Catalog Explorer > look for **demo-catalog**. If it already exists in your own workspace, open it and create the new schema below (we reuse only the catalog namespace, not existing data). If absent: in Azure Portal storage > medallion > participant01 create a new directory **managed_catalog** beside bronze, silver and gold. In Databricks Catalog Explorer > + > Create catalog > Standard catalog > Name demo-catalog; specify managed storage location `abfss://medallion@YOUR_STORAGE_ACCOUNT.dfs.core.windows.net/participant01/managed_catalog/` using the external location just created. Click Create. Your identity needs CREATE CATALOG and CREATE MANAGED STORAGE on that external location. This separate directory holds managed Delta tables; never choose bronze/silver/gold themselves. If you cannot create a catalog, check your workspace/metastore privileges. In the portal create a sibling directory managed_schema under medallion/participant01. In Catalog Explorer select demo-catalog > Create schema > name fasttrack_participant01. In the storage location field select this lab's external location and enter abfss://medallion@YOUR_STORAGE_ACCOUNT.dfs.core.windows.net/participant01/managed_schema/ with the actual account name. Click Create. This dedicated managed storage path requires CREATE MANAGED STORAGE on your external location and CREATE SCHEMA plus USE CATALOG on the catalog. Keep managed_schema separate from managed_catalog and all three volume paths. It starts empty; do not use data from older exercises.
2. Select the schema > **Create > Volume**. Name `bronze`, Type **External** (not Managed). External location fast_loc_participant01; edit path to subdirectory `bronze` so full URI ends /participant01/bronze/. Click Create.
3. Repeat exactly for `silver` -> /participant01/silver/ and `gold` -> /participant01/gold/. Each maps to a different directory. Do not place a volume on the external location root or underneath another volume. When you select each volume, verify Location/Details shows correct full ADLS path.
4. Catalog Explorer > demo-catalog > fasttrack_participant01 > Volumes > bronze > fast01. Look for exactly branch_numbered.csv and customers.csv. No file has been copied again: the volume reads the same ADLS directory that ingestion wrote. Silver and Gold are initially empty.
5. If the creator can't create volumes, your signed-in identity needs USE CATALOG, USE SCHEMA, CREATE VOLUME and CREATE EXTERNAL VOLUME on external location. Notebook executor needs parent USE, READ VOLUME on bronze, READ and WRITE VOLUME on silver/gold, and CREATE TABLE/MODIFY for lab tables; dbt needs SELECT/MODIFY/CREATE TABLE and warehouse access as applicable. In Catalog Explorer select object > Permissions > Grant, choose correct identity and exact privileges (admin only). Don't grant broad admin.

### Step 5.4 - Check the mapping

| Layer | ADLS subdirectory under participant01/ | Databricks path |
|---|---|---|
| Bronze | bronze/fast01/ | /Volumes/demo-catalog/fasttrack_participant01/bronze/fast01/ |
| Silver | silver/ | /Volumes/demo-catalog/fasttrack_participant01/silver/ |
| Gold | gold/ | /Volumes/demo-catalog/fasttrack_participant01/gold/ |

**Checkpoint:** three external volumes, two Bronze files visible. If ADLS has files but volume is empty, compare complete URI, container, participant and batch; verify connector's IAM role and parent USE/READ VOLUME privileges. Do not use legacy DBFS mounts. A manual upload fallback is not a connected external-volume pipeline.

## 6. Create the Silver transformation notebook (30–40 min)

### Create compute for the notebook (do this just before executing Spark)

In your existing Databricks workspace click **Compute** > Create compute if no suitable running compute exists. If notebook serverless is available and selectable, use it instead (no classic VM cluster to create); check cost/availability first. Otherwise choose the simple form, name **retail-adf-single**, select Single node (no workers), a currently supported LTS Runtime (prefer the most recent offered compatible LTS; 16.4/17.3/18 LTS if offered), Standard runtime (not ML/GPU), Dedicated access mode assigned to yourself (Unity Catalog-compatible) if available for this single-node configuration. Select smallest suitable x64 general-purpose node with quota, ideally 2-4 vCPUs and 8-16 GiB; check available list and DBU/VM cost. Set Auto terminate after 10-15 minutes or minimum selectable. Do not choose autoscaling or multiple workers for this dataset; do not choose an unavailable family or upgrade the account. Click Create compute, wait Running and attach notebook from top right. For a retry, restart the compute you created here. Do not create compute merely for catalog UI operations. For a Databricks Job choose this same eligible existing compute (if supported) or serverless; never keep an extra classic cluster running. Stop it after the Silver test if waiting a long time, then restart only for the subsequent job/Gold export; finally terminate it.


Workspace > your user folder > Create > Notebook, Python, name fast_retail_transform. Attach the small UC-compatible lab compute.  Run each cell below with Shift+Enter. All overwrites affect only this dedicated schema and fixed fast01 export paths. Do not run concurrent instances. No extra library installation.

### How to enter and execute notebook cells

Open Workspace > Users > your own folder > Create > Notebook; choose Python and the exact notebook name specified above. Use compute selector at top right: choose existing suitable Unity Catalog compute, Start/Connect if needed and wait running. Do not choose a SQL warehouse to run PySpark. Use + Code between cells, paste only code (not Markdown fences); name/number cells as desired. Run each cell with Shift+Enter or triangle Run cell and inspect output before continuing. Stop on an error or assertion. SQL inside spark.sql runs against Unity Catalog, not Azure SQL Database. To fix variables, rerun configuration and then downstream cells in order.

### Cell 1 - configuration

~~~python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from decimal import Decimal
import re

CATALOG = "demo-catalog"
SCHEMA = "fasttrack_participant01"
BATCH = "fast01"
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

### Cell 2 - ingest Bronze (extract/load already performed by ADF)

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

Use a managed dbt task in the same job as the notebooks. Step 3 creates the project directly in the workspace.

In Databricks > SQL Warehouses > Create SQL Warehouse (one new warehouse only). Name retail-adf-sql; choose 2X-Small or the smallest available (not the default X-Large), Pro or Serverless if available, min/max clusters 1, shortest selectable Auto Stop. Review the displayed cost > Create, wait Running. Copy Server hostname and HTTP path from Connection details. SQL Editor > New query > select this warehouse > run the verification SQL below. Use this same warehouse for dbt and Power BI. On a retry, restart the warehouse you created here.


Your user needs CAN USE on the warehouse, USE CATALOG/SCHEMA, SELECT and appropriate CREATE TABLE/MODIFY rights on the new lab schema. Continue with the following query:

~~~sql
SELECT COUNT(*) AS accepted FROM `demo-catalog`.fasttrack_participant01.silver_orders;
SELECT COUNT(*) AS completed FROM `demo-catalog`.fasttrack_participant01.silver_orders WHERE status = 'COMPLETED';
~~~

Expected 94 accepted and 92 completed. Warehouse Connection details > record Server hostname (without https://) and HTTP path for Power BI/CLI. Warehouse charges may apply; stop later.

### Step 2 - create a dbt project manually

Read all six file blocks. Create each file in Step 3 using the exact relative path shown. The tests reconcile each city with the current Silver data.

**fast_retail_dbt/dbt_project.yml**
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
    schema: fasttrack_participant01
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

### Step 3 - create the managed dbt project

1. Databricks > Workspace > Users > your folder > Create > Folder. Enter fast_retail_dbt. Open it and create two child folders named models and tests.
2. In the project root click Create > File. Name it dbt_project.yml. Paste the first YAML block exactly and save. In models repeat for sources.yml, stg_completed_orders.sql, mart_city_sales.sql and schema.yml. In tests create reconcile_gold.sql. Use plain files with the shown extensions. Verify there are six files in total.
3. Check the catalog and schema in sources.yml. The Job in Section 8 supplies warehouse credentials at runtime. Keep profiles.yml and access tokens out of the workspace project. Use your own identity as Run As for all three tasks so they can read each other's tables.

### Step 4 - create the publication notebook

Workspace > Users > your folder > Create > Notebook > Python. Name it fast_retail_publish_gold. Paste this single cell. Let the orchestrator run it only after dbt build succeeds. The job user needs SELECT on Silver and the candidate, CREATE TABLE and MODIFY on its reporting table, and READ VOLUME plus WRITE VOLUME on gold.

~~~python
from pyspark.sql import functions as F

ns = "`demo-catalog`.`fasttrack_participant01`"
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
path = "/Volumes/demo-catalog/fasttrack_participant01/gold/fast01/city_sales"
candidate.write.mode("overwrite").parquet(path)
verify(spark.read.parquet(path).select(*fields))
totals = candidate.agg(F.count("*"), F.sum("completed_orders"), F.sum("revenue_inr")).first()
report = f"{ns}.published_city_sales"
candidate.withColumn("published_at_utc", F.current_timestamp()).write.format("delta").mode("overwrite").saveAsTable(report)
print(f"GOLD_PUBLISHED cities={totals[0]} orders={totals[1]} revenue={totals[2]}")
~~~

The final Delta overwrite is the report publication point. If validation fails before that commit, the previous reporting table stays available. Gold Parquet and Delta are separate writes. A failed export can leave incomplete files, so Power BI reads the published Delta table. Check its timestamp if a task loses its connection after the commit.

## 8. Build one job and trigger the baseline manually

### Create the three Databricks tasks

1. In Jobs & Pipelines select Create > Job. Name it fast_retail_job. Set Run As to your workspace user, maximum concurrent runs 1 and no job schedule. Add a Notebook task named transform and browse to fast_retail_transform. Choose available serverless compute or your UC-compatible lab compute. Save the task.
2. Add task > dbt. Name it dbt_mart. Depends on transform, Run if All succeeded. Select Workspace and browse to the fast_retail_dbt folder containing dbt_project.yml. Select the retail-adf-sql Pro or Serverless warehouse. Set Warehouse catalog to demo-catalog and Warehouse schema to fasttrack_participant01. Use the job-generated warehouse profile. Select serverless CLI compute if available or a compatible single-node job compute for the dbt CLI. SQL executes on the warehouse.
3. In Environment and Libraries or Dependent libraries replace the default adapter requirement with dbt-databricks==1.13.2. Remove default commands and add just this command.

~~~text
dbt build
~~~

4. Add a Notebook task named publish_gold, select fast_retail_publish_gold and set Depends on dbt_mart with Run if All succeeded. Save and copy the numeric Job ID. The dependency graph must be transform -> dbt_mart -> publish_gold. Confirm the Run As user can read the project, use the warehouse and write to the schema and volumes.

### Connect the factory

1. In the job details check the workspace URL and Job ID. Keep the SQL firewall rule in place through the final scheduled run.
2. In Azure Portal > existing Azure Databricks workspace resource > Access control (IAM) > Add role assignment > Contributor > Managed identity > Data Factory > select your factory > Review + assign. In Databricks workspace Settings > Identity and access > Service principals > Manage > add service principal using the ADF identity's application/client ID (not object ID; find in Microsoft Entra ID > Enterprise applications by exact factory name), grant workspace access. Jobs & Pipelines > fast_retail_job > Permissions > add this principal > CAN MANAGE RUN. Your own account is the Job Run As identity and needs the training data privileges. Return to ADF Studio > Manage > Linked services > New > Azure Databricks > ls_fast_databricks_job, existing workspace/URL, Serverless option for Job activity, managed identity > Test connection > Create. If MI setup is not supported in your environment, generate a short-lived PAT in your own Databricks Settings > Developer > Access tokens; store only in linked service. Do not use admin SQL password or embed tokens in code.
3. In ADF Studio > Author open pl_fast_retail. Drag Azure Databricks Job onto the root canvas and name it run_retail_job. Connect only the green Success output of check_copy_counts to this Job. Remove any old Silver-only activity from this lab pipeline. Choose ls_fast_databricks_job and in Settings select fast_retail_job by ID. Keep retry at zero for the failure demonstration. Confirm pipeline concurrency is 1.
4. Validate > Publish all > Add trigger > Trigger now. Leave scheduling off. In Monitor > Pipeline runs click the latest run and inspect source_totals, both copies, the condition and run_retail_job. In Databricks > Jobs & Pipelines > fast_retail_job > Runs open the matching run. Expect SILVER_GATE_PASS, six passing dbt tests and GOLD_PUBLISHED. If dbt fails, inspect its task output, project directory, adapter, target schema and warehouse access. Do not manually publish the candidate.
5. Each time this guide requests a manual rerun, use Trigger now on the published pipeline once. If the managed dbt task or ADF Job connection is unavailable, the scheduled test cannot pass as written. Resolve that dependency before proceeding.

## 9. Build the live report and test the pipeline manually

### 9.1 Connect the validated table

1. In Databricks SQL Editor choose the same warehouse as dbt. Run this query and keep it for troubleshooting.

~~~sql
SELECT COUNT(*) AS cities, SUM(completed_orders) AS orders,
       SUM(revenue_inr) AS revenue_inr, MAX(published_at_utc) AS last_publish
FROM `demo-catalog`.fasttrack_participant01.published_city_sales;
~~~

2. Confirm five cities, 92 completed orders and INR 12,500. Record last_publish. If the table is missing, inspect the publication task and the dbt target schema. Verify your reporting identity has CAN USE on the warehouse, USE CATALOG, USE SCHEMA and SELECT on the table.
3. On Windows install Power BI Desktop from Microsoft Store. Open a blank report. If you already built an Import report, save it separately and start a fresh DirectQuery report. In Databricks SQL Warehouses > retail-adf-sql > Connection details copy Server hostname without https:// and the HTTP path.
4. Power BI Desktop > Home > Get data > More > Azure Databricks > Connect. Paste the two values, select **DirectQuery** and sign in with your Microsoft Entra account. In Navigator expand demo-catalog > fasttrack_participant01 > **published_city_sales**. Check only this table and select Load. Avoid the intermediate mart_city_sales and local CSV files.
5. In Model view select the table and confirm Storage mode is DirectQuery. In Report view add a clustered column chart with city on X and Sum of revenue_inr on Y. Add three Cards for Sum of revenue_inr, Sum of completed_orders and Distinct count of city. Format revenue as INR and display units as None. Add a table with city, completed_orders, revenue_inr and published_at_utc. Choose the timestamp itself instead of Date hierarchy. Clear filters and save as retail_adf.pbix.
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

Manually start the entire workflow once using ADF Studio > Author > pl_fast_retail > Add trigger > Trigger now. Monitor the copy, Silver, dbt and publication stages. Confirm the report reaches INR 15,800. Delhi gains INR 2,500 and Mumbai gains INR 800. Rerun the same workflow without changing SQL. The timestamp advances while orders and revenue remain unchanged. No append or double counting is expected.

### 9.3 Controlled failure and recovery

Record the timestamp now. Pause after the expected failure to check the report before you start the recovery run.

Before enabling the schedule, edit the draft check_copy_counts expression. Copy the correct expression from Section 4 first. Temporarily use @equals(1,2) and Debug once. Confirm unexpected_counts fails and run_retail_job is skipped. Restore the original expression, Validate and Publish all. Trigger now once for recovery.

Use the Section 9.1 query to compare last_publish immediately before and after the failure. Do this before starting recovery. During the failed run the existing report should retain INR 15,800 and the earlier timestamp. Recovery should advance the timestamp with the same totals. If failure changed the report, check that Power BI is connected to published_city_sales and that no second job is running.

## 10. Prove full automation

### 10.1 Enable exactly one schedule

Check the manual run duration first. If it took 15 minutes or more, use a 30-minute interval or longer (extend the trigger end time to cover at least three intervals).

1. In ADF Studio open pl_fast_retail. Confirm the final job includes transform, dbt_mart and publish_gold. Keep the Databricks job's own schedule off. Check the pipeline concurrency is 1.
2. Add trigger > New/Edit > Choose trigger > New. Name it trg_retail_15m. Type Schedule. Choose UTC first, then set Start to a time at least five minutes in the future. Set recurrence every 15 minutes and an end time 60 minutes after the start. Check the date and time zone. Enable Activated, confirm the association with pl_fast_retail and select Publish all.
3. Manage > Triggers must show Started. In Monitor > Trigger runs check the next scheduled execution and correlate its pipeline run ID. Use the trigger name as evidence. A Debug or Trigger now run does not count. Do not schedule a separate Databricks trigger. Keep Azure SQL network access active until the final run finishes.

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

- If no run appears, check trigger activation or DAG pause status, UTC times and end time.
- If copies fail, compare source counts, CSV headers and file timestamps with the current run. Check SQL firewall rules, identity grants and storage access. Avoid editing the source during extraction.
- If Silver succeeds but Gold stays old, inspect dbt tests and the publication notebook. A stale report is expected after a failed check. Correct the source or permissions, then wait for the next run.
- If the SQL query in 9.1 has changed but the report has not, check the active page, DirectQuery mode, page refresh, filters, credentials and warehouse state. Verify you selected the published table in the correct schema.

## 11. Stop the demonstration

ADF Studio > Manage > Triggers > trg_retail_15m > Stop > Publish all if prompted. Verify Stopped and check for active or queued pipeline runs. Wait for them to finish before removing firewall rules.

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

Turn off Page refresh, save and close Power BI Desktop, then stop the warehouse and idle compute. Keeping the schedule or page open may consume trial credits.

### Automation references

- [Power BI automatic page refresh](https://learn.microsoft.com/power-bi/create-reports/desktop-automatic-page-refresh)
- [Azure Databricks connector](https://learn.microsoft.com/azure/databricks/partners/bi/power-bi/desktop)
- [ADF schedule triggers](https://learn.microsoft.com/azure/data-factory/how-to-create-schedule-trigger)
- [Databricks dbt job task](https://learn.microsoft.com/azure/databricks/jobs/tasks/dbt)

### Stop billing and remove this lab's resources

If you created a VM or workspace in rg-retail-base during this exercise, treat it separately. Deallocate the VM and stop compute. Delete only lab-owned base resources once you have exported your work and verified they have no other users or dependencies. Retain the original VM and workspace if you started with them.

1. Verify the Gold dashboard, save PBIX and any required results locally. Check ADF Monitor for active pipelines and confirm no trigger is scheduled. If you used a token, revoke the short-lived PAT(s) in Databricks Settings > Developer > Access tokens.
2. Databricks > SQL Warehouses > lab warehouse > Stop; if no longer needed Delete the warehouse. Compute > lab cluster > Terminate (do not terminate other unrelated jobs); check no active jobs. For serverless ensure runs complete/cancel any unwanted active run. Stop only after the final report refresh.
3. Azure Portal > Virtual machines > existing VM > Stop > confirm Stopped (deallocated), not simply guest OS shutdown. Do not delete the pre-existing VM/disks or workspace. Disk, public IP and storage may continue billing.
4. In Catalog Explorer, open demo-catalog > Details. If managed storage points into this lab account and you plan to keep the catalog or run another guide against it, retain its storage, credential, external location and connector. Never delete their group while another schema depends on them. Remove temporary job permissions and lab-only service principal grants once finished.

5. Close SQL Query editor and remove temporary SQL server firewall rules; Disable the temporary SQL server Azure services exception. If the new lab resources are no longer needed: first remove only your lab volumes and schema/tables and external location/credential in Catalog Explorer (ensure no other schema or files depend on them). For a catalog created solely for this lab, remove it only after exporting and deleting its child lab objects. Never delete an existing shared catalog. If retaining results for review, stop compute and keep resources until ready to delete.
6. Azure Portal > Resource groups > **rg-modern-data-adf** > Overview: confirm it contains ONLY the lab-created SQL server/database, storage account, connector and factory (ADF only), NOT the existing VM, workspace or their managed resource groups. If all are disposable and backup/exports are complete, click Delete resource group, type its exact name and confirm. Deleting an RG permanently removes its data. Alternatively delete individually only lab-created resources. Check Cost Management > Cost analysis and remaining credit later; usage reporting can lag.


### Release and connection checks, 24 December 2026

Use a supported LTS from the workspace selector, such as 18 LTS where available. Check the adapter version in the dbt task run logs.

- [Databricks Runtime support](https://learn.microsoft.com/azure/databricks/release-notes/runtime/)
- [ADF Azure SQL connector](https://learn.microsoft.com/azure/data-factory/connector-azure-sql-database)
- [ADF Databricks Job settings](https://learn.microsoft.com/azure/data-factory/transform-data-databricks-job)

### Infrastructure references

- [Ubuntu VM setup](https://learn.microsoft.com/azure/virtual-machines/linux/quick-create-portal)
- [Unity Catalog setup](https://learn.microsoft.com/azure/databricks/data-governance/unity-catalog/setup-uc)
- [Schema storage](https://learn.microsoft.com/azure/databricks/sql/language-manual/sql-ref-syntax-ddl-create-schema)

### Official current references

- [Copy output fields](https://learn.microsoft.com/azure/data-factory/copy-activity-monitoring)

- [Azure SQL Query editor quickstart](https://learn.microsoft.com/azure/azure-sql/database/connect-query-portal)
- [ADF Copy tutorial](https://learn.microsoft.com/azure/data-factory/tutorial-copy-data-portal)
- [Create external volumes](https://learn.microsoft.com/azure/databricks/volumes/utility-commands)

- [Databricks supported LTS runtimes](https://learn.microsoft.com/azure/databricks/runtime/), [ADLS creation](https://learn.microsoft.com/azure/storage/blobs/create-data-lake-storage-account), [Azure SQL free offer](https://learn.microsoft.com/azure/azure-sql/database/free-tier)
- [ADF Azure SQL connector](https://learn.microsoft.com/azure/data-factory/connector-azure-sql-database), [Unity Catalog ADLS](https://learn.microsoft.com/azure/databricks/getting-started/starter-journey/access-your-data/cloud-object-storage/azure), [volumes](https://learn.microsoft.com/azure/databricks/volumes/utility-commands)
- [dbt Job task](https://learn.microsoft.com/azure/databricks/jobs/dbt), [ADF Job activity](https://learn.microsoft.com/azure/data-factory/transform-data-databricks-job), [dbt adapter releases](https://pypi.org/project/dbt-databricks/), [dbt Core releases](https://pypi.org/project/dbt-core/)
- [Power BI Desktop connector](https://learn.microsoft.com/azure/databricks/partners/bi/power-bi/desktop)
