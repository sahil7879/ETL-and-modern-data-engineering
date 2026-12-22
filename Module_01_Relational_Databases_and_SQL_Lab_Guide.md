# Module 1 — Relational Databases and SQL Fundamentals

**Modern Data Engineering | Day 1 | Participant Lab Guide**

## 1. Lab overview

You are a junior data engineer at a retail organisation. The organisation stores customers and orders in an Oracle relational database. Your responsibility is to create the source database, inspect its records, query sales information, identify data quality issues and prepare data for subsequent ETL pipelines.

We will build one database and gradually extend our SQL skills. Do not create a different database for every exercise. Keep the VM, Oracle container and training schema for Module 2 and the subsequent ingestion exercises.

### Learning objectives

- Connect to an actual database server and understand the client-server relationship.
- Create database tables, relationships and integrity constraints.
- Understand DDL, DML, DQL, DCL and TCL commands.
- Retrieve, filter, sort, join and aggregate data.
- Use subqueries, common table expressions (CTEs), set operators and window functions.
- Create views and indexes, inspect an execution plan and understand transactions.
- Use SQL for extraction, validation and source-to-target reconciliation.

### Prerequisites

- An active participant-owned Azure free-trial subscription, with available trial credit.
- A laptop with a web browser and SSH client (Windows PowerShell includes OpenSSH on most current systems; macOS/Linux have Terminal).
- Internet connectivity.
- No prior database or Linux experience is assumed.

## 2. Environment and architecture

~~~text
Your laptop: browser + SSH client
              |
              | SSH, TCP 22
              v
Azure Ubuntu VM
  Docker Engine
     |
     +-- Oracle AI Database Free container
          |-- SQL*Plus client
          |-- FREE container database
          |-- FREEPDB1 pluggable database
          |    +-- SALES_LAB schema
          |         +-- CUSTOMERS
          |         +-- ORDERS
          +-- Persistent Docker volume (Oracle data)
~~~

Azure provides the virtual machine. Docker runs the Oracle database server. SQL*Plus is the SQL client we use to submit commands. Oracle processes SQL and stores data in its database files. A persistent Docker volume preserves the database separately from the running container.

No Azure Databricks workspace, Azure SQL Database, storage account, paid Oracle Marketplace image or Azure Bastion is needed for this module. Databricks will be added in Module 5/6.

### Azure free-trial cost and availability checks

Azure's eligible new-account offer provides USD 200 equivalent in credit for the first 30 days; check the actual offer and remaining credit displayed in your subscription. Services outside the free-service allowances consume this credit. A free trial does not mean all VM sizes or disks are free.

1. Sign in at [Azure Portal](https://portal.azure.com).
2. Search for **Subscriptions**. Select your active free-trial subscription.
3. Check remaining credit and subscription status in **Cost Management + Billing**. Cost information may not update immediately.
4. Do not upgrade to pay-as-you-go, remove spending protection, or purchase Marketplace products for this course.
5. Use the region and available quota approved by the trainer. If the proposed size is unavailable, select an eligible alternative of comparable capacity rather than creating several VMs to test.
6. Stop/deallocate the VM whenever you finish for the day. Managed disks and some networking resources may still use credit while the VM is deallocated.

**Suggested participant configuration:** 2 vCPUs, 8 GiB RAM (for example, Standard_D2s_v5), 64 GiB Standard SSD OS disk, Ubuntu 24.04 LTS x64. An existing equivalent 8 GiB VM is sufficient for this module. This size normally consumes trial credits; it is not claimed to be an always-free VM. A 1 GiB free-allowance VM is not a suitable target for Oracle. A 4 GiB VM may be tight; only use it if the trainer has verified the image starts reliably. Later, for concurrent Oracle and Airflow, the trainer may recommend temporarily resizing this same VM to 16 GiB, subject to remaining credits and quota.

**Checkpoint:** you have an active free trial, an approved region and a suitable VM size available. If trial credit or quota is insufficient, stop and inform your trainer instead of upgrading or deploying larger machines.

## Lab 1 — Create the Azure virtual machine and connect

### Scenario

The organisation needs a Linux database server accessible to an authorised data engineer, not a database port exposed to the internet.

### Step 1. Create the VM

1. Search **Virtual machines** in Azure Portal, select **Create > Azure virtual machine**.
2. In Basics, configure the following:

| Setting | Value |
|---|---|
| Subscription | Your active free trial |
| Resource group | rg-modern-data-training (create new) |
| VM name | vm-data-training |
| Region | Trainer-approved region with available quota |
| Availability options | No infrastructure redundancy required |
| Image | Ubuntu Server 24.04 LTS, x64 |
| Size | Standard_D2s_v5 (or equivalent approved 2 vCPU/8 GiB) |
| Authentication type | SSH public key |
| Username | azureuser |
| SSH public key source | Generate new key pair |
| Key pair name | data-training-key |
| Public inbound ports | None initially; we will add a restricted SSH rule |

3. In Disks, select a Standard SSD OS disk with at least 64 GiB if available. No additional data disk is required for our small dataset.
4. In Networking, allow Azure to create the virtual network, subnet, NIC and a public IP. Use an NSG with no unnecessary inbound ports. Do not enable load balancers, NAT gateways or Bastion for this exercise.
5. Leave optional paid services such as backup and additional monitoring disabled unless your trainer requires them. Review the estimated cost and ensure no Marketplace software charge is present.
6. Select **Review + create**, then **Create**. Download the generated private key file.
7. After deployment, open the VM resource and copy its public IP address.

**Why these resources?** The VM provides processor and memory; the OS disk holds Linux, Docker and persistent data; the VNet and subnet provide networking; the public IP lets you reach SSH; the network security group (NSG) filters inbound traffic. An SSH private key proves your identity and must never be shared.

### Step 2. Allow SSH from your own IP only

Open the VM's **Networking / Network settings** section and locate its inbound NSG rules. Add an inbound security rule:

| Field | Value |
|---|---|
| Source | My IP address, or your current public IPv4 address as a /32 CIDR |
| Source port ranges | * |
| Destination | Any |
| Service / destination port | SSH / 22 |
| Protocol | TCP |
| Action | Allow |
| Priority | 300 (or an unused suitable priority) |
| Name | allow-ssh-my-ip |

If deployment created a more permissive SSH rule, replace or remove that rule after confirming your restricted rule works. Do not open TCP 1521 to the Internet. If your ISP changes your public IP, update the /32 rule.

### Step 3. Connect from your laptop

**Windows PowerShell** (run on your laptop; replace the path/IP with your own values):

~~~powershell
ssh -i "$HOME\Downloads\data-training-key.pem" azureuser@<PUBLIC_IP>
~~~

**macOS/Linux**:

~~~bash
chmod 400 ~/Downloads/data-training-key.pem
ssh -i ~/Downloads/data-training-key.pem azureuser@<PUBLIC_IP>
~~~

Replace the entire angle-bracket placeholder, including the brackets. On first connection, verify the server identity if available and accept the SSH host key for your own newly provisioned VM.

| Command/parameter | Meaning |
|---|---|
| ssh | Secure remote terminal connection |
| -i | Specifies the private key used for authentication |
| azureuser | Linux user created when provisioning |
| @PUBLIC_IP | Network destination |
| chmod 400 | Restricts a file to owner read access on Unix-like systems |

Expected result: a Linux shell such as `azureuser@vm-data-training:~$`.

### Step 4. Inspect the VM

Run all commands from here on the VM, unless a step says otherwise.

~~~bash
whoami
hostname
cat /etc/os-release
free -h
df -h /
uname -m
~~~

| Command | Explanation and use case |
|---|---|
| whoami | Shows current user; useful before executing administrative tasks |
| hostname | Identifies which server you are connected to |
| cat /etc/os-release | Reads Linux distribution/version details |
| free -h | Shows memory in human-readable units; check capacity before database startup |
| df -h / | Reports usable space on the root filesystem |
| uname -m | Shows CPU architecture; x86_64 confirms the expected VM architecture |

**Checkpoint:** Ubuntu 24.04, x86_64, approximately 8 GiB RAM and sufficient disk space are visible. Actual usable RAM and disk values are less than the nominal allocation.

## Lab 2 — Install Docker and deploy Oracle Database

### Scenario

The business needs Oracle SQL and PL/SQL. Rather than manually installing Oracle packages and configuring a database on Ubuntu, we use Oracle's official Free container image. This also makes the environment repeatable for every participant.

### Step 1. Install Docker Engine using the official Ubuntu repository

~~~bash
sudo apt update
sudo apt install -y ca-certificates curl
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg \
  -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
~~~

| Command | Explanation |
|---|---|
| sudo | Runs a command with administrator privileges; required when managing system packages |
| apt update | Refreshes available package metadata; it does not install upgrades |
| apt install -y | Installs named packages, automatically confirming the installation |
| ca-certificates | Provides trusted certificates for secure HTTPS connections |
| curl -fsSL | Downloads the repository signing key; fails on HTTP errors, reduces output while showing errors, follows redirects |
| -o | Writes curl's response to the specified file |
| install -m 0755 -d | Creates a directory with specified permissions |
| chmod a+r | Makes the signing key readable to package-management processes |

Configure the package repository:

~~~bash
sudo tee /etc/apt/sources.list.d/docker.sources <<EOF
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: $(. /etc/os-release && echo "${UBUNTU_CODENAME:-$VERSION_CODENAME}")
Components: stable
Architectures: $(dpkg --print-architecture)
Signed-By: /etc/apt/keyrings/docker.asc
EOF
~~~

`tee` writes text to the repository file with elevated permissions. The here-document between `<<EOF` and `EOF` supplies the configuration. The shell substitutes the system's Ubuntu release codename and CPU architecture. On Ubuntu 24.04 x64 they should correspond to noble and amd64.

Install Docker:

~~~bash
sudo apt update
sudo apt install -y docker-ce docker-ce-cli containerd.io \
  docker-buildx-plugin docker-compose-plugin
sudo systemctl enable --now docker
sudo docker version
sudo docker compose version
sudo docker run --rm hello-world
~~~

| Component or command | Role |
|---|---|
| docker-ce | Docker Engine daemon |
| docker-ce-cli | Docker command-line client |
| containerd.io | Container runtime |
| docker-buildx-plugin | Image build capability |
| docker-compose-plugin | Multi-container applications, used later for Airflow |
| systemctl enable --now | Starts Docker immediately and enables service startup at boot |
| docker version | Checks client and server versions |
| docker run --rm hello-world | Downloads and runs a small test image, then removes the test container |

Expected: a Hello from Docker message. We use sudo for Docker commands rather than adding participants to the root-equivalent docker group.

### Step 2. Download Oracle's image

~~~bash
sudo docker pull container-registry.oracle.com/database/free:latest
sudo docker image ls
~~~

`docker pull` downloads image layers to the VM. The Free image is provided by Oracle. It is substantially larger than the hello-world image, so download and initial startup can take several minutes.

`docker image ls` lists locally available images. `latest` follows the currently published Free image; for repeatable classroom delivery, the trainer can record the resolved digest and use it for every participant:

~~~bash
sudo docker image inspect \
  --format '{{index .RepoDigests 0}}' \
  container-registry.oracle.com/database/free:latest
~~~

If Oracle Container Registry returns an authorisation error, check the [Oracle Free quick-start](https://www.oracle.com/database/free/get-started/) and the registry instructions. Do not substitute an unverified image or enter credentials into a third-party website.

### Step 3. Create permanent database storage

~~~bash
sudo docker volume create oracle-data
sudo docker volume ls
~~~

A volume stores Oracle's database files outside the disposable container filesystem. Stopping or starting the container will not erase these files. Removing the volume or the VM's OS disk can destroy the database.

### Step 4. Start the database

Choose a unique strong training-only administrator password. Do not reuse your Azure sign-in password. Use letters, digits and a compatible special character, without whitespace; follow the Oracle image's password validation requirements. The next shell commands capture it without showing it on screen or putting its actual value into shell history:

~~~bash
umask 077
env_file=$(mktemp)
read -r -s -p 'Enter Oracle administrator password: ' oracle_pwd
printf '\n'
printf 'ORACLE_PWD=%s\n' "$oracle_pwd" > "$env_file"
unset oracle_pwd

sudo docker run -d \
  --name oracle-free \
  --restart unless-stopped \
  --env-file "$env_file" \
  -p 127.0.0.1:1521:1521 \
  -v oracle-data:/opt/oracle/oradata \
  container-registry.oracle.com/database/free:latest

rm -f -- "$env_file"
unset env_file
umask 022
~~~

Remember this password securely; you will need it to create training database users. Docker administrators can inspect container environment variables, so this setup is for training, not production secret management.

| Option | Meaning |
|---|---|
| -d | Runs the container in the background |
| --name oracle-free | Gives the container a stable name |
| --restart unless-stopped | Restarts the container after a VM/Docker restart unless manually stopped |
| --env-file | Supplies initial configuration; ORACLE_PWD sets initial database administrative passwords |
| -p 127.0.0.1:1521:1521 | Publishes listener port 1521 only on the VM's loopback interface; it is not publicly reachable |
| -v oracle-data:/opt/oracle/oradata | Mounts persistent database storage inside the container |

The host and container both use port 1521 (Oracle listener). The bind address 127.0.0.1 restricts host-side access to the VM itself. SQL commands will be sent through SSH and executed inside the database container.

### Step 5. Wait for readiness

~~~bash
sudo docker ps
sudo docker logs -f oracle-free
~~~

`docker ps` lists running containers. `docker logs -f` follows the container output in real time. Wait until Oracle reports database readiness; the exact startup text varies with image version. Press Ctrl+C to stop following the logs, not the database.

~~~bash
sudo docker inspect --format '{{.State.Status}}' oracle-free
sudo docker stats --no-stream oracle-free
~~~

Expected: running container; memory usage within VM capacity. If health status is provided by the image, it should eventually show healthy. A running container does not necessarily mean the database has finished initialisation.

**Checkpoint:** Oracle is running, database data is on the named volume, and port 1521 is not publicly exposed.

## Lab 3 — Connect to Oracle and create the training schema

### Scenario

A data engineer should not use the database administrator account for normal development. Create a separate least-privilege schema for the retail database.

### Step 1. Connect as SYSTEM to FREEPDB1

On the VM:

~~~bash
sudo docker exec -it oracle-free sqlplus system@//localhost:1521/FREEPDB1
~~~

Enter the Oracle administrator password when prompted. The password is not included in the command.

| Part | Meaning |
|---|---|
| docker exec | Runs a command inside an existing container |
| -i | Keeps standard input open |
| -t | Allocates a terminal |
| sqlplus | Oracle's command-line SQL client |
| system | Database administrative account (not a Linux user) |
| localhost:1521 | Listener address from inside the container |
| FREEPDB1 | Oracle's default pluggable database service |

Expected prompt: `SQL>`. Enter SQL commands at this prompt, not at the Linux shell.

~~~sql
SHOW USER
SHOW CON_NAME
SELECT 1 AS connection_test FROM dual;
~~~

`SHOW USER` and `SHOW CON_NAME` are SQL*Plus commands that identify the authenticated account and current container. The Oracle-provided DUAL table is useful for evaluating simple expressions. Expected user SYSTEM, container FREEPDB1, result 1.

The FREE container database hosts the pluggable database FREEPDB1. We create our local training user in the PDB rather than in the container root.

### Step 2. Create and authorise a user

At the SQL> prompt, replace the password placeholder inside double quotes with your own new training-only database user password. Avoid quotation marks, ampersands and whitespace in this lab password; do not paste the completed command into shared documentation.

~~~sql
CREATE USER sales_lab
    IDENTIFIED BY "REPLACE_WITH_YOUR_OWN_STRONG_PASSWORD"
    DEFAULT TABLESPACE users
    TEMPORARY TABLESPACE temp
    QUOTA 100M ON users;

GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW,
      CREATE PROCEDURE, CREATE TRIGGER, CREATE SEQUENCE
TO sales_lab;
~~~

| Clause | Purpose |
|---|---|
| CREATE USER | Creates a database account and associated schema |
| IDENTIFIED BY | Defines the database user's password |
| DEFAULT TABLESPACE users | Target tablespace for ordinary objects |
| TEMPORARY TABLESPACE temp | Space for temporary operations |
| QUOTA 100M ON users | Restricts storage allocated to this account for the training exercise |
| GRANT CREATE SESSION | Permits logging into Oracle |
| CREATE TABLE / CREATE VIEW | Permits required objects for Module 1 |
| CREATE PROCEDURE / TRIGGER / SEQUENCE | Enables planned Module 2 exercises |

The user owns its own tables and can create indexes on those tables. We have not granted DBA privileges.

~~~sql
EXIT
~~~

### Step 3. Connect with the training user

~~~bash
sudo docker exec -it oracle-free sqlplus sales_lab@//localhost:1521/FREEPDB1
~~~

Enter the sales_lab password when prompted.

~~~sql
SHOW USER
SHOW CON_NAME
SET AUTOCOMMIT OFF
SET LINESIZE 160
SET PAGESIZE 50
SET NULL <NULL>
~~~

The first two commands verify the context. SET AUTOCOMMIT OFF makes transaction demonstrations predictable. LINESIZE and PAGESIZE improve terminal formatting; SET NULL makes missing values visible in output. SET and SHOW are client commands, not SQL statements, and do not need semicolons.

**Checkpoint:** USER is SALES_LAB, CON_NAME is FREEPDB1. Leave this SQL*Plus session open for the next labs.

## Lab 4 — Build the retail relational database (DDL)

### Scenario

The sales team needs to track customers, their orders, transaction amounts and order statuses. Instead of repeating each customer's details in every order, we maintain two related tables.

~~~text
CUSTOMERS                           ORDERS
customer_id (PK)  1 ----- many      customer_id (FK)
customer_name                       order_id (PK)
email                               order_date
city                                amount
                                    status
~~~

One customer may place many orders. A customer can also have no orders. Each order must reference exactly one existing customer. A primary key uniquely identifies rows; a foreign key enforces the parent-child relationship. A schema is a logical collection of objects owned by a database user. A table stores rows and columns.

### Step 1. Create the parent table

~~~sql
CREATE TABLE customers (
    customer_id   NUMBER PRIMARY KEY,
    customer_name VARCHAR2(100) NOT NULL,
    email         VARCHAR2(150) UNIQUE,
    city          VARCHAR2(50)
);
~~~

| Syntax | Explanation |
|---|---|
| CREATE TABLE | DDL command that creates the table structure |
| NUMBER | Stores numeric values, suitable for identifiers here |
| PRIMARY KEY | Enforces a unique, non-null identifier |
| VARCHAR2(100) | Stores variable-length text within the defined limit |
| NOT NULL | Requires a value for every row |
| UNIQUE | Prevents duplicate non-null email values |

The email and city columns may hold NULL because we have not required them. In a production database the exact constraints would reflect approved business requirements.

### Step 2. Create the child table

~~~sql
CREATE TABLE orders (
    order_id      NUMBER PRIMARY KEY,
    customer_id   NUMBER NOT NULL,
    order_date    DATE NOT NULL,
    amount        NUMBER(10,2) NOT NULL,
    status        VARCHAR2(20) DEFAULT 'PENDING' NOT NULL,
    CONSTRAINT fk_orders_customer
        FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
    CONSTRAINT chk_order_amount CHECK (amount > 0),
    CONSTRAINT chk_order_status
        CHECK (status IN ('COMPLETED','PENDING','CANCELLED'))
);
~~~

| Clause | Explanation and business rule |
|---|---|
| DATE | Stores date and time up to seconds in Oracle |
| NUMBER(10,2) | Decimal number with up to 10 significant digits, two decimal places; useful for currency |
| DEFAULT 'PENDING' | Supplies a value when status is omitted |
| FOREIGN KEY ... REFERENCES | Prevents orders for nonexistent customers |
| CHECK (amount > 0) | Prevents non-positive order amounts |
| CHECK (status IN (...)) | Restricts the set of supported statuses |
| CONSTRAINT name | Names the integrity rule so error messages and administration are easier to understand |

Create the parent table first because the foreign key references it.

### Step 3. Inspect the schema

~~~sql
DESC customers
DESC orders

SELECT table_name
FROM user_tables
ORDER BY table_name;

SELECT constraint_name, constraint_type, status
FROM user_constraints
WHERE table_name = 'ORDERS'
ORDER BY constraint_name;
~~~

DESC describes a table's columns. USER_TABLES and USER_CONSTRAINTS are Oracle data dictionary views for objects owned by your account. Constraint types include P (primary key), R (foreign key), U (unique) and C (check, including Oracle's representation of NOT NULL). Names automatically generated by Oracle may differ.

Expected: CUSTOMERS and ORDERS are present, and the orders constraints are enabled.

## Lab 5 — Insert and validate the source data (DML)

### Step 1. Insert customers

~~~sql
INSERT INTO customers (customer_id, customer_name, email, city)
VALUES (1, 'Asha', 'asha@example.com', 'Delhi');
INSERT INTO customers (customer_id, customer_name, email, city)
VALUES (2, 'Ravi', 'ravi@example.com', 'Mumbai');
INSERT INTO customers (customer_id, customer_name, email, city)
VALUES (3, 'Neha', 'neha@example.com', 'Delhi');
INSERT INTO customers (customer_id, customer_name, email, city)
VALUES (4, 'Imran', 'imran@example.com', 'Pune');
COMMIT;
~~~

INSERT INTO specifies the table and target columns. VALUES supplies one record in the corresponding order. Text literals use single quotes. Explicit column lists keep SQL maintainable even if the table later gains columns. COMMIT permanently saves the transaction. The addresses and names are fictional training data.

### Step 2. Insert orders

~~~sql
INSERT INTO orders (order_id, customer_id, order_date, amount, status)
VALUES (101, 1, DATE '2026-12-01', 1200, 'COMPLETED');
INSERT INTO orders (order_id, customer_id, order_date, amount, status)
VALUES (102, 1, DATE '2026-12-02', 800, 'COMPLETED');
INSERT INTO orders (order_id, customer_id, order_date, amount, status)
VALUES (103, 2, DATE '2026-12-03', 1500, 'COMPLETED');
INSERT INTO orders (order_id, customer_id, order_date, amount, status)
VALUES (104, 2, DATE '2026-12-04', 600, 'CANCELLED');
INSERT INTO orders (order_id, customer_id, order_date, amount, status)
VALUES (105, 3, DATE '2026-12-05', 2000, 'COMPLETED');
INSERT INTO orders (order_id, customer_id, order_date, amount)
VALUES (106, 3, DATE '2026-12-06', 500);
COMMIT;
~~~

The final INSERT omits status, so the DEFAULT supplies PENDING. The ANSI date literal DATE 'YYYY-MM-DD' avoids dependence on the session's date display format.

~~~sql
SELECT * FROM customers ORDER BY customer_id;
SELECT * FROM orders ORDER BY order_id;
~~~

Expected:

| Customer ID | Name | City |
|---:|---|---|
| 1 | Asha | Delhi |
| 2 | Ravi | Mumbai |
| 3 | Neha | Delhi |
| 4 | Imran | Pune |

| Order ID | Customer ID | Order date | Amount | Status |
|---:|---:|---|---:|---|
| 101 | 1 | 1 Dec 2026 | 1200 | COMPLETED |
| 102 | 1 | 2 Dec 2026 | 800 | COMPLETED |
| 103 | 2 | 3 Dec 2026 | 1500 | COMPLETED |
| 104 | 2 | 4 Dec 2026 | 600 | CANCELLED |
| 105 | 3 | 5 Dec 2026 | 2000 | COMPLETED |
| 106 | 3 | 6 Dec 2026 | 500 | PENDING |

Date and number formatting can differ depending on your session settings.

### Step 3. See integrity constraints reject bad data

Run each statement separately. All four are deliberately incorrect; errors are the expected result.

~~~sql
INSERT INTO customers (customer_id, customer_name)
VALUES (1, 'Duplicate ID');
~~~

Expected: ORA-00001 (unique constraint violated). An ID cannot identify two different customers.

~~~sql
INSERT INTO customers (customer_id, customer_name)
VALUES (9, NULL);
~~~

Expected: ORA-01400 (cannot insert NULL). Customer name is mandatory.

~~~sql
INSERT INTO orders (order_id, customer_id, order_date, amount, status)
VALUES (999, 99, DATE '2026-12-07', 500, 'PENDING');
~~~

Expected: ORA-02291 (parent key not found). There is no customer 99.

~~~sql
INSERT INTO orders (order_id, customer_id, order_date, amount, status)
VALUES (998, 1, DATE '2026-12-07', -500, 'PENDING');
~~~

Expected: ORA-02290 (check constraint violated). Negative sales amounts are not permitted in this simplified source system. Real refunds may require a separate business model.

~~~sql
ROLLBACK;
SELECT COUNT(*) FROM customers;
SELECT COUNT(*) FROM orders;
~~~

Expected: 4 customers and 6 orders. Failed inserts did not create bad records. The earlier committed rows remain.

### Step 4. Modify a customer without permanently altering the baseline

~~~sql
SELECT customer_id, customer_name, city
FROM customers WHERE customer_id = 1;

UPDATE customers
SET city = 'Gurugram'
WHERE customer_id = 1;

SELECT customer_id, customer_name, city
FROM customers WHERE customer_id = 1;

ROLLBACK;
~~~

UPDATE identifies a table, SET specifies the new values, WHERE identifies affected rows. The temporary change to Gurugram should disappear after ROLLBACK. Without WHERE every row could be updated; always preview the intended filter with SELECT first.

### Step 5. Delete a record and restore it

~~~sql
DELETE FROM orders WHERE order_id = 104;
SELECT COUNT(*) FROM orders;
ROLLBACK;
SELECT COUNT(*) FROM orders;
~~~

DELETE removes matching rows, not the table structure. Expected: 5 before rollback, 6 after rollback. Without WHERE it deletes all rows.

### Step 6. Add a new optional column (schema change)

~~~sql
ALTER TABLE customers ADD phone_number VARCHAR2(20);
DESC customers
~~~

ALTER TABLE changes the schema. Existing customers have NULL phone numbers. Phone numbers should be treated as text because they can include leading zeros or country-code symbols. DDL implicitly commits in Oracle, so never execute it when intending to roll back earlier pending changes.

### SQL categories summary

| Category | Commands | What we have used |
|---|---|---|
| DDL | CREATE, ALTER, DROP, TRUNCATE | Build and change structures |
| DML | INSERT, UPDATE, DELETE, MERGE | Create and modify rows |
| DQL (common teaching classification) | SELECT | Read data |
| DCL | GRANT, REVOKE | Assign/revoke permissions |
| TCL | COMMIT, ROLLBACK, SAVEPOINT | Control transactions |

TRUNCATE removes all rows while retaining the table definition; DROP removes the object. Neither supports a row filter and neither can be undone with normal transaction ROLLBACK in Oracle. Do not run them on the course tables.

**Checkpoint:** 4 customers, 6 orders (including cancelled order 104 and pending order 106), and the optional PHONE_NUMBER column. The sample records remain unchanged.

## Lab 6 — Retrieve, filter and sort records

The marketing and operations teams now need selected records instead of entire tables.

### Step 1. Projection and aliases

~~~sql
SELECT * FROM customers;
SELECT customer_name, city FROM customers;

SELECT order_id, amount AS order_value,
       amount * 0.18 AS estimated_tax
FROM orders
ORDER BY order_id;
~~~

SELECT reads records. The asterisk selects all columns, while the explicit list retrieves only needed columns (projection). AS assigns temporary result column aliases. The multiplication computes an illustrative 18% tax without changing stored data.

Expected: order 101 has order_value 1200 and estimated_tax 216. The rate is purely a training calculation, not a statutory tax rule.

### Step 2. Filter with WHERE

**Request:** identify high-value completed sales.

~~~sql
SELECT order_id, amount, status
FROM orders
WHERE status = 'COMPLETED'
  AND amount > 1000
ORDER BY order_id;
~~~

WHERE filters rows. AND requires both conditions. Expected orders 101, 103, 105.

| Operator | Meaning |
|---|---|
| =, <> | Equal to, not equal to |
| >, >= | Greater than, greater than or equal to |
| <, <= | Less than, less than or equal to |
| AND | Both conditions |
| OR | At least one condition |
| NOT | Negates a condition |

~~~sql
SELECT order_id, status
FROM orders
WHERE status = 'PENDING' OR status = 'CANCELLED'
ORDER BY order_id;
~~~

Expected: 104, 106. An operations engineer can use this to monitor orders that have not completed.

### Step 3. IN, BETWEEN and LIKE

~~~sql
SELECT customer_name, city
FROM customers
WHERE city IN ('Delhi','Mumbai')
ORDER BY customer_id;

SELECT order_id, amount
FROM orders
WHERE amount BETWEEN 500 AND 1500
ORDER BY order_id;

SELECT customer_name
FROM customers
WHERE customer_name LIKE 'A%';
~~~

IN tests membership in a list; BETWEEN includes both boundaries; LIKE searches text patterns (% = zero or more characters, _ = exactly one character).

Expected: Asha, Ravi, Neha; orders 101, 102, 103, 104, 106; and Asha respectively.

### Step 4. Date filtering

~~~sql
SELECT order_id, order_date
FROM orders
WHERE order_date >= DATE '2026-12-01'
  AND order_date < DATE '2027-01-01'
ORDER BY order_id;
~~~

This includes all dates in December, including times on 31 December. A half-open interval (start inclusive, end exclusive) is a useful extractions pattern. Expected: all 6 orders.

### Step 5. Handle missing values

~~~sql
SELECT customer_name, phone_number
FROM customers
WHERE phone_number IS NULL;

SELECT customer_name,
       COALESCE(phone_number, 'Not Available') AS phone
FROM customers;
~~~

NULL represents unknown/missing data. Use IS NULL or IS NOT NULL, not = NULL. COALESCE returns the first non-null expression; it changes the displayed result, not the stored data. Expected: all four customers currently have no phone number.

### Step 6. Sort, inspect distinct values and return a sample

~~~sql
SELECT order_id, amount
FROM orders
ORDER BY amount DESC, order_id ASC;

SELECT DISTINCT status
FROM orders
ORDER BY status;

SELECT order_id, amount
FROM orders
ORDER BY amount DESC, order_id
FETCH FIRST 3 ROWS ONLY;
~~~

ORDER BY sorts the result; ASC is ascending and DESC descending. A secondary order_id makes ties deterministic. DISTINCT removes repeated result values. FETCH FIRST limits the returned rows after sorting. Do not assume an unspecified order is stable.

Expected top three: 105 (2000), 103 (1500), 101 (1200); statuses CANCELLED, COMPLETED, PENDING.

### Practice

Write a query that returns all completed orders worth at least 800, displaying the order ID, amount and status from highest to lowest amount. Expected IDs: 105, 103, 101, 102.

## Lab 7 — Join related tables

### Scenario

Management needs a sales report containing customer name and city alongside each order. These values are in different tables, so we must join them.

### Step 1. INNER JOIN

~~~sql
SELECT o.order_id, c.customer_name, c.city, o.amount
FROM customers c
INNER JOIN orders o
    ON c.customer_id = o.customer_id
ORDER BY o.order_id;
~~~

The short names c and o are table aliases. ON identifies the matching columns. INNER JOIN returns only matching rows. Expected six order rows: Asha has 101/102; Ravi 103/104; Neha 105/106. Imran has no matching orders and is absent.

### Step 2. LEFT JOIN

**Request:** show all registered customers, including those without orders.

~~~sql
SELECT c.customer_name, o.order_id, o.amount
FROM customers c
LEFT JOIN orders o
    ON c.customer_id = o.customer_id
ORDER BY c.customer_id, o.order_id;
~~~

LEFT JOIN preserves all left-side customer rows. The unmatched right-side columns become NULL. Expected seven result rows, including Imran with NULL order ID and amount.

~~~sql
SELECT c.customer_name
FROM customers c
LEFT JOIN orders o
    ON c.customer_id = o.customer_id
WHERE o.order_id IS NULL;
~~~

Expected: Imran. Business use: target registered customers who have never purchased anything.

### Step 3. RIGHT JOIN and FULL OUTER JOIN

~~~sql
SELECT c.customer_name, o.order_id
FROM customers c
RIGHT JOIN orders o
    ON c.customer_id = o.customer_id
ORDER BY o.order_id;

SELECT c.customer_name, o.order_id
FROM customers c
FULL OUTER JOIN orders o
    ON c.customer_id = o.customer_id
ORDER BY c.customer_id, o.order_id;
~~~

RIGHT JOIN preserves every right-side order. Because the current foreign key and NOT NULL rule ensure each order has a customer, the RIGHT JOIN returns the same six rows as INNER JOIN. FULL OUTER JOIN preserves unmatched records from both sides; here it produces seven rows because only Imran is unmatched. Independent ETL datasets can have unmatched records on both sides; we demonstrate that in Lab 14.

### Step 4. Understand how WHERE can change an outer join

~~~sql
SELECT c.customer_name, o.order_id
FROM customers c
LEFT JOIN orders o
    ON c.customer_id = o.customer_id
WHERE o.status = 'COMPLETED'
ORDER BY c.customer_id, o.order_id;
~~~

Expected four rows; Imran disappears because his right-side status is NULL. To retain customers even without completed orders, put the filter in ON:

~~~sql
SELECT c.customer_name, o.order_id
FROM customers c
LEFT JOIN orders o
    ON c.customer_id = o.customer_id
   AND o.status = 'COMPLETED'
ORDER BY c.customer_id, o.order_id;
~~~

Expected five rows, including Imran with NULL order_id. This distinction prevents incorrect reporting and ETL results.

### Step 5. CROSS JOIN

~~~sql
SELECT COUNT(*) AS combinations
FROM customers CROSS JOIN orders;
~~~

Expected 24 (4 x 6). A cross join produces every possible pair; use it intentionally for combinations such as products by regions, not accidental joins of large source tables.

| Join | Matches | Unmatched left | Unmatched right |
|---|---|---|---|
| INNER | Yes | No | No |
| LEFT | Yes | Yes | No |
| RIGHT | Yes | No | Yes |
| FULL OUTER | Yes | Yes | Yes |
| CROSS | Every combination | Not applicable | Not applicable |

## Lab 8 — Aggregate sales data

### Scenario

The finance team needs KPIs instead of individual transaction records. In this simplified exercise, only COMPLETED orders count as realised sales.

### Step 1. Calculate basic metrics

~~~sql
SELECT COUNT(*) AS total_orders FROM orders;

SELECT COUNT(*) AS completed_orders,
       SUM(amount) AS revenue,
       AVG(amount) AS avg_order,
       MIN(amount) AS smallest_order,
       MAX(amount) AS largest_order
FROM orders
WHERE status = 'COMPLETED';
~~~

| Function | Meaning |
|---|---|
| COUNT(*) | Counts rows, including rows with missing column values |
| SUM | Adds numeric values |
| AVG | Averages non-null numeric values |
| MIN / MAX | Returns smallest / largest value |

Expected: total orders 6; completed orders 4; revenue 5500; average 1375; minimum 800; maximum 2000. Unfiltered SUM(amount) is 6600, not completed revenue. Business rules matter as much as SQL syntax.

~~~sql
SELECT COUNT(*) AS total_customers,
       COUNT(phone_number) AS known_phones
FROM customers;
~~~

COUNT(column) counts non-null values. Expected total_customers 4, known_phones 0. Use this to inspect completeness.

### Step 2. GROUP BY

~~~sql
SELECT status, COUNT(*) AS order_count, SUM(amount) AS order_value
FROM orders
GROUP BY status
ORDER BY status;
~~~

GROUP BY forms groups of rows sharing the same status. Each group produces one aggregate row.

| Status | Order count | Order value |
|---|---:|---:|
| CANCELLED | 1 | 600 |
| COMPLETED | 4 | 5500 |
| PENDING | 1 | 500 |

### Step 3. Join and aggregate

~~~sql
SELECT c.customer_id, c.customer_name,
       COUNT(o.order_id) AS completed_count,
       COALESCE(SUM(o.amount), 0) AS revenue
FROM customers c
LEFT JOIN orders o
    ON c.customer_id = o.customer_id
   AND o.status = 'COMPLETED'
GROUP BY c.customer_id, c.customer_name
ORDER BY c.customer_id;
~~~

COUNT(o.order_id) counts only matching orders, whereas COUNT(*) would count Imran's unmatched LEFT JOIN row. SUM for a group without orders is NULL, and COALESCE converts it to zero for reporting.

| Customer | Count | Revenue |
|---|---:|---:|
| Asha | 2 | 2000 |
| Ravi | 1 | 1500 |
| Neha | 1 | 2000 |
| Imran | 0 | 0 |

### Step 4. HAVING

~~~sql
SELECT customer_id, SUM(amount) AS revenue
FROM orders
WHERE status = 'COMPLETED'
GROUP BY customer_id
HAVING SUM(amount) >= 2000
ORDER BY customer_id;
~~~

WHERE filters individual rows before aggregation; HAVING filters the resulting groups. Expected IDs 1 and 3, each with 2000 revenue. Use case: loyalty programme eligibility based on total customer expenditure, not a single order.

### Practice

Calculate completed revenue by customer city. Expected Delhi 4000, Mumbai 1500 (without an outer join to include zero-sales cities).

## Lab 9 — Conditional transformations, subqueries and CTEs

### Step 1. CASE expressions

Business requirement: label each order as HIGH (>=1500), MEDIUM (>=1000), or LOW.

~~~sql
SELECT order_id, amount,
       CASE
           WHEN amount >= 1500 THEN 'HIGH'
           WHEN amount >= 1000 THEN 'MEDIUM'
           ELSE 'LOW'
       END AS amount_category
FROM orders
ORDER BY order_id;
~~~

CASE evaluates conditions in order and returns the first matching result; ELSE covers the remaining rows. This is a transformation, not an update. Expected: 101 MEDIUM, 102 LOW, 103 HIGH, 104 LOW, 105 HIGH, 106 LOW. ETL tools frequently translate source codes into business categories this way.

### Step 2. Scalar subquery

Business requirement: find orders greater than the average completed sales order, without hard-coding the average.

~~~sql
SELECT AVG(amount) FROM orders WHERE status = 'COMPLETED';

SELECT order_id, amount
FROM orders
WHERE status = 'COMPLETED'
  AND amount > (
      SELECT AVG(amount)
      FROM orders
      WHERE status = 'COMPLETED'
  )
ORDER BY order_id;
~~~

The inner query produces one value (1375). The outer query compares each eligible row with that value. Expected 103 and 105. A scalar subquery must return at most one row.

### Step 3. IN and correlated EXISTS

~~~sql
SELECT customer_id, customer_name
FROM customers
WHERE customer_id IN (
    SELECT customer_id FROM orders WHERE status = 'COMPLETED'
)
ORDER BY customer_id;

SELECT c.customer_id, c.customer_name
FROM customers c
WHERE EXISTS (
    SELECT 1 FROM orders o
    WHERE o.customer_id = c.customer_id
)
ORDER BY c.customer_id;
~~~

IN checks membership in a query result. EXISTS checks whether at least one matching row exists. The second query is correlated because its inner condition refers to the current outer customer. Expected Asha, Ravi and Neha in both.

~~~sql
SELECT c.customer_name
FROM customers c
WHERE NOT EXISTS (
    SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id
);
~~~

Expected Imran. NOT EXISTS is a useful anti-join pattern, particularly when checking records that were not transferred.

### Step 4. Common table expressions (WITH)

Business requirement: first filter completed orders, then aggregate them, then enrich with customer names.

~~~sql
WITH completed_orders AS (
    SELECT customer_id, amount
    FROM orders
    WHERE status = 'COMPLETED'
),
customer_sales AS (
    SELECT customer_id, SUM(amount) AS revenue
    FROM completed_orders
    GROUP BY customer_id
)
SELECT c.customer_name, s.revenue
FROM customer_sales s
JOIN customers c ON c.customer_id = s.customer_id
ORDER BY c.customer_id;
~~~

WITH names intermediate query results for this statement only. The first CTE filters, the second aggregates, the final query enriches. Expected Asha 2000, Ravi 1500, Neha 2000. A CTE is not a permanent table; it improves readability, not necessarily performance. These steps resemble staging, intermediate and mart transformations in dbt.

## Lab 10 — Combine and compare datasets (set operators)

Set operators combine rows from two SELECT results. The queries must return the same number of columns with compatible data types.

~~~sql
SELECT customer_id FROM orders WHERE status = 'COMPLETED'
UNION
SELECT customer_id FROM orders WHERE status = 'PENDING'
ORDER BY customer_id;
~~~

UNION combines and eliminates duplicates. Expected 1, 2, 3.

~~~sql
SELECT customer_id FROM orders WHERE status = 'COMPLETED'
UNION ALL
SELECT customer_id FROM orders WHERE status = 'PENDING'
ORDER BY customer_id;
~~~

UNION ALL keeps duplicate records. Expected 1, 1, 2, 3, 3. Useful for appending batches of data without silently losing legitimate duplicate values.

~~~sql
SELECT customer_id FROM orders WHERE status = 'COMPLETED'
INTERSECT
SELECT customer_id FROM orders WHERE status = 'PENDING';
~~~

INTERSECT returns common values. Expected 3 (Neha has both statuses).

~~~sql
SELECT customer_id FROM customers
MINUS
SELECT customer_id FROM orders;
~~~

MINUS returns distinct values present in the first result but absent from the second. Expected 4. Oracle's MINUS is comparable to EXCEPT in many other SQL platforms. Use case: identify source IDs missing from an independent destination.

**Join versus set operator:** joins usually combine columns horizontally using a matching relationship; set operators combine or compare compatible row sets vertically.

## Lab 11 — Window functions and analytical SQL

### Step 1. Preserve detail rows while calculating totals

~~~sql
SELECT customer_id, SUM(amount) AS completed_total
FROM orders
WHERE status = 'COMPLETED'
GROUP BY customer_id
ORDER BY customer_id;
~~~

Expected three grouped rows. To display the customer total alongside every completed order:

~~~sql
SELECT order_id, customer_id, amount,
       SUM(amount) OVER (PARTITION BY customer_id) AS customer_total
FROM orders
WHERE status = 'COMPLETED'
ORDER BY customer_id, order_id;
~~~

OVER defines an analytic window. PARTITION BY divides the rows into independent windows without collapsing orders into groups.

| Order | Customer | Amount | Customer total |
|---:|---:|---:|---:|
| 101 | 1 | 1200 | 2000 |
| 102 | 1 | 800 | 2000 |
| 103 | 2 | 1500 | 1500 |
| 105 | 3 | 2000 | 2000 |

Use case: show individual transactions next to a customer's total expenditure.

### Step 2. ROW_NUMBER and top records per customer

~~~sql
SELECT order_id, customer_id, amount,
       ROW_NUMBER() OVER (
           PARTITION BY customer_id
           ORDER BY amount DESC, order_id
       ) AS rn
FROM orders
WHERE status = 'COMPLETED'
ORDER BY customer_id, rn;
~~~

ROW_NUMBER generates a unique sequence in each customer window. The secondary order_id makes assignment deterministic for equal amounts.

~~~sql
WITH ranked_orders AS (
    SELECT order_id, customer_id, amount,
           ROW_NUMBER() OVER (
               PARTITION BY customer_id
               ORDER BY amount DESC, order_id
           ) AS rn
    FROM orders
    WHERE status = 'COMPLETED'
)
SELECT order_id, customer_id, amount
FROM ranked_orders
WHERE rn = 1
ORDER BY customer_id;
~~~

Expected 101, 103, 105. The CTE lets us filter on the calculated row number. This pattern also supports source deduplication by ranking versions using their update timestamp and a deterministic tie-breaker.

### Step 3. RANK versus DENSE_RANK

~~~sql
WITH sales AS (
    SELECT customer_id, SUM(amount) AS revenue
    FROM orders
    WHERE status = 'COMPLETED'
    GROUP BY customer_id
)
SELECT customer_id, revenue,
       ROW_NUMBER() OVER (ORDER BY revenue DESC, customer_id) AS row_num,
       RANK() OVER (ORDER BY revenue DESC) AS sales_rank,
       DENSE_RANK() OVER (ORDER BY revenue DESC) AS dense_sales_rank
FROM sales
ORDER BY revenue DESC, customer_id;
~~~

| Customer ID | Revenue | ROW_NUM | RANK | DENSE_RANK |
|---:|---:|---:|---:|---:|
| 1 | 2000 | 1 | 1 | 1 |
| 3 | 2000 | 2 | 1 | 1 |
| 2 | 1500 | 3 | 3 | 2 |

ROW_NUMBER assigns unique positions; RANK gives ties the same rank and leaves gaps; DENSE_RANK gives ties the same rank with no gaps. Use the ranking method that matches the business requirement.

### Step 4. Running revenue

~~~sql
SELECT order_id, order_date, amount,
       SUM(amount) OVER (
           ORDER BY order_date, order_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS running_revenue
FROM orders
WHERE status = 'COMPLETED'
ORDER BY order_date, order_id;
~~~

ROWS BETWEEN defines the window frame. UNBOUNDED PRECEDING begins at the first row; CURRENT ROW ends at the current row. Expected running totals: 1200, 2000, 3500, 5500. This is a cumulative order-level metric; for a daily metric, aggregate by day first.

### Step 5. Previous and subsequent values

~~~sql
SELECT order_id, amount,
       LAG(amount) OVER (ORDER BY order_date, order_id) AS previous_amount,
       LEAD(amount) OVER (ORDER BY order_date, order_id) AS next_amount
FROM orders
WHERE status = 'COMPLETED'
ORDER BY order_date, order_id;
~~~

LAG retrieves the preceding row's value; LEAD retrieves the following row's value. The default offset is one, and the value is NULL when a neighbouring row does not exist.

| Order | Amount | Previous | Next |
|---:|---:|---:|---:|
| 101 | 1200 | NULL | 800 |
| 102 | 800 | 1200 | 1500 |
| 103 | 1500 | 800 | 2000 |
| 105 | 2000 | 1500 | NULL |

Use case: compare daily sales with the previous day or determine time between successive customer events.

## Lab 12 — Views, indexes, permissions and query performance

### Step 1. Create reusable views

Report developers repeatedly query completed orders. Store this reusable query as a view.

~~~sql
CREATE OR REPLACE VIEW v_completed_orders AS
SELECT order_id, customer_id, order_date, amount
FROM orders
WHERE status = 'COMPLETED';

SELECT * FROM v_completed_orders ORDER BY order_id;
~~~

An ordinary view stores a query definition, not a separate copy of its results. CREATE OR REPLACE allows the view definition to be updated. It simplifies access while enforcing consistent filtering. Expected four rows.

~~~sql
CREATE OR REPLACE VIEW v_public_customers AS
SELECT customer_id, customer_name, city
FROM customers;
~~~

This omits email and phone columns. A user granted access to this view, but not the base table, can access the selected attributes without direct access to all customer information.

A materialized view is an alternative that persists calculated results and refreshes them according to a chosen mechanism. It trades storage and refresh costs for faster recurring queries and is not required here.

### Step 2. Demonstrate least-privilege permissions (DCL)

Use a second SSH terminal, leaving your SALES_LAB session open. Connect as SYSTEM:

~~~bash
sudo docker exec -it oracle-free sqlplus system@//localhost:1521/FREEPDB1
~~~

~~~sql
CREATE USER report_lab
IDENTIFIED BY "REPLACE_WITH_A_DIFFERENT_STRONG_PASSWORD";
GRANT CREATE SESSION TO report_lab;
EXIT
~~~

Back in SALES_LAB:

~~~sql
GRANT SELECT ON v_public_customers TO report_lab;
~~~

GRANT permits SELECT on this specific view. In the second SSH terminal:

~~~bash
sudo docker exec -it oracle-free sqlplus report_lab@//localhost:1521/FREEPDB1
~~~

~~~sql
SELECT * FROM sales_lab.v_public_customers;
SELECT * FROM sales_lab.customers;
~~~

The first query succeeds and returns four customers. The second should fail with ORA-00942 (object unavailable to the user), assuming no extra privileges have been assigned. This is an intentional access-control test.

Return to the SALES_LAB session:

~~~sql
REVOKE SELECT ON v_public_customers FROM report_lab;
~~~

REVOKE removes the previously granted object permission. If you run the view query again in the report session, it should now fail. Exit the report session using EXIT ROLLBACK. Keep SALES_LAB open. The reporting user has no object access after revocation.

### Step 3. Explain a query before creating an index

~~~sql
EXPLAIN PLAN FOR
SELECT * FROM orders WHERE customer_id = 2;

SELECT * FROM TABLE(DBMS_XPLAN.DISPLAY());
~~~

SQL is declarative: specify what data you need and Oracle's optimizer chooses an execution strategy. EXPLAIN PLAN records an estimated execution plan. DBMS_XPLAN.DISPLAY formats it for inspection.

If your user cannot explain or display a plan, ask the trainer to confirm PLAN_TABLE and package-access privileges rather than granting DBA.

### Step 4. Create an index

~~~sql
CREATE INDEX idx_orders_customer ON orders(customer_id);

SELECT index_name, table_name
FROM user_indexes
WHERE table_name = 'ORDERS'
ORDER BY index_name;

EXPLAIN PLAN FOR
SELECT * FROM orders WHERE customer_id = 2;

SELECT * FROM TABLE(DBMS_XPLAN.DISPLAY());
~~~

An index is a separate access structure that can help Oracle locate relevant rows without scanning the entire table. The index above supports lookups using customer_id and may benefit related joins and integrity checks. Oracle automatically maintains indexes when relevant records change. Primary key and unique constraints often already have supporting indexes.

| Plan operation | Interpretation |
|---|---|
| TABLE ACCESS FULL | Reads rows through a full table scan |
| INDEX RANGE SCAN | Reads matching entries from an index range |
| TABLE ACCESS BY INDEX ROWID | Fetches table rows identified by an index |
| HASH JOIN / NESTED LOOPS | Different strategies to match rows in joins |
| SORT | Sorts records |

Do not expect an index scan just because you created an index. With six records a full scan may cost less. The plan may therefore remain unchanged. Indexes require storage and increase write maintenance. Real performance validation needs representative data volume and actual runtime measurements.

### Step 5. Write efficient date predicates

~~~sql
SELECT order_id, amount
FROM orders
WHERE order_date >= DATE '2026-12-01'
  AND order_date < DATE '2027-01-01';
~~~

A range predicate may allow a suitable ordinary date index to be used; applying functions to an indexed column can prevent ordinary index access unless the optimizer can transform the expression or a matching function-based index exists. Retrieve only required columns and avoid unnecessary sorting, DISTINCT and joins.

## Lab 13 — Transactions, ACID and recovery

### Scenario

An accidental update should not permanently corrupt the sales database. A transaction groups related changes into a logical unit.

### Step 1. Roll back an accidental update

Confirm SET AUTOCOMMIT OFF and no pending work before starting.

~~~sql
SELECT order_id, amount FROM orders WHERE order_id = 101;
UPDATE orders SET amount = 9999 WHERE order_id = 101;
SELECT order_id, amount FROM orders WHERE order_id = 101;
ROLLBACK;
SELECT order_id, amount FROM orders WHERE order_id = 101;
~~~

Expected 1200 -> 9999 -> 1200. ROLLBACK reverses uncommitted changes. Do not run DDL between the UPDATE and ROLLBACK: Oracle implicitly commits around DDL.

### Step 2. Savepoints

~~~sql
UPDATE orders SET amount = 1300 WHERE order_id = 101;
SAVEPOINT first_change;
UPDATE orders SET amount = 900 WHERE order_id = 102;

ROLLBACK TO first_change;

SELECT order_id, amount
FROM orders
WHERE order_id IN (101,102)
ORDER BY order_id;

ROLLBACK;
~~~

SAVEPOINT marks a position within a transaction. ROLLBACK TO reverses work after that point, leaving prior uncommitted work intact. Expected before final rollback: 101=1300, 102=800. Final ROLLBACK restores 101=1200 too.

### Step 3. Commit a successful business operation (then restore baseline)

~~~sql
UPDATE orders SET status = 'COMPLETED' WHERE order_id = 106;
COMMIT;

SELECT order_id, status FROM orders WHERE order_id = 106;

ROLLBACK;
SELECT order_id, status FROM orders WHERE order_id = 106;
~~~

Both SELECTs show COMPLETED; ordinary rollback cannot undo a committed update. Restore the planned training baseline with a new transaction:

~~~sql
UPDATE orders SET status = 'PENDING' WHERE order_id = 106;
COMMIT;
~~~

### Step 4. Understand concurrent updates (optional guided demonstration)

Open a second SSH terminal and log in as SALES_LAB. Ensure both SQL*Plus sessions use SET AUTOCOMMIT OFF and have no pending work.

**Session A:**

~~~sql
UPDATE orders SET amount = 1400 WHERE order_id = 101;
~~~

Do not commit yet. **Session B:**

~~~sql
UPDATE orders SET amount = 1600 WHERE order_id = 101;
~~~

The second update may wait on the existing row lock. Back in Session A:

~~~sql
ROLLBACK;
~~~

When Session B returns to SQL>, execute:

~~~sql
ROLLBACK;
EXIT ROLLBACK
~~~

Verify in Session A that order 101 remains 1200. This demonstrates why transactions must not be left open indefinitely.

### ACID concepts

| Property | Meaning | Real-world example |
|---|---|---|
| Atomicity | All-or-nothing transaction | Both entries in a transfer succeed or both are reversed |
| Consistency | Valid integrity rules preserved | Order cannot reference a nonexistent customer |
| Isolation | Concurrent transactions controlled | Simultaneous updates managed through locks and isolation guarantees |
| Durability | Committed changes survive failures according to database durability mechanisms | Confirmed order remains stored |

Delta Lake has its own transactional mechanisms, which we will explore in Databricks. Database constraints and application business logic work together to protect consistency.

## Lab 14 — Apply SQL to data engineering

### Step 1. Source extraction

The ingestion pipeline is required to transfer only completed orders for December, not cancelled or pending transactions.

~~~sql
SELECT order_id, customer_id, order_date, amount
FROM orders
WHERE status = 'COMPLETED'
  AND order_date >= DATE '2026-12-01'
  AND order_date < DATE '2027-01-01'
ORDER BY order_id;
~~~

Expected: 101, 102, 103, 105. The same extraction query will later be called through a Python database driver. Not yet necessary: installing Python packages, uploading data to Azure Storage or running Databricks.

### Step 2. Data quality checks

~~~sql
SELECT customer_id, COUNT(*) AS occurrences
FROM customers
GROUP BY customer_id
HAVING COUNT(*) > 1;

SELECT customer_id, customer_name
FROM customers
WHERE email IS NULL;

SELECT order_id, amount
FROM orders
WHERE amount <= 0 OR amount IS NULL;

SELECT o.order_id
FROM orders o
LEFT JOIN customers c ON c.customer_id = o.customer_id
WHERE c.customer_id IS NULL;
~~~

These check duplicates, missing emails, invalid amounts and orphan orders. All four should return no rows for our valid training data. Constraints prevent some errors here, but source CSV/API records or staging tables may contain them. An empty validation result means no violations were detected by the particular rule, not guaranteed business accuracy.

### Step 3. Reconcile source totals

~~~sql
SELECT COUNT(*) AS source_count,
       SUM(amount) AS source_total
FROM orders
WHERE status = 'COMPLETED';
~~~

Expected 4, 5500. These are the control totals for our later destination. A matching row count alone is insufficient because incorrect records can still have the same count.

### Step 4. Simulate a target error without another database

We intentionally simulate an incomplete target dataset using a CTE. Imagine the target contains order IDs 101, 103, 105 and unexpected ID 107 instead of 102.

~~~sql
WITH source_ids AS (
    SELECT order_id FROM orders WHERE status = 'COMPLETED'
),
target_ids AS (
    SELECT 101 AS order_id FROM dual
    UNION ALL SELECT 103 FROM dual
    UNION ALL SELECT 105 FROM dual
    UNION ALL SELECT 107 FROM dual
)
SELECT s.order_id AS source_id, t.order_id AS target_id,
       CASE
           WHEN s.order_id IS NULL THEN 'UNEXPECTED IN TARGET'
           WHEN t.order_id IS NULL THEN 'MISSING FROM TARGET'
           ELSE 'MATCHED'
       END AS reconciliation_status
FROM source_ids s
FULL OUTER JOIN target_ids t ON s.order_id = t.order_id
ORDER BY COALESCE(s.order_id, t.order_id);
~~~

| Source ID | Target ID | Result |
|---:|---:|---|
| 101 | 101 | MATCHED |
| 102 | NULL | MISSING FROM TARGET |
| 103 | 103 | MATCHED |
| 105 | 105 | MATCHED |
| NULL | 107 | UNEXPECTED IN TARGET |

Both sets contain four rows, yet two discrepancies exist. FULL OUTER JOIN is especially useful for this type of unique-key reconciliation. Check for duplicate keys separately before joining real independent datasets.

### Step 5. Understand full versus incremental extraction

Full extraction retrieves all records. Incremental extraction retrieves only changes since a stored checkpoint (for example, an application-maintained updated_at timestamp). Do not add a pretend update timestamp to the training table just to demonstrate correctness; the source must maintain reliable change tracking in a real pipeline. Later modules will cover watermarks, idempotency, updates/deletes and change data capture.

## Lab 15 — Integrated customer analytics challenge

### Business requirement

Generate a report for the marketing team showing every customer, city, completed order count, completed revenue, average order amount, customer spending category and revenue ranking. Include customers who have never purchased.

Try to construct the query in small steps first: LEFT JOIN with status in ON, GROUP BY, aggregates, COALESCE, CTE, CASE, ranking. Then compare with the reference.

~~~sql
WITH customer_metrics AS (
    SELECT c.customer_id, c.customer_name, c.city,
           COUNT(o.order_id) AS completed_orders,
           COALESCE(SUM(o.amount), 0) AS total_revenue,
           COALESCE(AVG(o.amount), 0) AS average_order_value
    FROM customers c
    LEFT JOIN orders o ON c.customer_id = o.customer_id
                      AND o.status = 'COMPLETED'
    GROUP BY c.customer_id, c.customer_name, c.city
)
SELECT customer_id, customer_name, city, completed_orders,
       total_revenue, ROUND(average_order_value, 2) AS avg_order,
       CASE
           WHEN total_revenue >= 2000 THEN 'PREMIUM'
           WHEN total_revenue > 0 THEN 'STANDARD'
           ELSE 'INACTIVE'
       END AS customer_category,
       DENSE_RANK() OVER (ORDER BY total_revenue DESC) AS revenue_rank
FROM customer_metrics
ORDER BY revenue_rank, customer_id;
~~~

ROUND rounds the calculated average to two decimal places. DENSE_RANK handles customers tied on revenue without leaving gaps. The intermediate CTE prevents repeatedly writing the same metric expression.

| Customer | City | Completed | Revenue | Average | Category | Rank |
|---|---|---:|---:|---:|---|---:|
| Asha | Delhi | 2 | 2000 | 1000 | PREMIUM | 1 |
| Neha | Delhi | 1 | 2000 | 2000 | PREMIUM | 1 |
| Ravi | Mumbai | 1 | 1500 | 1500 | STANDARD | 2 |
| Imran | Pune | 0 | 0 | 0 | INACTIVE | 3 |

In this report, zero average order value is an explicit presentation choice for a customer with no completed purchases; NULL may be more appropriate in a real analytical model.

### Logical SQL query processing order

FROM/JOIN -> WHERE -> GROUP BY -> HAVING -> SELECT/analytic result -> ORDER BY -> row limiting. This is the conceptual processing order, not a claim about Oracle's physical execution strategy. It explains why HAVING is used for aggregate filters and why the ranking example uses an outer query to filter a computed window value.

## 3. Participant assessment

Complete without copying the reference SQL:

1. Find customers living in Delhi.
2. Retrieve completed orders worth at least 1000, highest value first.
3. Count all orders in each status.
4. Identify customers who never placed orders, using NOT EXISTS.
5. Calculate completed revenue by city.
6. Find completed transactions above average value using a subquery.
7. Rank each customer's orders by amount.
8. Detect duplicate source customer IDs and missing emails.
9. Explain why COUNT(*) differs from COUNT(o.order_id) after a LEFT JOIN.
10. Explain why an index may not be selected for our small dataset.
11. Explain what makes ROLLBACK ineffective after COMMIT.
12. Explain how a source and target can have equal counts but different records.

Expected key outcomes: Delhi Asha/Neha; high completed orders 105/103/101; status counts 1 cancelled, 4 completed, 1 pending; no-order customer Imran; Delhi revenue 4000 and Mumbai 1500; above-average orders 103/105; no duplicate primary IDs or missing emails.

## 4. Troubleshooting reference

| Symptom | Investigation / action |
|---|---|
| Azure subscription has no active credit or deployment is denied | Check subscription status, remaining credit, regional/family quota, size and policy. Ask trainer for an approved alternative; do not upgrade or bypass restrictions. |
| VM size unavailable | Select an approved region or comparable 8 GiB x64 size; check quota first. |
| SSH connection timeout | Verify VM Running state, current public IP, restricted NSG source address, port 22 and local network connectivity. |
| SSH Permission denied (publickey) | Check username, correct downloaded key, and private-key file permissions; do not share the key. On Windows, review file Security permissions if OpenSSH rejects a broadly readable key. |
| Docker permission denied | Prefix Docker commands with sudo and confirm service status. Do not loosen permissions on the Docker socket. |
| Docker service unavailable | Run sudo systemctl status docker; check service startup errors before retrying. |
| Oracle image download fails | Check DNS/internet connectivity, available disk space (df -h), registry availability and official Oracle instructions. |
| Container name already exists | Run sudo docker ps -a; if this is your existing lab database, use sudo docker start oracle-free, not a second container or volume deletion. |
| Container exits or keeps restarting | Run sudo docker logs --tail 100 oracle-free, sudo docker stats --no-stream if running, free -h and df -h /. Check memory, password validation, disk capacity and image compatibility. |
| ORA-12514 or ORA-12541 | Verify database readiness, container status, listener and service FREEPDB1; wait for initialisation. Do not publish 1521 to fix this. |
| ORA-01017 | Confirm database username/password and service; Linux and Oracle users are distinct. |
| ORA-65096 during CREATE USER | SHOW CON_NAME; connect to FREEPDB1, not the root service FREE. |
| ORA-01031 | Insufficient privilege. Verify SHOW USER and ask trainer for the required specific grant, not DBA access. |
| ORA-00942 | Confirm schema/table name and privileges; expected for the REPORT_LAB denied-access test. |
| ORA-00955 | Object already exists. Inspect existing objects and data; continue from verified checkpoint rather than recreating completed labs. |
| ORA-00001 | Duplicate primary key/unique value. Check existing row; expected in the deliberate constraint test. |
| ORA-02291 / ORA-02290 | Parent row absent or check constraint violation. Verify source data. |
| ORA-00979 | Non-aggregate selected expression is missing from GROUP BY. Group by every required non-aggregated attribute. |
| Unexpected join duplicates | Check key uniqueness, cardinality and join predicates. Do not add DISTINCT blindly. |
| Query wait during transaction | Check other open SQL sessions and pending transactions; commit or roll back your own transaction as appropriate. |
| SQL*Plus shows numbered continuation lines | Complete the statement with a semicolon, or cancel the unfinished entry with Ctrl+C. SHOW/SET commands do not use SQL terminators. |

Useful diagnostics (Linux shell, not SQL>):

~~~bash
sudo systemctl status docker --no-pager
sudo docker ps -a
sudo docker logs --tail 100 oracle-free
sudo docker volume ls
free -h
df -h /
~~~

--tail displays the most recent log lines, --no-pager prevents an interactive pager for systemctl output, and docker ps -a includes stopped containers. Do not share logs containing secrets. Do not run volume prune, system prune, DROP TABLE or delete the resource group to troubleshoot a recoverable error.

## 5. Save the lab state and control Azure costs

### Final database checkpoint

In the SALES_LAB SQL session execute:

~~~sql
SELECT COUNT(*) AS customers_count FROM customers;
SELECT COUNT(*) AS orders_count FROM orders;
SELECT COUNT(*) AS completed_count, SUM(amount) AS revenue
FROM orders WHERE status = 'COMPLETED';
SELECT order_id, status FROM orders WHERE order_id = 106;
SELECT table_name FROM user_tables ORDER BY table_name;
COMMIT;
EXIT ROLLBACK
~~~

Expected customers 4, orders 6, completed orders 4, revenue 5500, order 106 PENDING. CUSTOMERS and ORDERS exist; Oracle may also have created helper objects during the execution plan exercise. Save your query output or screenshots without credentials.

### If continuing immediately to Module 2

Leave the VM running and Oracle container active. Reconnect as SALES_LAB whenever necessary.

### When stopping for the day

1. Exit all SQL sessions after explicitly committing or rolling back intended work.
2. Gracefully stop Oracle (allow time for database shutdown):

~~~bash
sudo docker stop -t 120 oracle-free
sudo docker ps -a
~~~

`-t 120` allows a shutdown grace period of up to 120 seconds before Docker forcibly stops the container. The database volume continues to hold records. Do not remove it.

3. Exit SSH using `exit`.
4. In Azure Portal, open **vm-data-training**, select **Stop**, confirm, and wait until status is **Stopped (deallocated)**. Simply powering off Linux is not sufficient to guarantee Azure has deallocated compute.
5. Review cost and remaining credit. Enable the VM's auto-shutdown option for the trainer-approved end-of-day time (verify the time zone). Continue monitoring disks and networking costs.

### Resume the next session

1. Start the same VM in Azure Portal and check its current public IP.
2. Connect over SSH using the same private key. If your own IP changed, update the restricted SSH rule.

~~~bash
sudo docker start oracle-free
sudo docker logs --tail 30 oracle-free
sudo docker exec -it oracle-free sqlplus sales_lab@//localhost:1521/FREEPDB1
~~~

Wait for readiness before connecting if the database has just started.

~~~sql
SELECT COUNT(*) FROM customers;
SELECT COUNT(*) FROM orders;
~~~

Expected 4 and 6. This confirms persistence across restarts.

### Final cleanup (after all three training days, not now)

When the trainer confirms that no resources, data or artifacts are needed, export any required results and delete the dedicated training resource group via Azure Portal. This is destructive: it can remove the VM, disk, network and any other training resources in the group. Do not delete unrelated subscriptions or resource groups. Confirm the group is gone and review remaining resources and cost. Retain only what your trainer instructs you to retain.

## 6. What you have built and what comes next

You have a running Oracle source system, a dedicated training schema, two related tables, validation constraints, SQL views, an index, and a verified sales dataset. The same environment will be reused for PL/SQL programming and later Python extraction.

| Module 1 concept | Later data engineering application |
|---|---|
| Keys and constraints | Data validation and relational modelling |
| SELECT and filtering | Source extraction |
| Joins and aggregations | PySpark transformations and dbt models |
| CASE, CTE, window functions | Business rules, analytics and deduplication |
| Views | Reusable transformations and controlled access |
| Transactions | Consistency concepts and Delta Lake |
| Reconciliation | Source-to-target data quality gates |

## 7. Official references

- [Azure free-account services and trial credit](https://learn.microsoft.com/azure/cost-management-billing/manage/create-free-services)
- [Avoid charges with an Azure free account](https://learn.microsoft.com/azure/cost-management-billing/manage/avoid-charges-free-account)
- [Create an Ubuntu VM in Azure Portal](https://learn.microsoft.com/azure/virtual-machines/linux/quick-create-portal)
- [Azure Linux VM SSH connection](https://learn.microsoft.com/azure/virtual-machines/linux-vm-connect)
- [Install Docker Engine on Ubuntu](https://docs.docker.com/engine/install/ubuntu/)
- [Oracle AI Database Free quick-start](https://www.oracle.com/database/free/get-started/)
- [Oracle Database container image configuration](https://github.com/oracle/docker-images/tree/main/OracleDatabase/SingleInstance)
- [Oracle SQL Language Reference](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/)
- [Oracle execution plans and DBMS_XPLAN](https://docs.oracle.com/en/database/oracle/oracle-database/26/tgsql/generating-and-displaying-execution-plans.html)
- [Oracle COMMIT and implicit DDL commits](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/COMMIT.html)

The Azure offer, available VM sizes and container image tags can change. The trainer should verify quota/credit and run the lab once on the same approved environment before participants use it.
