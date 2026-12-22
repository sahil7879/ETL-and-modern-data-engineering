# Module 2 — PL/SQL and Database Programming

**Modern Data Engineering | Day 1 | Participant Lab Guide**

## 1. Lab overview

In Module 1, we created a retail company's Oracle database, queried customer orders, calculated revenue and identified data quality problems using SQL. In this module, the same company needs to automate these operations and enforce business rules every time an order is processed.

Imagine a new sales order arrives from another system. The database must validate its amount, verify that its customer exists, reject duplicates, store the valid order, and communicate failures to the application. Repeating these steps manually for every order is not practical. We will build reusable database-side programs using Oracle PL/SQL.

### Learning objectives

- Understand SQL versus procedural SQL and how Oracle executes PL/SQL.
- Write anonymous PL/SQL blocks, declare variables and constants, and use database-derived data types.
- Apply conditional logic, loops and cursors to process records.
- Handle expected errors and propagate unexpected errors.
- Develop stored procedures and functions with parameters and return values.
- Understand package specifications, package bodies, database triggers and transaction boundaries.
- Compare set-based SQL, row-by-row processing and bulk operations.
- Build a database-side order validation and ingestion workflow that can later be migrated to Python, Spark or dbt.

### Infrastructure and cost control

Reuse the **same participant-owned Azure free-trial VM and Oracle Database Free container** created in Module 1. No additional VM, Databricks workspace, Azure database service, storage account or paid software is required.

| Component | Existing configuration |
|---|---|
| Azure resource group | rg-modern-data-training |
| Azure VM | vm-data-training, Ubuntu 24.04 LTS |
| Docker container | oracle-free |
| Persistent volume | oracle-data |
| Oracle database service | FREEPDB1 |
| Database schema/user | SALES_LAB |
| SQL client | SQL*Plus, already available in the container |

The VM uses trial credit unless its usage qualifies for a free-service allowance. Verify that the subscription is active and has enough credit. Do not upgrade to a paid subscription or open the database listener to the internet.

**Prerequisite:** finish Module 1 (especially the VM, Oracle installation, SALES_LAB schema and seed dataset). Do not run the Module 1 CREATE TABLE or INSERT commands again if the objects already exist.

### Our continuing retail scenario

~~~text
Source order / inbound batch
          |
          v
PL/SQL validation logic
  - Required fields
  - Customer existence
  - Positive amount
  - Valid status
  - Unique order ID
          |
          +------------------> Reject / report invalid record
          |
          v
Oracle ORDERS table
          |
          v
Revenue calculation, status audit and ETL extraction
~~~

Every new exercise builds on this scenario. Unless explicitly instructed otherwise, keep the existing customers and orders unchanged. Temporary transaction experiments are rolled back so later modules retain their expected input.

## Lab 1 — Resume the database and verify the baseline

### Scenario

You are joining the second lab session. Before deploying business logic, verify that the database is running and the expected source data still exists.

### Step 1. Start and connect to the existing VM

If you stopped the VM after Module 1, open Azure Portal, locate vm-data-training, and select Start. Check its current public IP; the address may have changed. Use the existing SSH key and restricted SSH network rule from Module 1.

From Windows PowerShell (replace the IP placeholder and key path):

~~~powershell
ssh -i "$HOME\Downloads\data-training-key.pem" azureuser@<PUBLIC_IP>
~~~

For Linux/macOS:

~~~bash
ssh -i ~/Downloads/data-training-key.pem azureuser@<PUBLIC_IP>
~~~

SSH connects your laptop to the Azure Linux host. The private key authenticates your Linux account; it is not the Oracle database password.

On the VM:

~~~bash
sudo docker ps -a
sudo docker start oracle-free
sudo docker logs --tail 30 oracle-free
~~~

docker ps -a shows both running and stopped containers. docker start resumes the existing container with its persistent volume. If it is already running, proceed. The logs help confirm database startup. Wait for readiness rather than immediately creating another container.

### Step 2. Open SQL*Plus

~~~bash
sudo docker exec -it oracle-free sqlplus sales_lab@//localhost:1521/FREEPDB1
~~~

Enter the SALES_LAB password when prompted, not the Linux password or administrative SYSTEM password.

At the SQL> prompt:

~~~sql
SHOW USER
SHOW CON_NAME
SET AUTOCOMMIT OFF
SET SERVEROUTPUT ON SIZE UNLIMITED
SET LINESIZE 180
SET PAGESIZE 50
SET NULL <NULL>
~~~

| SQL*Plus command | Explanation |
|---|---|
| SHOW USER | Confirms the currently authenticated user |
| SHOW CON_NAME | Confirms the PDB where your schema exists |
| SET AUTOCOMMIT OFF | Ensures that DML is not automatically committed |
| SET SERVEROUTPUT ON SIZE UNLIMITED | Allows SQL*Plus to display buffered messages from DBMS_OUTPUT |
| SET LINESIZE / PAGESIZE | Changes console formatting |
| SET NULL | Makes missing values visible in results |

DBMS_OUTPUT is for interactive messages and debugging; it is not a durable production logging system. Output from a block is normally displayed after the block finishes, not streamed continuously as it runs.

### Step 3. Check the data

~~~sql
SELECT COUNT(*) AS customer_count FROM customers;
SELECT COUNT(*) AS order_count FROM orders;
SELECT COUNT(*) AS completed_orders, SUM(amount) AS revenue
FROM orders
WHERE status = 'COMPLETED';

SELECT order_id, customer_id, amount, status
FROM orders
ORDER BY order_id;
~~~

| Order ID | Customer ID | Amount | Status |
|---:|---:|---:|---|
| 101 | 1 | 1200 | COMPLETED |
| 102 | 1 | 800 | COMPLETED |
| 103 | 2 | 1500 | COMPLETED |
| 104 | 2 | 600 | CANCELLED |
| 105 | 3 | 2000 | COMPLETED |
| 106 | 3 | 500 | PENDING |

Expected: 4 customers, 6 orders and 4 completed orders with revenue 5500. Customer 4, Imran, has no orders.

The SALES_LAB user was granted CREATE PROCEDURE and CREATE TRIGGER in Module 1. CREATE PROCEDURE also permits creating standalone functions and packages in one's own schema. If a privilege is absent, ask the trainer to grant the specific missing privilege as SYSTEM in FREEPDB1, rather than granting DBA access.

**Checkpoint:** connected as SALES_LAB, FREEPDB1, baseline correct and server output enabled.

## Lab 2 — Introduction to PL/SQL and anonymous blocks

### Scenario

The sales manager requests a program that retrieves total completed revenue, compares it to a target, and displays a meaningful result. SQL can calculate the revenue; PL/SQL can also run procedural logic around SQL.

### SQL versus PL/SQL

| SQL | PL/SQL |
|---|---|
| Structured Query Language | Oracle's procedural extension to SQL |
| Describes the result or data operation | Organises SQL and procedural statements into a program |
| SELECT, INSERT, UPDATE, DELETE | Variables, IF, loops, procedures, exceptions |
| Excellent for set-based transformations | Useful for database-side business workflows |

PL/SQL is Oracle-specific. PostgreSQL provides PL/pgSQL and SQL Server provides T-SQL, which have similar purposes but different syntax.

### PL/SQL execution architecture

~~~text
Client (SQL*Plus or application)
             |
             | Submit PL/SQL block
             v
Oracle PL/SQL engine
     |  Runs variables, IF, loops, procedures
     |
     +-- SQL statement --> SQL engine --> Database tables
     |                        |
     <-------- SQL result ----+
             |
             v
Client receives result / error / buffered output
~~~

Both engines run inside Oracle. A PL/SQL program can call SQL statements without repeatedly sending separate network requests from an external application. However, repeatedly switching between PL/SQL and SQL for every row can introduce overhead; use set-based SQL when possible.

### Step 1. Your first PL/SQL block

~~~sql
BEGIN
    DBMS_OUTPUT.PUT_LINE('Hello from Oracle PL/SQL');
END;
/
~~~

Expected:

~~~text
Hello from Oracle PL/SQL
PL/SQL procedure successfully completed.
~~~

| Statement | Meaning |
|---|---|
| BEGIN | Starts the executable section |
| DBMS_OUTPUT | Oracle-supplied package for buffered diagnostic messages |
| PUT_LINE | Writes a line of output into that buffer |
| END; | Ends the block |
| / | SQL*Plus command on a separate line that submits the buffered PL/SQL unit for execution |

An anonymous block is not stored as a named database object. It runs when submitted. For SQL statements such as SELECT, a semicolon is sufficient; do not add a second slash after every ordinary SQL statement because SQL*Plus can execute the buffer again.

### Step 2. Understand block structure

~~~sql
DECLARE
    v_message VARCHAR2(100) := 'Retail sales processing started';
BEGIN
    DBMS_OUTPUT.PUT_LINE(v_message);
EXCEPTION
    WHEN OTHERS THEN
        DBMS_OUTPUT.PUT_LINE('Unexpected error: ' || SQLERRM);
        RAISE;
END;
/
~~~

DECLARE is optional and introduces local variables, constants, cursors and exceptions. BEGIN is mandatory. EXCEPTION is optional and defines handlers for runtime errors in that block's executable section. END terminates the block. The concatenation operator || joins strings; RAISE rethrows the original exception rather than silently hiding it.

Expected: Retail sales processing started. No exception should occur.

## Lab 3 — Variables, constants, data types and SQL results

### Step 1. Declare variables and calculate a value

The company wants to calculate an illustrative 10% promotional discount for a 1200 order. This does not change any stored sales record.

~~~sql
DECLARE
    v_amount        NUMBER(10,2) := 1200;
    c_discount_rate CONSTANT NUMBER := 0.10;
    v_discount      NUMBER(10,2);
    v_final_amount  NUMBER(10,2);
BEGIN
    v_discount := v_amount * c_discount_rate;
    v_final_amount := v_amount - v_discount;

    DBMS_OUTPUT.PUT_LINE('Original amount: ' || v_amount);
    DBMS_OUTPUT.PUT_LINE('Discount: ' || v_discount);
    DBMS_OUTPUT.PUT_LINE('Final amount: ' || v_final_amount);
END;
/
~~~

Expected: original amount 1200, discount 120, final amount 1080.

| Syntax | Meaning |
|---|---|
| v_amount | A local variable whose value can change |
| CONSTANT | A named value that cannot be reassigned |
| NUMBER(10,2) | Fixed-precision decimal numeric variable |
| := | Assignment, unlike = which compares values in a condition |
| * and - | Arithmetic operators |

### Common data types

| Type | Example use |
|---|---|
| NUMBER | Amounts, identifiers |
| PLS_INTEGER | Integer counters and loop variables |
| VARCHAR2 | Names, statuses and messages |
| DATE | Business dates and times |
| TIMESTAMP | Higher-precision times |
| BOOLEAN | PL/SQL TRUE, FALSE or NULL |
| %TYPE | Derive a variable's data type from a column or variable |
| %ROWTYPE | Declare a record with fields corresponding to a table or cursor row |

PL/SQL BOOLEAN can be used to make decisions within programs. SQL support for BOOLEAN differs across database versions and products; our SQL tables use portable training status strings.

### Step 2. Retrieve one row into variables

~~~sql
DECLARE
    v_order_id orders.order_id%TYPE := 101;
    v_amount   orders.amount%TYPE;
    v_status   orders.status%TYPE;
BEGIN
    SELECT amount, status
    INTO v_amount, v_status
    FROM orders
    WHERE order_id = v_order_id;

    DBMS_OUTPUT.PUT_LINE('Order: ' || v_order_id);
    DBMS_OUTPUT.PUT_LINE('Amount: ' || v_amount);
    DBMS_OUTPUT.PUT_LINE('Status: ' || v_status);
END;
/
~~~

Expected: order 101, amount 1200, status COMPLETED.

- SELECT INTO retrieves a single result row and assigns its fields to local variables in the corresponding order.
- Column%TYPE derives the variable's type from the table column. It helps keep code compatible with schema changes, but does not copy a column's default value or all its constraints.
- Standard SELECT INTO must return exactly one row: zero rows raises NO_DATA_FOUND; more than one raises TOO_MANY_ROWS.

### Step 3. Use a complete row with %ROWTYPE

~~~sql
DECLARE
    v_order orders%ROWTYPE;
BEGIN
    SELECT *
    INTO v_order
    FROM orders
    WHERE order_id = 103;

    DBMS_OUTPUT.PUT_LINE('Order ' || v_order.order_id);
    DBMS_OUTPUT.PUT_LINE('Customer ' || v_order.customer_id);
    DBMS_OUTPUT.PUT_LINE('Amount ' || v_order.amount);
    DBMS_OUTPUT.PUT_LINE('Date ' ||
        TO_CHAR(v_order.order_date, 'YYYY-MM-DD'));
END;
/
~~~

Expected 103, customer 2, amount 1500, 2026-12-03. Dot notation accesses an individual record field; TO_CHAR formats the date as a string.

### Step 4. Use SQL aggregation in PL/SQL

~~~sql
DECLARE
    v_count   PLS_INTEGER;
    v_revenue NUMBER;
BEGIN
    SELECT COUNT(*), COALESCE(SUM(amount), 0)
    INTO v_count, v_revenue
    FROM orders
    WHERE status = 'COMPLETED';

    DBMS_OUTPUT.PUT_LINE('Completed orders: ' || v_count);
    DBMS_OUTPUT.PUT_LINE('Revenue: ' || v_revenue);
END;
/
~~~

Expected: completed orders 4 and revenue 5500. A single aggregate query without GROUP BY returns one row even when no source rows match; COUNT returns zero and SUM may return NULL, hence COALESCE.

## Lab 4 — Conditional decisions

### Step 1. IF, ELSIF and ELSE

Business rule: completed orders worth 1500 or more are HIGH-value, orders worth at least 1000 are MEDIUM, and others are LOW.

~~~sql
DECLARE
    v_order_id NUMBER := 103;
    v_amount   orders.amount%TYPE;
    v_category VARCHAR2(20);
BEGIN
    SELECT amount INTO v_amount
    FROM orders WHERE order_id = v_order_id;

    IF v_amount >= 1500 THEN
        v_category := 'HIGH';
    ELSIF v_amount >= 1000 THEN
        v_category := 'MEDIUM';
    ELSE
        v_category := 'LOW';
    END IF;

    DBMS_OUTPUT.PUT_LINE('Order ' || v_order_id ||
        ' is ' || v_category);
END;
/
~~~

Expected: Order 103 is HIGH. Change v_order_id to 101 and execute again: MEDIUM. Change it to 102: LOW. ELSIF checks the next condition only when the preceding condition is not true. END IF closes the structure.

### Step 2. CASE for business-status routing

~~~sql
DECLARE
    v_status orders.status%TYPE;
BEGIN
    SELECT status INTO v_status
    FROM orders WHERE order_id = 106;

    CASE v_status
        WHEN 'COMPLETED' THEN
            DBMS_OUTPUT.PUT_LINE('Include in completed revenue');
        WHEN 'PENDING' THEN
            DBMS_OUTPUT.PUT_LINE('Send to operations review');
        WHEN 'CANCELLED' THEN
            DBMS_OUTPUT.PUT_LINE('Exclude from completed revenue');
        ELSE
            DBMS_OUTPUT.PUT_LINE('Investigate unknown status');
    END CASE;
END;
/
~~~

Expected: Send to operations review. CASE statements are useful for discrete values; IF statements are usually easier for numeric ranges and compound conditions.

For a report that categorises all rows, a SQL CASE expression from Module 1 is preferable to looping through rows in PL/SQL. Use procedural conditions when later actions depend on a decision.

## Lab 5 — Iterative processing with loops

### Step 1. FOR loop

Scenario: a small test program simulates five batch attempts.

~~~sql
BEGIN
    FOR i IN 1 .. 5 LOOP
        DBMS_OUTPUT.PUT_LINE('Processing batch ' || i);
    END LOOP;
END;
/
~~~

Expected lines Processing batch 1 through 5. FOR creates a loop counter automatically; the range 1 .. 5 is inclusive. The counter is local to the loop.

### Step 2. WHILE loop

Scenario: a pipeline performs a limited number of simulated retry attempts. This example prints messages; it does not actually retry a failed database operation.

~~~sql
DECLARE
    v_attempt PLS_INTEGER := 1;
    c_max_attempts CONSTANT PLS_INTEGER := 3;
BEGIN
    WHILE v_attempt <= c_max_attempts LOOP
        DBMS_OUTPUT.PUT_LINE('Attempt ' || v_attempt);
        v_attempt := v_attempt + 1;
    END LOOP;
END;
/
~~~

Expected attempts 1, 2, 3. WHILE evaluates a condition before each iteration; forgetting to change the counter can cause an infinite loop.

### Step 3. Basic LOOP and EXIT WHEN

~~~sql
DECLARE
    v_batch PLS_INTEGER := 1;
BEGIN
    LOOP
        DBMS_OUTPUT.PUT_LINE('Batch ' || v_batch);
        v_batch := v_batch + 1;
        EXIT WHEN v_batch > 3;
    END LOOP;
END;
/
~~~

Expected batch 1, 2, 3. A basic LOOP needs an explicit exit condition. This pattern prepares us for manual cursor fetching. Loops are appropriate when each iteration needs its own procedural action; they should not replace efficient SQL aggregations.

## Lab 6 — Cursors and row-by-row processing

### Scenario

The reviewer must produce a separate validation message for every completed order. SELECT INTO is not suitable for four result rows. Cursors let PL/SQL process a result set row by row.

### Step 1. Implicit cursor and SQL%ROWCOUNT

Oracle creates an implicit cursor when executing DML or a scalar SELECT INTO. Cursor attributes can report the outcome of the most recent applicable SQL statement.

~~~sql
DECLARE
    v_rows PLS_INTEGER;
BEGIN
    UPDATE orders
    SET status = 'COMPLETED'
    WHERE order_id = 106 AND status = 'PENDING';

    v_rows := SQL%ROWCOUNT;
    DBMS_OUTPUT.PUT_LINE('Rows updated: ' || v_rows);

    ROLLBACK;
END;
/
~~~

Expected rows updated 1; order 106 remains PENDING after the block. SQL%ROWCOUNT gives the rows affected by the preceding SQL statement, so capture it before issuing another SQL statement. SQL%FOUND and SQL%NOTFOUND describe whether that SQL operation affected/fetched rows. Here rollback is intentional and assumes no other pending work.

### Step 2. Explicit cursor: OPEN, FETCH, CLOSE

~~~sql
DECLARE
    CURSOR c_orders IS
        SELECT order_id, customer_id, amount
        FROM orders
        WHERE status = 'COMPLETED'
        ORDER BY order_id;

    v_order c_orders%ROWTYPE;
    v_processed PLS_INTEGER := 0;
BEGIN
    OPEN c_orders;
    LOOP
        FETCH c_orders INTO v_order;
        EXIT WHEN c_orders%NOTFOUND;

        DBMS_OUTPUT.PUT_LINE('Order ' || v_order.order_id ||
            ', customer ' || v_order.customer_id ||
            ', amount ' || v_order.amount);
        v_processed := v_processed + 1;
    END LOOP;
    CLOSE c_orders;

    DBMS_OUTPUT.PUT_LINE('Processed: ' || v_processed);
EXCEPTION
    WHEN OTHERS THEN
        IF c_orders%ISOPEN THEN
            CLOSE c_orders;
        END IF;
        RAISE;
END;
/
~~~

Expected order IDs 101, 102, 103, 105 and processed count 4.

| Cursor operation | Meaning |
|---|---|
| CURSOR ... IS SELECT | Defines the result-set query |
| OPEN | Opens the cursor and prepares its result set |
| FETCH ... INTO | Retrieves the next row |
| %NOTFOUND | Becomes true after a fetch finds no more rows |
| %ROWCOUNT | Number of rows fetched so far from the open cursor |
| %ISOPEN | Indicates whether a cursor is open |
| CLOSE | Releases cursor resources |

Place EXIT WHEN immediately after FETCH, before processing the row, to avoid accidentally processing an invalid or previous value.

### Step 3. Cursor FOR loop

~~~sql
BEGIN
    FOR r IN (
        SELECT order_id, amount
        FROM orders
        WHERE status = 'COMPLETED'
        ORDER BY order_id
    ) LOOP
        DBMS_OUTPUT.PUT_LINE(
            'Order ' || r.order_id || ', amount ' || r.amount
        );
    END LOOP;
END;
/
~~~

The cursor FOR loop opens, fetches and closes automatically, including normal exit and exception cleanup. This is usually simpler than a manually managed cursor.

### Step 4. Parameterised cursor

Scenario: process completed orders for a particular customer without writing a different cursor for each customer.

~~~sql
DECLARE
    CURSOR c_customer_orders(p_customer_id NUMBER) IS
        SELECT order_id, amount
        FROM orders
        WHERE customer_id = p_customer_id
          AND status = 'COMPLETED'
        ORDER BY order_id;

    v_total NUMBER := 0;
BEGIN
    FOR r IN c_customer_orders(1) LOOP
        v_total := v_total + r.amount;
        DBMS_OUTPUT.PUT_LINE('Order ' || r.order_id);
    END LOOP;
    DBMS_OUTPUT.PUT_LINE('Total: ' || v_total);
END;
/
~~~

Expected orders 101 and 102, total 2000. Replace 1 with 4: no order messages, total 0. The parameter makes the cursor reusable. For calculating totals alone, use one SQL SUM rather than a cursor.

## Lab 7 — Exception handling and error propagation

### Scenario

Orders may be missing, duplicate or invalid. A reliable program must distinguish expected business failures from unexpected system errors.

### Step 1. Handle NO_DATA_FOUND

~~~sql
DECLARE
    v_amount orders.amount%TYPE;
BEGIN
    SELECT amount INTO v_amount
    FROM orders
    WHERE order_id = 999;

    DBMS_OUTPUT.PUT_LINE('Amount: ' || v_amount);
EXCEPTION
    WHEN NO_DATA_FOUND THEN
        DBMS_OUTPUT.PUT_LINE('Requested order does not exist.');
END;
/
~~~

Expected: Requested order does not exist. The normal executable path stops at the failed SELECT. Control transfers to the matching exception handler; the skipped PUT_LINE is not resumed.

### Step 2. Handle TOO_MANY_ROWS

~~~sql
DECLARE
    v_amount orders.amount%TYPE;
BEGIN
    SELECT amount INTO v_amount
    FROM orders
    WHERE customer_id = 1;

    DBMS_OUTPUT.PUT_LINE(v_amount);
EXCEPTION
    WHEN TOO_MANY_ROWS THEN
        DBMS_OUTPUT.PUT_LINE('Expected one order, found multiple.');
END;
/
~~~

Expected: Expected one order, found multiple. The requirement is ambiguous because customer 1 has two orders. Correct it by selecting a unique order ID, aggregating, or iterating through a cursor according to the business requirement. Do not arbitrarily take the first row to conceal a logic error.

### Step 3. Raise a named business exception

~~~sql
DECLARE
    v_amount NUMBER := -100;
    e_invalid_amount EXCEPTION;
BEGIN
    IF v_amount IS NULL OR v_amount <= 0 THEN
        RAISE e_invalid_amount;
    END IF;
    DBMS_OUTPUT.PUT_LINE('Amount accepted');
EXCEPTION
    WHEN e_invalid_amount THEN
        DBMS_OUTPUT.PUT_LINE('Rejected: amount must be positive.');
END;
/
~~~

EXCEPTION declares a local exception; RAISE explicitly transfers control to the matching handler. Expected rejection message.

### Step 4. Return a real error to the application

~~~sql
DECLARE
    v_amount NUMBER := -100;
BEGIN
    IF v_amount IS NULL OR v_amount <= 0 THEN
        RAISE_APPLICATION_ERROR(-20001, 'Amount must be positive');
    END IF;
END;
/
~~~

Expected ORA-20001. This is an intentional failed block. RAISE_APPLICATION_ERROR allows application-defined Oracle error numbers from -20000 through -20999. An external application or scheduler can detect the failure and decide whether to reject the input, retry, or alert an operator.

### Step 5. Diagnose and preserve an unexpected failure

~~~sql
DECLARE
    v_numerator NUMBER := 100;
    v_divisor   NUMBER := 0;
    v_result    NUMBER;
BEGIN
    v_result := v_numerator / v_divisor;
    DBMS_OUTPUT.PUT_LINE(v_result);
EXCEPTION
    WHEN OTHERS THEN
        DBMS_OUTPUT.PUT_LINE('Code: ' || SQLCODE);
        DBMS_OUTPUT.PUT_LINE('Message: ' || SQLERRM);
        DBMS_OUTPUT.PUT_LINE(DBMS_UTILITY.FORMAT_ERROR_BACKTRACE);
        RAISE;
END;
/
~~~

Expected diagnostic output and ORA-01476 (divisor is equal to zero). SQLCODE gives the error code; SQLERRM gives its message; FORMAT_ERROR_BACKTRACE identifies the originating line; bare RAISE rethrows the current exception. WHEN OTHERS must appear last and should not silently swallow unexpected failures. Do not use diagnostic messages to expose passwords or sensitive customer data.

### Common exception mapping

| Exception / error | Meaning |
|---|---|
| NO_DATA_FOUND | Single-row query returned nothing |
| TOO_MANY_ROWS | Single-row query returned multiple rows |
| DUP_VAL_ON_INDEX / ORA-00001 | Unique constraint violated |
| ZERO_DIVIDE / ORA-01476 | Division by zero |
| VALUE_ERROR / ORA-06502 | Conversion, size or arithmetic problem in PL/SQL |
| ORA-02291 | Referenced parent record does not exist |
| ORA-02290 | Check constraint violated |
| ORA-20000 through ORA-20999 | Application-defined error |

An exception handler alone is not a transaction policy. The application must explicitly decide what work to commit, roll back or retry. We will establish the caller as the transaction owner.

## Lab 8 — Stored procedures and parameters

### Scenario

Many systems submit new orders. Instead of duplicating the validation logic in every integration, the retail company exposes a reusable database procedure.

An anonymous block runs once. A stored procedure is compiled and stored as a named schema object, so clients can invoke it repeatedly. A procedure can accept inputs, return output parameters and perform business operations.

### Step 1. Create a simple procedure

~~~sql
CREATE OR REPLACE PROCEDURE show_order_details (
    p_order_id IN orders.order_id%TYPE
) AUTHID DEFINER
IS
    v_order orders%ROWTYPE;
BEGIN
    SELECT * INTO v_order
    FROM orders
    WHERE order_id = p_order_id;

    DBMS_OUTPUT.PUT_LINE('Order ' || v_order.order_id ||
        ', amount ' || v_order.amount ||
        ', status ' || v_order.status);
EXCEPTION
    WHEN NO_DATA_FOUND THEN
        RAISE_APPLICATION_ERROR(-20010, 'Order not found');
END;
/
SHOW ERRORS PROCEDURE show_order_details
~~~

| Syntax | Explanation |
|---|---|
| CREATE OR REPLACE PROCEDURE | Creates or updates a stored program |
| p_order_id | Named input parameter (p_ prefix distinguishes parameters from local variables) |
| IN | Caller supplies a value; the procedure reads it |
| AUTHID DEFINER | Runs its SQL privilege checks under the defining schema's context by default |
| IS | Begins declarations and the implementation |
| SHOW ERRORS | SQL*Plus command displaying compilation errors |

The procedure compiles without executing its SELECT. SHOW ERRORS should report no errors; do not continue if it has compilation errors.

### Step 2. Execute the procedure

~~~sql
EXEC show_order_details(101)

BEGIN
    show_order_details(p_order_id => 105);
END;
/
~~~

Expected order 101, amount 1200, COMPLETED; then order 105, amount 2000, COMPLETED. EXEC is SQL*Plus shorthand for invoking a PL/SQL statement. Named notation (=>) identifies a parameter explicitly.

~~~sql
EXEC show_order_details(999)
~~~

Expected ORA-20010: Order not found. The procedure communicates an actual business failure rather than merely displaying a message and returning success.

### Step 3. Return information with OUT parameters

~~~sql
CREATE OR REPLACE PROCEDURE get_sales_summary (
    p_order_count OUT NUMBER,
    p_revenue     OUT NUMBER
) AUTHID DEFINER
IS
BEGIN
    SELECT COUNT(*), COALESCE(SUM(amount), 0)
    INTO p_order_count, p_revenue
    FROM orders
    WHERE status = 'COMPLETED';
END;
/
SHOW ERRORS PROCEDURE get_sales_summary

DECLARE
    v_count NUMBER;
    v_revenue NUMBER;
BEGIN
    get_sales_summary(v_count, v_revenue);
    DBMS_OUTPUT.PUT_LINE('Count: ' || v_count);
    DBMS_OUTPUT.PUT_LINE('Revenue: ' || v_revenue);
END;
/
~~~

Expected 4 and 5500. The OUT parameters are assigned inside the procedure and returned to the caller. Unlike DBMS_OUTPUT, OUT values are programmatic results and can be used in later statements.

### Step 4. Understand IN OUT

~~~sql
DECLARE
    v_total NUMBER := 100;
    PROCEDURE add_amount (
        p_running_total IN OUT NUMBER,
        p_amount IN NUMBER
    ) IS
    BEGIN
        p_running_total := p_running_total + p_amount;
    END;
BEGIN
    add_amount(v_total, 25);
    DBMS_OUTPUT.PUT_LINE(v_total);
END;
/
~~~

Expected 125. This nested procedure exists only inside the anonymous block. IN OUT receives and modifies a caller variable.

| Mode | Direction |
|---|---|
| IN | Caller to program |
| OUT | Program to caller |
| IN OUT | Both directions |

### Step 5. Create the reusable order-ingestion procedure

Business requirements:

- Required ID, customer and order date.
- Amount must be positive.
- Status must be one of the three permitted values.
- Reject missing customers and duplicate order IDs.
- Let the database constraints protect integrity, including concurrent requests.
- Do not commit inside the reusable routine; the caller controls its transaction.

~~~sql
CREATE OR REPLACE PROCEDURE create_sales_order (
    p_order_id    IN orders.order_id%TYPE,
    p_customer_id IN orders.customer_id%TYPE,
    p_order_date  IN orders.order_date%TYPE,
    p_amount      IN orders.amount%TYPE,
    p_status      IN orders.status%TYPE DEFAULT 'PENDING'
) AUTHID DEFINER
IS
    e_missing_customer EXCEPTION;
    PRAGMA EXCEPTION_INIT(e_missing_customer, -2291);
BEGIN
    IF p_order_id IS NULL OR p_customer_id IS NULL
       OR p_order_date IS NULL THEN
        RAISE_APPLICATION_ERROR(-20005,
            'Order ID, customer ID and date are required');
    END IF;

    IF p_amount IS NULL OR p_amount <= 0 THEN
        RAISE_APPLICATION_ERROR(-20001, 'Amount must be positive');
    END IF;

    IF p_status IS NULL OR
       p_status NOT IN ('COMPLETED','PENDING','CANCELLED') THEN
        RAISE_APPLICATION_ERROR(-20002, 'Invalid order status');
    END IF;

    INSERT INTO orders (
        order_id, customer_id, order_date, amount, status
    ) VALUES (
        p_order_id, p_customer_id, p_order_date, p_amount, p_status
    );
EXCEPTION
    WHEN e_missing_customer THEN
        RAISE_APPLICATION_ERROR(-20003, 'Customer does not exist');
    WHEN DUP_VAL_ON_INDEX THEN
        RAISE_APPLICATION_ERROR(-20004, 'Duplicate order ID');
END;
/
SHOW ERRORS PROCEDURE create_sales_order
~~~

PRAGMA EXCEPTION_INIT associates a named PL/SQL exception with an Oracle error number. The foreign key checks customer existence during INSERT, which is more reliable than depending solely on a separate preliminary query. The primary key rejects duplicate order IDs. Unexpected errors not matched by handlers propagate to the caller.

The custom codes deliberately distinguish data-quality problems. The required fields and status checks explicitly handle NULL. There is no COMMIT or ROLLBACK in the procedure: it participates in the caller's transaction.

### Step 6. Test valid and invalid calls

First confirm there is no pending work, then test a new valid order:

~~~sql
SAVEPOINT before_order_test;
BEGIN
    create_sales_order(
        p_order_id    => 201,
        p_customer_id => 1,
        p_order_date  => DATE '2026-12-07',
        p_amount      => 650
    );
END;
/

SELECT order_id, customer_id, amount, status
FROM orders WHERE order_id = 201;
~~~

Expected 201, customer 1, 650, PENDING. The optional status parameter provided its default.

Run the following independently; each intentionally returns an error:

~~~sql
EXEC create_sales_order(202, 99, DATE '2026-12-07', 200)
EXEC create_sales_order(203, 1, DATE '2026-12-07', -50)
EXEC create_sales_order(204, 2, DATE '2026-12-07', 300, 'UNKNOWN')
EXEC create_sales_order(101, 1, DATE '2026-12-07', 400)
EXEC create_sales_order(206, 1, DATE '2026-12-07', NULL)
~~~

| Test | Expected error |
|---|---|
| Missing customer 99 | ORA-20003 |
| Negative amount | ORA-20001 |
| Unknown status | ORA-20002 |
| Existing order ID 101 | ORA-20004 |
| NULL amount | ORA-20001 |

Observe that the valid order 201 remains in your session until you roll back. A failed call does not mean all preceding successful calls have automatically been rolled back.

~~~sql
ROLLBACK TO before_order_test;
ROLLBACK;
SELECT COUNT(*) FROM orders;
~~~

Expected 6. Never run DDL between a savepoint and rollback because Oracle's implicit DDL commits can invalidate the savepoint.

## Lab 9 — Stored functions and SQL integration

### Scenario

The sales application requires a reusable completed-revenue calculation for a customer. A function always returns a value using RETURN and may be invoked from PL/SQL or, when appropriate, from SQL.

### Step 1. Create the function

~~~sql
CREATE OR REPLACE FUNCTION get_customer_revenue (
    p_customer_id IN NUMBER
) RETURN NUMBER
AUTHID DEFINER
IS
    v_revenue NUMBER;
BEGIN
    SELECT COALESCE(SUM(o.amount), 0)
    INTO v_revenue
    FROM customers c
    LEFT JOIN orders o
        ON c.customer_id = o.customer_id
       AND o.status = 'COMPLETED'
    WHERE c.customer_id = p_customer_id
    GROUP BY c.customer_id;

    RETURN v_revenue;
EXCEPTION
    WHEN NO_DATA_FOUND THEN
        RAISE_APPLICATION_ERROR(-20011, 'Customer not found');
END;
/
SHOW ERRORS FUNCTION get_customer_revenue
~~~

RETURN NUMBER declares the result's data type. RETURN v_revenue returns the computed value to the caller. The LEFT JOIN distinguishes a registered customer with no completed orders (zero revenue) from a missing customer (no group and hence NO_DATA_FOUND).

### Step 2. Call the function

~~~sql
SELECT get_customer_revenue(1) AS revenue FROM dual;
SELECT get_customer_revenue(4) AS revenue FROM dual;

DECLARE
    v_total NUMBER;
BEGIN
    v_total := get_customer_revenue(2);
    DBMS_OUTPUT.PUT_LINE('Customer 2 revenue: ' || v_total);
END;
/
~~~

Expected 2000, 0 and 1500.

~~~sql
SELECT get_customer_revenue(99) AS revenue FROM dual;
~~~

Expected ORA-20011: Customer not found.

### Step 3. Use the function in a report

~~~sql
SELECT customer_id, customer_name,
       get_customer_revenue(customer_id) AS revenue
FROM customers
ORDER BY customer_id;
~~~

| Customer | Revenue |
|---|---:|
| Asha | 2000 |
| Ravi | 1500 |
| Neha | 2000 |
| Imran | 0 |

For a large analytical report, a single set-based JOIN and GROUP BY is generally more efficient than calling a PL/SQL function separately for every customer. A function used in SQL must follow Oracle's restrictions on side effects; keep this function read-only. Do not add commits or writes to it.

| Procedure | Function |
|---|---|
| Performs an operation with optional OUT parameters | Must return a value |
| Invoked as a PL/SQL statement | Can be used as an expression when appropriate |
| Suitable for processing/validating orders | Suitable for calculating a result |

## Lab 10 — Packages: organise reusable business logic

### Scenario

As more routines are created, the company wants a clean interface that groups related functions and procedures. Oracle packages provide an interface (specification) and implementation (body).

~~~text
Application / SQL client
       |
       v
SALES_API package specification (public contract)
  - customer_revenue
  - place_order
       |
       v
SALES_API package body (implementation)
  - calls existing validated routines
       |
       v
Oracle data
~~~

### Step 1. Create the package specification

~~~sql
CREATE OR REPLACE PACKAGE sales_api AUTHID DEFINER AS
    FUNCTION customer_revenue (
        p_customer_id IN NUMBER
    ) RETURN NUMBER;

    PROCEDURE place_order (
        p_order_id    IN NUMBER,
        p_customer_id IN NUMBER,
        p_order_date  IN DATE,
        p_amount      IN NUMBER,
        p_status      IN VARCHAR2 DEFAULT 'PENDING'
    );
END sales_api;
/
SHOW ERRORS PACKAGE sales_api
~~~

The specification exposes public routine signatures but contains no implementation for these routines. Applications depend on this interface.

### Step 2. Create the package body

~~~sql
CREATE OR REPLACE PACKAGE BODY sales_api AS
    FUNCTION customer_revenue (
        p_customer_id IN NUMBER
    ) RETURN NUMBER IS
    BEGIN
        RETURN get_customer_revenue(p_customer_id);
    END customer_revenue;

    PROCEDURE place_order (
        p_order_id    IN NUMBER,
        p_customer_id IN NUMBER,
        p_order_date  IN DATE,
        p_amount      IN NUMBER,
        p_status      IN VARCHAR2 DEFAULT 'PENDING'
    ) IS
    BEGIN
        create_sales_order(
            p_order_id, p_customer_id, p_order_date,
            p_amount, p_status
        );
    END place_order;
END sales_api;
/
SHOW ERRORS PACKAGE BODY sales_api
~~~

The body implements the routines declared in the specification. Signatures must match. It delegates to the already-tested standalone routines instead of duplicating validation logic. More complex packages can contain private helper routines declared only in the body.

### Step 3. Call the package routines

~~~sql
SELECT sales_api.customer_revenue(3) AS revenue FROM dual;

BEGIN
    sales_api.place_order(
        207, 2, DATE '2026-12-08', 450
    );
END;
/
SELECT order_id, amount, status FROM orders WHERE order_id = 207;
ROLLBACK;
~~~

Expected revenue 2000 and temporary order 207, amount 450, PENDING. Rollback removes the new order.

Packages group related routines, simplify permission management and make interfaces easier to maintain. In production, EXECUTE privileges can be granted on an approved package rather than direct table access where appropriate. Definer-rights programs can provide controlled privileged operations; review their implementation and grants carefully. Do not grant access to untrusted callers by default.

## Lab 11 — Triggers and automated status auditing

### Scenario

Whenever the status of an order changes, the company wants to record the old and new status and the time of the change. A trigger executes automatically in response to specified database events.

### Step 1. Create an audit table

Before creating objects, confirm there is no pending DML.

~~~sql
CREATE TABLE order_status_audit (
    audit_id    NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id    NUMBER NOT NULL,
    old_status  VARCHAR2(20),
    new_status  VARCHAR2(20),
    changed_at  TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
    changed_by  VARCHAR2(128) NOT NULL
);
~~~

GENERATED ALWAYS AS IDENTITY generates an ID when each audit record is inserted. SYSTIMESTAMP provides the current database system timestamp (stored here without a time zone). The audit table records status changes, not customer information. Identity values can contain gaps, especially after rollbacks.

### Step 2. Create an AFTER UPDATE row trigger

~~~sql
CREATE OR REPLACE TRIGGER trg_order_status_audit
AFTER UPDATE OF status ON orders
FOR EACH ROW
BEGIN
    IF :OLD.status <> :NEW.status THEN
        INSERT INTO order_status_audit (
            order_id, old_status, new_status, changed_by
        ) VALUES (
            :NEW.order_id, :OLD.status, :NEW.status,
            SYS_CONTEXT('USERENV', 'SESSION_USER')
        );
    END IF;
END;
/
SHOW ERRORS TRIGGER trg_order_status_audit
~~~

| Clause | Explanation |
|---|---|
| AFTER UPDATE OF status ON orders | Fires after the status column is updated |
| FOR EACH ROW | Executes once per affected row |
| :OLD | Values before the update |
| :NEW | Values after the update |
| SYS_CONTEXT | Reads session information, here the authenticated database user |

Our status column is NOT NULL, so the comparison correctly detects a change here. Nullable columns require NULL-safe comparison logic. The trigger does not query or modify its own ORDERS table and does not commit, avoiding common mutating-table and trigger transaction errors.

### Step 3. Trigger the audit and inspect it

~~~sql
UPDATE orders
SET status = 'COMPLETED'
WHERE order_id = 106;

SELECT order_id, old_status, new_status, changed_by
FROM order_status_audit
ORDER BY audit_id;
~~~

Expected one audit row: order 106, PENDING -> COMPLETED, SALES_LAB.

~~~sql
ROLLBACK;
SELECT order_id, status FROM orders WHERE order_id = 106;
SELECT COUNT(*) FROM order_status_audit;
~~~

Expected order 106 PENDING and audit count 0. The audit insert participates in the same transaction as the order update and is rolled back with it.

This design tracks committed order status changes if the caller commits. It is not an independent, tamper-proof audit system and does not preserve failed attempts. Production compliance auditing needs a separately designed solution.

### Trigger overview

| Trigger type | Example |
|---|---|
| BEFORE row | Normalise permitted values before storing them |
| AFTER row | Record changes caused by each affected row |
| Statement level | Execute logic once for a whole statement |

Use constraints for simple data integrity rules and explicit procedures for business operations. Triggers are useful for cross-cutting actions, but complicated hidden triggers can make performance and troubleshooting harder.

## Lab 12 — Stage, validate and load an incoming order batch

### Scenario

A legacy ETL tool extracts order data from multiple systems into a staging table. The target ORDERS table is protected by constraints, but raw staging must accept invalid values so that a data engineer can inspect and reject them rather than losing the entire batch.

We will simulate a six-row input file in Oracle. Two records are valid, four contain deliberate errors. Staging accepts them; the existing create_sales_order procedure enforces business rules.

### Step 1. Create a staging table and insert raw records

~~~sql
CREATE TABLE order_stage (
    stage_id       NUMBER PRIMARY KEY,
    order_id       NUMBER,
    customer_id    NUMBER,
    order_date     DATE,
    amount         NUMBER(10,2),
    status         VARCHAR2(20),
    process_status VARCHAR2(20) DEFAULT 'NEW' NOT NULL,
    error_message  VARCHAR2(1000)
);

INSERT INTO order_stage
    (stage_id, order_id, customer_id, order_date, amount, status)
VALUES (1, 201, 1, DATE '2026-12-07', 650, 'PENDING');
INSERT INTO order_stage
    (stage_id, order_id, customer_id, order_date, amount, status)
VALUES (2, 202, 99, DATE '2026-12-07', 200, 'PENDING');
INSERT INTO order_stage
    (stage_id, order_id, customer_id, order_date, amount, status)
VALUES (3, 203, 1, DATE '2026-12-07', -50, 'PENDING');
INSERT INTO order_stage
    (stage_id, order_id, customer_id, order_date, amount, status)
VALUES (4, 204, 2, DATE '2026-12-07', 300, 'UNKNOWN');
INSERT INTO order_stage
    (stage_id, order_id, customer_id, order_date, amount, status)
VALUES (5, 101, 1, DATE '2026-12-07', 400, 'PENDING');
INSERT INTO order_stage
    (stage_id, order_id, customer_id, order_date, amount, status)
VALUES (6, 205, 3, DATE '2026-12-07', 300, 'COMPLETED');
COMMIT;

SELECT stage_id, order_id, customer_id, amount, status, process_status
FROM order_stage
ORDER BY stage_id;
~~~

The staging table has an independent stage_id so repeated business keys can be recorded and investigated. Its order fields are intentionally not protected by all target business constraints. We commit the input batch before running the transformation test. Expected six NEW records.

### Step 2. Create the batch-processing procedure

~~~sql
CREATE OR REPLACE PROCEDURE process_order_stage
AUTHID DEFINER
IS
    v_accepted PLS_INTEGER := 0;
    v_rejected PLS_INTEGER := 0;
    v_code     NUMBER;
    v_message  VARCHAR2(1000);
BEGIN
    FOR r IN (
        SELECT stage_id, order_id, customer_id,
               order_date, amount, status
        FROM order_stage
        WHERE process_status = 'NEW'
        ORDER BY stage_id
    ) LOOP
        SAVEPOINT before_stage_row;

        BEGIN
            create_sales_order(
                r.order_id, r.customer_id, r.order_date,
                r.amount, r.status
            );

            UPDATE order_stage
            SET process_status = 'LOADED',
                error_message = NULL
            WHERE stage_id = r.stage_id;

            v_accepted := v_accepted + 1;
        EXCEPTION
            WHEN OTHERS THEN
                v_code := SQLCODE;
                v_message := SUBSTR(SQLERRM, 1, 1000);
                ROLLBACK TO before_stage_row;

                IF v_code IN (-20001, -20002, -20003, -20004, -20005)
                THEN
                    UPDATE order_stage
                    SET process_status = 'REJECTED',
                        error_message = v_message
                    WHERE stage_id = r.stage_id;

                    v_rejected := v_rejected + 1;
                ELSE
                    RAISE;
                END IF;
        END;
    END LOOP;

    DBMS_OUTPUT.PUT_LINE('Accepted: ' || v_accepted);
    DBMS_OUTPUT.PUT_LINE('Rejected: ' || v_rejected);
END;
/
SHOW ERRORS PROCEDURE process_order_stage
~~~

| Processing step | Why it matters |
|---|---|
| Select NEW staging rows | Avoids deliberately reprocessing finished rows |
| SAVEPOINT before_stage_row | Establishes a recovery point for one input |
| Nested BEGIN/EXCEPTION/END | Allows expected data-quality failures to be isolated per row |
| create_sales_order | Reuses the standard validation and insertion logic |
| UPDATE ... LOADED | Marks a successful row |
| SQLCODE and SUBSTR(SQLERRM) | Captures bounded diagnostic details before further SQL |
| ROLLBACK TO | Reverses changes for the failed row |
| Defined business error list | Marks only recognised data-quality failures as rejected |
| RAISE | Propagates unexpected failures to the caller |

This is a single-session teaching implementation, not a production concurrent worker queue. In a real pipeline, add explicit batch identifiers, concurrency controls, secure logging, stable source keys, transactional retry semantics and durable operational monitoring.

### Step 3. Execute the batch in a reversible transaction

~~~sql
SAVEPOINT before_batch_test;
EXEC process_order_stage

SELECT stage_id, order_id, process_status, error_message
FROM order_stage
ORDER BY stage_id;

SELECT COUNT(*) AS total_orders FROM orders;
SELECT COUNT(*) AS completed_count, SUM(amount) AS revenue
FROM orders WHERE status = 'COMPLETED';
~~~

Expected procedure output: Accepted: 2; Rejected: 4.

| Stage | Order | Result | Reason |
|---:|---:|---|---|
| 1 | 201 | LOADED | Valid pending order |
| 2 | 202 | REJECTED | Missing customer |
| 3 | 203 | REJECTED | Negative amount |
| 4 | 204 | REJECTED | Invalid status |
| 5 | 101 | REJECTED | Duplicate order ID |
| 6 | 205 | LOADED | Valid completed order |

Expected 8 total orders, 5 completed orders and completed revenue 5800 in your current uncommitted transaction (5500 + 300).

### Step 4. Reconcile the batch

~~~sql
SELECT process_status, COUNT(*) AS row_count
FROM order_stage
GROUP BY process_status
ORDER BY process_status;

SELECT
    COUNT(*) AS received_rows,
    SUM(CASE WHEN process_status = 'LOADED' THEN 1 ELSE 0 END)
        AS loaded_rows,
    SUM(CASE WHEN process_status = 'REJECTED' THEN 1 ELSE 0 END)
        AS rejected_rows
FROM order_stage;
~~~

Expected 6 received = 2 loaded + 4 rejected. Row-level validation and control totals prove the intended behaviour better than a simple success message.

~~~sql
EXEC process_order_stage
~~~

Expected accepted 0, rejected 0 in the same transaction, because no rows remain NEW. This demonstrates the basic processing-state concept, not a guarantee of end-to-end exactly-once processing across crashes and concurrent workers.

### Step 5. Restore the baseline for the next modules

~~~sql
ROLLBACK TO before_batch_test;
ROLLBACK;

SELECT COUNT(*) FROM orders;
SELECT process_status, COUNT(*) FROM order_stage
GROUP BY process_status;
~~~

Expected 6 orders; all six staging records NEW. The staging table and stored procedures remain for subsequent ETL discussions. In a production workflow, a successful caller would commit the target and stage status changes together; rejected records and messages would then remain available for review.

## Lab 13 — Bulk processing and performance

### Scenario

The company needs to export completed sales into an intermediate analytical table. A procedure that retrieves and inserts every row through separate SQL calls may be slow for large datasets. Compare three approaches.

### Step 1. Create an extract target

~~~sql
CREATE TABLE completed_order_extract (
    order_id NUMBER PRIMARY KEY,
    amount   NUMBER(10,2) NOT NULL
);
~~~

This is a disposable training table, separate from the source ORDERS table. Keep it empty after each experiment.

### Step 2. Row-by-row approach

~~~sql
DECLARE
    v_count PLS_INTEGER := 0;
BEGIN
    FOR r IN (
        SELECT order_id, amount FROM orders
        WHERE status = 'COMPLETED'
    ) LOOP
        INSERT INTO completed_order_extract(order_id, amount)
        VALUES (r.order_id, r.amount);
        v_count := v_count + 1;
    END LOOP;
    DBMS_OUTPUT.PUT_LINE('Rows inserted: ' || v_count);
END;
/
SELECT COUNT(*) FROM completed_order_extract;
ROLLBACK;
~~~

Expected four rows inserted and then zero after rollback. There is an INSERT for every cursor row. This can be reasonable for a small workflow with separate row-specific decisions, but the repeated communication between the PL/SQL and SQL engines adds overhead.

### Step 3. Set-based SQL approach

~~~sql
INSERT INTO completed_order_extract(order_id, amount)
SELECT order_id, amount
FROM orders
WHERE status = 'COMPLETED';

SELECT COUNT(*) FROM completed_order_extract;
ROLLBACK;
~~~

Expected four rows. This single INSERT SELECT delegates the entire operation to the SQL engine. It is generally the preferred approach for a straightforward relational transformation.

### Step 4. BULK COLLECT and FORALL

When procedural processing of a large collection is necessary, Oracle provides bulk SQL features. We use two rows per batch to make the mechanism visible with a four-row dataset.

~~~sql
DECLARE
    CURSOR c_completed IS
        SELECT order_id, amount
        FROM orders
        WHERE status = 'COMPLETED'
        ORDER BY order_id;

    TYPE t_order_ids IS TABLE OF orders.order_id%TYPE;
    TYPE t_amounts IS TABLE OF orders.amount%TYPE;
    v_ids     t_order_ids;
    v_amounts t_amounts;
    v_batch_rows PLS_INTEGER;
    v_total PLS_INTEGER := 0;
BEGIN
    OPEN c_completed;
    LOOP
        FETCH c_completed BULK COLLECT
        INTO v_ids, v_amounts LIMIT 2;

        EXIT WHEN v_ids.COUNT = 0;

        FORALL i IN 1 .. v_ids.COUNT
            INSERT INTO completed_order_extract(order_id, amount)
            VALUES (v_ids(i), v_amounts(i));

        v_batch_rows := SQL%ROWCOUNT;
        v_total := v_total + v_batch_rows;

        DBMS_OUTPUT.PUT_LINE('Batch rows: ' || v_batch_rows);
    END LOOP;
    CLOSE c_completed;

    DBMS_OUTPUT.PUT_LINE('Total rows: ' || v_total);
EXCEPTION
    WHEN OTHERS THEN
        IF c_completed%ISOPEN THEN
            CLOSE c_completed;
        END IF;
        RAISE;
END;
/

SELECT COUNT(*) AS extract_count, SUM(amount) AS extract_total
FROM completed_order_extract;
ROLLBACK;
~~~

Expected batch rows 2, batch rows 2, total rows 4, extract count 4, extract total 5500. Rollback empties the extract table.

| Construct | Explanation |
|---|---|
| TYPE ... IS TABLE OF | Declares a PL/SQL collection type |
| BULK COLLECT | Fetches multiple rows into collections |
| LIMIT 2 | Bounds each fetch; production batch sizes require tuning |
| collection.COUNT | Returns number of elements |
| collection(i) | Accesses an element by index |
| FORALL | Sends a DML operation with collection values in bulk, rather than a procedural loop body |
| SQL%ROWCOUNT | Gives the total rows affected by the just-completed bulk DML |

FORALL is a PL/SQL bulk DML construct, not a general-purpose loop. By default a bulk failure raises an exception; advanced SAVE EXCEPTIONS and SQL%BULK_EXCEPTIONS can help collect individual failures when that behaviour is desired. This lab deliberately allows unexpected errors to propagate and the caller to roll back.

| Approach | Best fit |
|---|---|
| One set-based SQL statement | Filtering, joining or directly copying/transformation of many records |
| Cursor loop | Small batches needing individual procedural decisions or error handling |
| BULK COLLECT + FORALL | Large collection-oriented PL/SQL workloads where set-based SQL is insufficient |

The four-row dataset demonstrates behaviour, not a meaningful runtime benchmark. Do not claim a measured speed improvement from this lab. Avoid unbounded collection reads on large datasets because they can consume memory.

## Lab 14 — Inspect compiled objects and troubleshoot database code

### Step 1. List the new programs

~~~sql
SELECT object_name, object_type, status
FROM user_objects
WHERE object_type IN (
    'PROCEDURE','FUNCTION','PACKAGE','PACKAGE BODY','TRIGGER'
)
ORDER BY object_type, object_name;
~~~

Expected all our named program units are VALID: SHOW_ORDER_DETAILS, GET_SALES_SUMMARY, CREATE_SALES_ORDER, PROCESS_ORDER_STAGE, GET_CUSTOMER_REVENUE, SALES_API package and body, and TRG_ORDER_STATUS_AUDIT.

### Step 2. Intentionally introduce a small compilation error

Create a separate disposable procedure only; do not break the working procedures.

~~~sql
CREATE OR REPLACE PROCEDURE demo_compile_error AS
BEGIN
    DBMS_OUTPUT.PUT_LINE('Missing semicolon')
END;
/
SHOW ERRORS PROCEDURE demo_compile_error

SELECT name, type, line, position, text
FROM user_errors
WHERE name = 'DEMO_COMPILE_ERROR'
ORDER BY sequence;
~~~

Expected a compiler error, commonly PLS-00103, because PUT_LINE lacks its semicolon. USER_ERRORS identifies its location. A CREATE OR REPLACE statement can create an INVALID stored object even if the client reports that the procedure was created with compilation errors.

Fix it:

~~~sql
CREATE OR REPLACE PROCEDURE demo_compile_error AS
BEGIN
    DBMS_OUTPUT.PUT_LINE('Compilation fixed');
END;
/
SHOW ERRORS PROCEDURE demo_compile_error
EXEC demo_compile_error
DROP PROCEDURE demo_compile_error;
~~~

Expected no errors and Compilation fixed. DROP removes only this disposable procedure. Do not drop the order-processing objects.

### Step 3. Inspect stored source code

~~~sql
SELECT line, text
FROM user_source
WHERE name = 'CREATE_SALES_ORDER'
  AND type = 'PROCEDURE'
ORDER BY line;
~~~

USER_SOURCE provides the source of stored units owned by the current user. In production, also keep reviewed deployment scripts in version control instead of relying only on the database as the source of code.

## 2. Maintainable database-programming practices

| Practice | Benefit |
|---|---|
| Use descriptive v_, p_, c_ and e_ prefixes | Distinguishes variables, parameters, constants/cursors and exceptions |
| Use explicit column lists in INSERT | Reduces dependence on table column order |
| Use column%TYPE where appropriate | Keeps declarations aligned with database column types |
| Separate validation from reporting | Easier testing and reuse |
| Prefer set-based SQL for relational transformations | Reduces procedural overhead |
| Use named error codes for business failures | Allows applications to react consistently |
| Re-raise unexpected failures | Prevents misleading pipeline success |
| Keep transaction ownership explicit | Allows multiple operations to succeed or fail together |
| Avoid dynamic SQL unless required; use bind variables when it is | Reduces injection risk and improves reuse |
| Apply least privilege to stored programs | Limits exposed database operations |
| Test valid, invalid, duplicate and missing data | Increases confidence in data quality |
| Separate production logging from DBMS_OUTPUT | Provides durable operational visibility |
| Check compilation and dependencies after changes | Prevents invalid or stale program objects |

### When to use PL/SQL in modern data engineering

| Use case | Preferred starting point |
|---|---|
| Integrity rules tightly coupled to Oracle transactions | Constraints and PL/SQL as appropriate |
| Large joins and aggregations inside Oracle | Set-based SQL |
| Read-only calculations shared by applications | SQL or PL/SQL functions where justified |
| Bulk data movement between heterogeneous platforms | Python, Spark or managed ingestion services |
| Warehouse transformations and tests | dbt or platform SQL |
| Cross-system schedules, dependencies and retries | Airflow or another orchestrator |

PL/SQL is valuable when processing should occur close to an Oracle transactional source. A cloud lakehouse transformation may be better implemented in PySpark, SQL or dbt; orchestrators handle workflow scheduling rather than replacing all database logic.

## 3. Participant practice and assessment

Try independently before referring back to the examples:

1. Write an anonymous block that prints a customer name.
2. Declare a constant discount rate and calculate the final amount for order 105. With a 10% discount, expected 1800.
3. Determine whether order 104 qualifies as completed revenue using IF.
4. Use a cursor FOR loop to list pending and cancelled order IDs.
5. Produce a meaningful error when an order ID is not found.
6. Use the existing get_customer_revenue function to calculate Imran's revenue (expected zero).
7. Explain why a missing customer is different from a registered customer with no orders.
8. Test create_sales_order with a duplicate ID and identify its application error code.
9. Explain why the procedure must not automatically commit every call.
10. Update order 106, inspect its audit row, then roll back.
11. Re-run the staging workflow and reconcile accepted plus rejected records.
12. Compare row-by-row processing, set-based SQL and FORALL.

Expected practice outcomes: order 104 is cancelled; pending/cancelled IDs are 104 and 106; duplicate error -20004; stage receives 6, accepts 2, rejects 4. Roll back all temporary data changes after practicing.

## 4. Troubleshooting reference

| Symptom | Investigation and action |
|---|---|
| SSH cannot connect | Verify VM Running, current public IP, NSG rule for your IP, key and username. |
| Connection to Oracle fails | Check docker ps, docker logs --tail 100 oracle-free, and readiness of FREEPDB1. |
| DBMS_OUTPUT is not visible | Run SET SERVEROUTPUT ON SIZE UNLIMITED in the current SQL*Plus session. |
| Block waits for more lines | Finish END; and enter / on a separate line. A slash after ordinary SQL can rerun the buffered statement. |
| PLS-00103 | Check semicolons, matching END IF/END LOOP/END CASE, and block delimiters. |
| PLS-00201 | Check spelling, schema ownership and required privileges. |
| ORA-06550 | Read accompanying compiler error and line number; use SHOW ERRORS and USER_ERRORS for stored units. |
| ORA-06502 | Check data type conversion, numeric precision or variable string length. |
| ORA-01403 | SELECT INTO returned no row; handle missing data according to the requirement. |
| ORA-01422 | SELECT INTO returned more than one row; use a unique predicate, SQL aggregate or cursor. |
| ORA-01031 | Check specific CREATE PROCEDURE/TRIGGER/session permission; do not grant DBA. |
| ORA-04063 / ORA-06508 | Check status of stored objects and dependent objects using USER_OBJECTS and USER_ERRORS. |
| ORA-04091 | A row trigger attempts to access a mutating table; redesign to avoid that access. |
| ORA-04092 | COMMIT or ROLLBACK attempted from a normal trigger; the caller owns the transaction. |
| ORA-01001 | Invalid cursor use; check OPEN/FETCH/CLOSE or use cursor FOR loops. |
| ORA-01086 | Savepoint no longer exists, often because COMMIT, ROLLBACK or DDL cleared it. |
| ORA-20001 to ORA-20005 | Expected custom validation errors; check the specific message. |
| Duplicate stage IDs on rerun | The staging data is already present. Check its state rather than inserting again. |
| Unexpected original order totals | Check whether a demonstration was committed or left pending; do not recreate or delete the source tables. Ask the trainer to reconcile against the Module 1 baseline. |

To investigate compilation errors:

~~~sql
SELECT name, type, line, position, text
FROM user_errors
ORDER BY name, type, sequence;
~~~

To inspect source objects and privileges:

~~~sql
SHOW USER
SHOW CON_NAME
SELECT table_name FROM user_tables ORDER BY table_name;
SELECT privilege FROM session_privs ORDER BY privilege;
~~~

Do not attempt to fix a PL/SQL syntax problem by reinstalling Oracle, changing network permissions, or deleting the persistent Docker volume.

## 5. Final verification and Azure cost control

### Final checkpoint

~~~sql
ROLLBACK;

SELECT COUNT(*) AS customers_count FROM customers;
SELECT COUNT(*) AS orders_count FROM orders;
SELECT COUNT(*) AS completed_count, SUM(amount) AS revenue
FROM orders WHERE status = 'COMPLETED';
SELECT status FROM orders WHERE order_id = 106;

SELECT process_status, COUNT(*) AS count_rows
FROM order_stage GROUP BY process_status;

SELECT COUNT(*) AS audit_count FROM order_status_audit;
SELECT COUNT(*) AS extract_count FROM completed_order_extract;

SELECT object_name, object_type, status
FROM user_objects
WHERE object_type IN (
    'PROCEDURE','FUNCTION','PACKAGE','PACKAGE BODY','TRIGGER'
)
ORDER BY object_type, object_name;
~~~

| Verification | Expected |
|---|---|
| Customers | 4 |
| Orders | 6 |
| Completed orders | 4 |
| Completed revenue | 5500 |
| Order 106 | PENDING |
| Order stage | 6 NEW |
| Status audit | 0 rows (the test was rolled back) |
| Completed order extract | 0 rows |
| Stored program units | VALID |

Leave the new program objects and stage input in place; subsequent exercises can use them to discuss modernisation. The original CUSTOMERS and ORDERS remain the source dataset for later labs. Verify the result before exiting.

### Continue to Module 3

If you are continuing immediately, leave the existing VM and Oracle container running. Module 3 will use the order staging, validation and transformation example to explain how traditional ETL workflows can be mapped to modern platforms.

### End-of-day shutdown

If you are finished for the day, exit SQL*Plus with an explicit rollback (the required structural changes and stage data were already committed):

~~~sql
EXIT ROLLBACK
~~~

From the Linux shell:

~~~bash
sudo docker stop -t 120 oracle-free
sudo docker ps -a
exit
~~~

Gracefully stop Oracle and close the SSH session. From Azure Portal select the VM, then Stop, and confirm status **Stopped (deallocated)**. Disks and some networking resources can still consume credit. Do not delete the VM or training resource group until the trainer confirms all three days are complete.

## 6. How this module connects to upcoming modules

| PL/SQL concept | Modern data engineering equivalent / application |
|---|---|
| Stored procedure | Reusable Python transformation or parameterised job |
| IF and CASE | Business transformation and validation rules |
| Cursor | Row iteration; often replaceable with vectorised or distributed operations |
| Package | Reusable application/module interface |
| Exception handling | Job failures, rejected records, retries and alerts |
| Staging table | Raw ingestion/Bronze layer |
| Clean target tables | Validated Silver data |
| Revenue calculation | Gold analytical model/dbt mart |
| Batch processing | Spark DataFrame operations and scheduled ETL |
| Source-to-target control totals | Data reconciliation checks |
| Transaction management | Reliable database processing; later compare with Delta Lake |

## 7. Official references

- [Oracle PL/SQL Language Reference](https://docs.oracle.com/en/database/oracle/oracle-database/26/lnpls/)
- [Main features of PL/SQL](https://docs.oracle.com/en/database/oracle/oracle-database/26/lnpls/main-features-pl-sql.html)
- [Raising exceptions explicitly](https://docs.oracle.com/en/database/oracle/oracle-database/26/lnpls/raising-exceptions-explicitly.html)
- [Nested, package and standalone subprograms](https://docs.oracle.com/en/database/oracle/oracle-database/26/lnpls/nested-package-and-standalone-subprograms.html)
- [Implicit cursor attributes](https://docs.oracle.com/en/database/oracle/oracle-database/26/lnpls/implicit-cursor-attribute.html)
- [Bulk SQL and bulk binding](https://docs.oracle.com/en/database/oracle/oracle-database/26/lnpls/bulk-sql-and-bulk-binding.html)
- [Oracle AI Database Free quick-start](https://www.oracle.com/database/free/get-started/)

This guide assumes the Module 1 setup and dataset. The trainer should execute the sequence in the same approved Oracle Free environment before classroom delivery. For the three-day schedule, the trigger, staging and bulk-processing demonstrations can be guided by the trainer if participant lab time is limited.
