# Concepts

## Notebook Widgets

Notebook Widgets in Databricks are interactive UI components (text boxes, drop-down menus, radio buttons, and multi-select lists) attached to the top of a notebook. They allow you to pass dynamic parameters into code cells without modifying the underlying Python, SQL, Scala, or R code.

In production data engineering, widgets serve two primary functions:
* Interactive Parameterization: Enabling ad-hoc filtering and testing directly in notebook UIs.
* Job & Workflow Ingestion: Receiving dynamic parameters passed into notebook tasks by Lakeflow Jobs, Airflow, or REST API calls.

## Jobs API

The Databricks Jobs API allows you to programmatically create, manage, trigger, and monitor automated workloads within a Databricks workspace. It is essential for orchestrating production data pipelines, automating notebook and script runs, and managing CI/CD workflows using tools like Databricks Asset Bundles (DABs) or Terraform.

---

### **1. Core API Endpoints & Actions**

The Jobs API (v2.1 / v2.0) is divided into two primary concepts: **Job Definitions** and **Job Runs**.

**A. Managing Job Definitions**

* **`POST /api/2.1/jobs/create`**: Registers a new job definition in the workspace.
* **Key Behavior**: It only defines the metadata, task dependencies, parameters, and compute settings. It **does not execute** the job. Calling this multiple times with the same payload creates duplicate jobs with identical names but unique `job_id` values.
* **`POST /api/2.1/jobs/update` / `reset**`: Modifies an existing job definition by specifying its `job_id`.
* **`GET /api/2.1/jobs/get`**: Retrieves configuration details of a single job.
* **`POST /api/2.1/jobs/delete`**: Deletes a job definition from the workspace.

**B. Executing Jobs & Ad-Hoc Runs**

* **`POST /api/2.1/jobs/run-now`**: Triggers an immediate execution of an existing job definition using its `job_id`. You can pass runtime parameters via `notebook_params` or `python_params`.
* **`POST /api/2.1/jobs/runs/submit`**: Submits a **one-time, ad-hoc job run** without saving a persistent job definition in the workspace UI. Ideal for lightweight ephemeral tasks or dynamic CI/CD test runs.
* **`POST /api/2.1/jobs/runs/cancel`**: Terminates an actively running job run.
* **`GET /api/2.1/jobs/runs/get`**: Checks the execution status, start/end timestamps, and output state (`SUCCESS`, `FAILED`, `CANCELLED`) of a specific run ID.

# Example

## bundle_1/src/Notebook_AutoLoader_Widget.ipynb

```py
# Databricks notebook source
# 1. Define Notebook Widgets with default values
dbutils.widgets.text("catalog", "main", "Catalog Name")
dbutils.widgets.text("schema", "default", "Schema Name")
dbutils.widgets.text("raw_dir", "raw_sales", "Raw Directory Name")
dbutils.widgets.text("target_table", "sales_bronze_sql", "Target Table Name")

# 2. Retrieve Widget values into variables
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
raw_dir = dbutils.widgets.get("raw_dir")
target_table = dbutils.widgets.get("target_table")

# Dynamic Volume paths based on widget parameters
volume_base = f"/Volumes/{catalog}/{schema}/landing_volume"
raw_path = f"{volume_base}/{raw_dir}/"
schema_location = f"{volume_base}/_schemas/{target_table}"
checkpoint_location = f"{volume_base}/_checkpoints/{target_table}"
full_table_name = f"{catalog}.{schema}.{target_table}"

# 3. Execute Parameterized Auto Loader Stream
(spark.readStream
  .format("cloudFiles")
  .option("cloudFiles.format", "json")
  .option("cloudFiles.schemaLocation", schema_location)
  .option("cloudFiles.inferColumnTypes", "true")
  .load(raw_path)
  .writeStream
  .option("checkpointLocation", checkpoint_location)
  .trigger(availableNow=True)
  .toTable(full_table_name)
)
```

This notebook pattern acts as a **parameterized, incremental ingestion worker** designed to run inside automated workflows (like Databricks Jobs or Asset Bundles) using **Auto Loader** on **Unity Catalog Volumes**.

Here is a line-by-line breakdown of how the three sections function together:

---

### **Section 1 & 2: Widget Definitions & Dynamic Path Resolution**

* **Environment Isolation & Reusability:** By decoupling hardcoded catalog names or folder strings into `dbutils.widgets.get(...)`, the exact same notebook script can ingest sales data into `main.default.sales_bronze_sql` in `dev`, or `prod_catalog.finance.orders_bronze` in `prod` without modifying a single line of code.
* **Unity Catalog Volume Conventions:** It dynamically maps system paths using standard 3-tier catalog namespace syntax (`/Volumes/<catalog>/<schema>/<volume>/...`):
* `raw_path`: Points directly to the landing zone directory where raw JSON files arrive.
* `schema_location`: Dedicated directory for Auto Loader to infer and persist the JSON schema state across executions.
* `checkpoint_location`: Stores Spark Structured Streaming commit logs to ensure exact-once processing semantics.

---

### **Section 3: Auto Loader Streaming Execution**

1. `.format("cloudFiles")`: Invokes Databricks **Auto Loader**, which manages file discovery efficiently in cloud storage without expensive file listing scans.
2. `.option("cloudFiles.format", "json")`: Specifies that input data consists of raw JSON payloads.
3. `.option("cloudFiles.schemaLocation", schema_location)`: Instructs Auto Loader where to store the tracked schema. On first run, it infers the schema from sample files; on subsequent runs, it enforces this recorded schema.
4. `.option("cloudFiles.inferColumnTypes", "true")`: Forces Auto Loader to detect primitive types (ints, timestamps, booleans) instead of defaulting everything to string values.
5. `.option("checkpointLocation", checkpoint_location)`: Keeps track of which files have already been processed so the stream never ingests duplicate records on retry.
6. `.trigger(availableNow=True)`: **The key architectural configuration for batch jobs.** Tells Spark to process all newly arrived files currently in `raw_path` as a micro-batch, update the checkpoint, and **immediately shut down the stream**.
7. `.toTable(full_table_name)`: Appends the processed stream directly into the target Delta Lake table in Unity Catalog.

## bundle_1/src/Notebook_Job_API.ipynb

```py
# Databricks notebook source
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

# 1. Initialize WorkspaceClient
w = WorkspaceClient()

# 2. Define Job targeting the Auto Loader Notebook
# Omitting cluster definitions defaults task execution to Serverless compute
job = w.jobs.create(
    name="Parameterized_AutoLoader_Ingestion_Job",
    tasks=[
        jobs.Task(
            task_key="run_autoloader_ingest",
            notebook_task=jobs.NotebookTask(
                notebook_path="/Users/nguyenvietbao2902@gmail.com/azure_databricks/bundle_1/src/Notebook_Job_API.ipynb",
                base_parameters={
                    "catalog": "main",
                    "schema": "default",
                    "raw_dir": "raw_sales",
                    "target_table": "sales_bronze_sql"
                }
            )
        )
    ]
)

print(f"Successfully Created Auto Loader Job ID: {job.job_id}")

# 3. Trigger immediate execution
run_now_response = w.jobs.run_now(
    job_id=job.job_id,
    job_parameters={
        "raw_dir": "raw_sales",
        "target_table": "sales_bronze_sql"
    }
)

print(f"Triggered Run ID: {run_now_response.run_id}")     
```

This script uses the official Python `databricks-sdk` to programmatically create and trigger a Databricks Job that executes on **Serverless Compute**.

Here is a breakdown of how each component works:

---

### **1. SDK Client Authentication**

* **Implicit Context Authentication:** Calling `WorkspaceClient()` without passing `host` or `token` allows the SDK to automatically detect and re-use the active authentication context of the workspace notebook environment.

---

### **2. Programmatic Job Creation (`w.jobs.create`)**

* **Serverless Compute Provisioning:** Because no cluster definitions (`new_cluster` or `job_cluster_key`) are provided inside `jobs.Task()`, Databricks automatically routes execution to **Serverless Compute for Jobs**.
* **Task Mapping:** `task_key="run_autoloader_ingest"` creates a single-task job pointing to a notebook path.
* **Base Parameters Injection:** `base_parameters` passes default values into the target notebook, which are consumed by `dbutils.widgets.get()` inside that notebook.

---

### **3. Asynchronous Job Triggering (`w.jobs.run_now`)**

* **Immediate Execution:** `w.jobs.run_now()` triggers a run for the newly created `job_id`.
* **Runtime Overrides:** `job_parameters` allows passing dynamic parameter values at runtime, overriding the defaults specified in `base_parameters`.










