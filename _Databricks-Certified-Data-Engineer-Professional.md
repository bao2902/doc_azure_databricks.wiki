
# Databricks Certified Data Engineer Professional

The Databricks Certified Data Engineer Professional certification validates advanced technical expertise in designing, building, optimizing, and troubleshooting enterprise-grade data pipelines, governance architectures, and production workloads on the Databricks Data Intelligence Platform.

## Exam Overview

* Target Audience: Data engineers with 1–2+ years of hands-on experience operationalizing production workloads on Databricks.
* Prerequisite: Databricks Certified Data Engineer Associate (recommended).
* Format: 60 multiple-choice questions.
* Duration: 120 minutes.
* Passing Score: ~70%.

## Core Domains & Key Topics

**1. Data Processing & Lakehouse Architecture (~30–35%)**
* Delta Lake Internals: Transaction log mechanics (_delta_log), optimistic concurrency control, file compaction (OPTIMIZE), liquid clustering, Z-Ordering, and storage retention (deletedFileRetentionDuration with VACUUM).
* Streaming & Change Data Capture (CDC): Structured Streaming patterns, watermarking, stateful processing, micro-batching vs. continuous processing, and processing CDC feeds using MERGE INTO or apply_changes.
* PySpark Performance Tuning: Diagnosing performance bottlenecks, mitigating data skew (salting, skew joins), broadcast joins, Pandas/Vectorized UDF optimization, and Spark memory management.

**2. Data Pipelines & Lakeflow Ecosystem (~25–30%)**
* Lakeflow Pipelines / Delta Live Tables (DLT): Building multi-hop (Medallion) streaming and batch pipelines using Python (@dlt.table) and SQL.
* Data Quality Frameworks: Defining data quality rules using DLT expectations (expect, expect_or_drop, expect_or_fail) and handling quarantined record patterns.
* Pipeline Monitoring & Auto Loader: Configuring pipeline execution modes (Triggered vs. Continuous), interpreting event logs, handling retries, and managing schema evolution via Auto Loader (cloudFiles).

**3. Unity Catalog & Governance (~20–25%)**
* Access Control & RBAC: Managing privileges across the 3-level namespace (catalog.schema.table), asset ownership, and securable objects (Volumes, External Locations, Connections, Storage Credentials).
* Attribute-Based Access Control (ABAC): Implementing tag-based access policies, row-level filters, and dynamic data masking for sensitive data protection.
* Data Virtualization vs. Ingestion: Operational differences between Lakehouse Federation (zero-copy foreign catalogs) and Lakeflow Connect (managed data replication and CDC ingestion).

**4. Production Orchestration & CI/CD (~15–20%)**
* Lakeflow Jobs / Workflows: Orchestrating multi-task DAGs, passing parameters via task values, managing task dependencies, conditional execution, and alert destinations.
* DevOps & Software Engineering: Automating deployments with Databricks Asset Bundles (DABs), CLI, REST APIs, Git integration, and CI/CD pipeline management across environments (Dev, Staging, Prod).

## Associate vs. Professional Comparison

| Feature | Data Engineer Associate | Data Engineer Professional |
| --- | --- | --- |
| **Focus** | Core platform mechanics, SQL/PySpark syntax, basic DLT concepts. | Advanced performance tuning, edge-case troubleshooting, enterprise governance, CI/CD. |
| **Delta Lake** | Standard DDL/DML (`CREATE`, `INSERT`, `UPDATE`, `MERGE`). | Log mechanics, concurrency control, manual file pruning, `VACUUM` risks. |
| **Streaming** | Auto Loader ingestion and basic stream processing. | Watermarking, stateful joins, CDC merge execution, custom streaming sinks. |
| **Deployment** | Workspace UI and basic job scheduling. | Databricks Asset Bundles (DABs), REST API automation, multi-environment CI/CD. |


# Topic 1

## Question #1
An upstream system has been configured to pass the date for a given batch of data to the Databricks Jobs API as a parameter. The notebook to be scheduled will use this parameter to load data with the following code:
df = spark.read.format("parquet").load(f"/mnt/source/(date)")
Which code block should be used to create the date Python variable used in the above code block?

* A. date = spark.conf.get("date")
* B. input_dict = input() date= input_dict["date"]
* C. import sys date = sys.argv[1]
* D. date = dbutils.notebooks.getParam("date")
* **E. dbutils.widgets.text("date", "null") date = dbutils.widgets.get("date")**

**Explanation**

When passing parameters to a Databricks Notebook task via Lakeflow Jobs / Databricks Jobs API or workflow orchestration (e.g., using base parameters or job parameters), Databricks uses **Notebook Widgets** under the hood to receive those key-value parameters.

To access job parameters inside a Python notebook, you must:

1. Define/register the widget parameter using `dbutils.widgets.text("date", "default_value")` (or another widget type).
2. Retrieve the runtime string value passed by the job execution using `dbutils.widgets.get("date")`.




