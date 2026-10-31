
# Concepts

## Lakeflow Spark Declarative Pipeline

**Lakeflow Spark Declarative Pipelines (SDP)**—built on the open-source **Apache Spark Declarative Pipelines** engine (and evolving from Delta Live Tables / DLT)—is the modern framework in Databricks for constructing reliable, maintainable ETL/ELT data pipelines.

Instead of writing procedural code to manage streaming mechanics, state checkpoints, data dependencies, and failure handling, you define *what* tables to build and *how* they transform data using simple SQL or Python decorators. Databricks handles the underlying execution graph, orchestration, and infrastructure scaling.

**Key Core Concepts**

### 1. Declarative Programming Model

In standard PySpark Structured Streaming, you write procedural code managing `spark.readStream`, `.writeStream`, `.option("checkpointLocation", ...)`, and `.trigger()`.

In Lakeflow SDP, you declare dataset definitions using Python decorators (`@dlt.table` / `@dp.table`) or SQL statements (`CREATE OR REFRESH STREAMING TABLE`). Databricks automatically manages target writing, state maintenance, schema evolution, and checkpointing under the hood.

### 2. Primary Dataset Types

Lakeflow SDP introduces two fundamental table constructs:

* **Streaming Tables (`@dlt.table` / `STREAMING TABLE`):** Designed for incremental, append-only processing (e.g., Bronze ingestion using Auto Loader or Silver filtering). They process newly arrived data without reprocessing historical records.
* **Materialized Views (`@dlt.table` / `MATERIALIZED VIEW`):** Designed for aggregations, joins, and complex state logic (e.g., Gold summary tables). Databricks computes and updates the output incrementally where possible or refreshes state efficiently to guarantee data consistency.

### 3. Automatic DAG & Dependency Resolution

Lakeflow SDP automatically parses references between declared datasets (e.g., `dlt.read_stream("sales_bronze")` or `FROM STREAM sales_bronze`). It builds a Directed Acyclic Graph (DAG) across your Medallion architecture (Bronze $\rightarrow$ Silver $\rightarrow$ Gold) regardless of the physical file order in your project repository.

### 4. Integrated Data Quality Expectations

Data quality constraints are declared directly within table definitions using expectations:

* `@dlt.expect("valid_id", "id IS NOT NULL")`: Logs bad records without interrupting processing.
* `@dlt.expect_or_drop("valid_amount", "amount > 0")`: Automatically drops invalid records before writing to target.
* `@dlt.expect_or_fail("valid_status", "status IN ('A', 'B')")`: Fails the pipeline execution immediately if invalid records appear.

## Medallion Architecture

Medallion Architecture (also known as the multi-hop architecture) is a data design pattern used to logically organize data in a Lakehouse. It structures data into three distinct layers—Bronze, Silver, and Gold—as it flows from raw source files into refined, enterprise-ready data assets.
* This architecture balances continuous ingestion speed with strict data quality and analytical performance.

```text
 +-----------------+       +-----------------+       +-----------------+
 |  BRONZE LAYER   |  -->  |  SILVER LAYER   |  -->  |   GOLD LAYER    |
 |   (Raw / CDC)   |       | (Cleaned / Prepped)|    | (Aggregated/BI) |
 +-----------------+       +-----------------+       +-----------------+
```

**The Three Layers**

### 1. Bronze Layer (Raw Ingestion)

* **Purpose:** Acts as the landing zone and append-only historical archive for all raw source data.
* **Characteristics:**
* Preserves source system structure without schema changes or transformations.
* Ingests data incrementally via streams, CDC (Change Data Capture), or batch jobs (e.g., via Lakeflow Connect or Auto Loader).
* Retains original data format metadata, timestamps, and raw payloads (often including raw JSON or strings).
* **Primary Consumers:** Data engineers and automated transformation pipelines.

### 2. Silver Layer (Cleaned & Conformed)

* **Purpose:** Represents a cleansed, validated, and conformed single source of truth across the enterprise.
* **Characteristics:**
* Raw data from the Bronze layer is parsed, filtered, deduplicated, and enriched.
* Enforces schema conformance, null checks, and data quality expectations (e.g., using Delta Live Tables / Lakeflow Pipelines rules).
* Joins related source entities to build clean relational models (third normal form or light dimensional models).
* **Primary Consumers:** Data scientists, ad-hoc analysts, and downstream aggregation pipelines.

### 3. Gold Layer (Business-Level Aggregates)

* **Purpose:** Delivers high-performance, project-specific data modeled directly for business reporting and analytics.
* **Characteristics:**
* Highly aggregated, structured, and optimized using Star Schemas (fact and dimension tables) or wide flattened tables.
* Applies final business logic, KPIs, and metrics calculations.
* Optimized for read performance (using Z-Ordering, liquid clustering, and Delta indexing).
* **Primary Consumers:** BI dashboards (Power BI, Databricks SQL), executive reports, and production ML models.

## Delta Live Tables (DLT)

Delta Live Tables (DLT) is a declarative data processing framework in Azure Databricks designed to simplify building, deploying, and managing reliable batch and streaming ETL/ELT pipelines.
* Rather than writing complex, imperative code to manually manage spark clusters, checkpoint locations, streaming states, and error handling, DLT allows data engineers to declare what data transformations to perform using standard SQL or Python. The DLT engine then automatically handles how to execute, scale, and maintain those pipelines.

```text
+-------------------------------------------------------------------+
|                       DELTA LIVE TABLES                           |
|                                                                   |
|   Declarative Pipeline   -->   Automated Orchestration & Scale    |
|   Built-in Data Quality  -->   Unity Catalog Governance & Lineage |
+-------------------------------------------------------------------+
```

**@dlt.table decorator**

In Delta Live Tables (DLT) and Lakeflow Pipelines, the @dlt.table decorator is used in Python to define a target Delta table within your data pipeline framework.
* Rather than writing procedural imperative code to create, load, or manage storage paths for tables, @dlt.table allows you to declare a table's schema and transformation logic using Spark DataFrames. DLT then handles pipeline orchestration, cluster management, state tracking, and ACID transaction writes under the hood.

## Lakeflow Pipelines

Lakeflow Pipelines (built on the foundation of Delta Live Tables) is the declarative, intelligent transformation engine of the Databricks Lakeflow ecosystem.
* It enables data engineering teams to build, deploy, and operate continuous streaming and batch ETL/ELT pipelines across the Medallion Architecture (Bronze $\rightarrow$ Silver $\rightarrow$ Gold) using Python or SQL.
* Rather than managing complex Spark cluster configurations, checkpoint locations, and processing logic imperatively, Lakeflow Pipelines allows you to declare what datasets to construct, while the engine handles how to scale, optimize, and execute them.

```text
+-------------------------------------------------------------------------+
|                           LAKEFLOW PIPELINES                            |
|                                                                         |
|  Declarative Code   -->   Automated DAG Graph  -->  Built-in Quality    |
|  (Python / SQL)           (Spark Declarative)       (Expectations)      |
+-------------------------------------------------------------------------+
```

# Use Lakeflow Spark Declarative Pipeline to load data from Unity Catalog Volume to Delta Table

## File Structure
```text
bundle_1/
├── resources/
│   └── bundle_1_pipeline.yml     # Lakeflow SDP pipeline declaration (Serverless, Catalog/Schema settings)
├── src/
│   ├── Notebook_Lakeflow_SDP.ipynb # Core pipeline notebook (dlt decorators: Bronze -> Silver -> Gold)
│   ├── Notebook_Query.ipynb
├── .gitignore
├── databricks.yml                # Main DAB bundle config (includes resources/*.yml & targets)
└── README.md
```
## Core Pipeline Notebook

bundle_1/src/Notebook_Lakeflow_SDP.ipynb

```py
import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Explicit schema matching sales_data.json
sales_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("transaction_timestamp", StringType(), True)
])

# -------------------------------------------------------------------
# BRONZE LAYER: Capture file metadata directly from cloud files
# -------------------------------------------------------------------
@dlt.table(
    name="sales_bronze",
    comment="Raw streaming table ingested from JSON via Auto Loader with file metadata"
)
def sales_bronze():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .schema(sales_schema)
        .load("/Volumes/main/default/landing_volume/raw_sales/")
        .withColumn("source_file", F.expr("_metadata.file_name"))  # <--- Capture metadata HERE
    )

# -------------------------------------------------------------------
# SILVER LAYER: Read standard source_file column from sales_bronze
# -------------------------------------------------------------------
@dlt.table(
    name="sales_silver",
    comment="Cleaned sales records with type casting and quality checks"
)
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dlt.expect_or_drop("valid_amount", "amount > 0")
def sales_silver():
    return (
        dlt.read_stream("sales_bronze")
        .withColumn("transaction_timestamp", F.col("transaction_timestamp").cast("timestamp"))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        # source_file is now passed along seamlessly from sales_bronze!
    )

# -------------------------------------------------------------------
# GOLD LAYER: Materialized view for aggregated metrics
# -------------------------------------------------------------------
@dlt.table(
    name="customer_sales_summary",
    comment="Aggregated sales metrics per customer"
)
def customer_sales_summary():
    return (
        dlt.read("sales_silver")
        .filter(F.col("status") == "COMPLETED")
        .groupBy("customer_id")
        .agg(
            F.count("order_id").alias("total_completed_orders"),
            F.sum("amount").alias("total_spent"),
            F.avg("amount").alias("avg_order_value")
        )
    )
```

## Lakeflow SDP pipeline declaration

bundle_1/resources/bundle_1_pipeline.yml

```yml
resources:
  pipelines:
    sales_sdp_pipeline:
      name: "Sales SDP Lakeflow Pipeline"
      target: "default"
      catalog: "main"
      continuous: false
      serverless: true    # <--- Enable Serverless
      libraries:
        - notebook:
            path: ../src/Notebook_Lakeflow_SDP.ipynb
```

## Deploy Bundle and Run Lakeflow Pipeline

Jobs & Pipelines > [dev nguyenvietbao2902] Sales SDP Lakeflow Pipeline

<img alt="image" src="https://github.com/user-attachments/assets/1d3c6127-13fa-4be3-8e6b-c117a679e158" />

<img alt="image" src="https://github.com/user-attachments/assets/fd813d29-6cb6-4288-8ff5-3fefc6e49e77" />

## Check Output Delta Tables

<img alt="image" src="https://github.com/user-attachments/assets/31b283d3-5c17-4178-9284-9a233a71309c" />

bundle_1/src/Notebook_Query.ipynb

```sql
%sql
select * from main.default.sales_bronze
```

<img alt="image" src="https://github.com/user-attachments/assets/df080c07-0ff8-4fc3-86fb-4e860f9dff9c" />

```sql
%sql
select * from main.default.sales_silver
```

<img alt="image" src="https://github.com/user-attachments/assets/e398aad9-961a-4002-91c5-8a61f45c1433" />

```sql
%sql
select * from main.default.customer_sales_summary
```

<img alt="image" src="https://github.com/user-attachments/assets/2909b3fd-6f33-4c17-8c9b-d2bce78fe5d5" />

