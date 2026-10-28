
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

# Use Lakeflow Spark Declarative Pipeline to load data from Unity Catalog Volume to Delta Table

## File Structure

bundle_1/
├── resources/
│   └── bundle_1_pipeline.yml     # Lakeflow SDP pipeline declaration (Serverless, Catalog/Schema settings)
├── src/
│   ├── Notebook_Lakeflow_SDP.ipynb # Core pipeline notebook (dlt decorators: Bronze -> Silver -> Gold)
│   ├── Notebook_Query.ipynb
├── .gitignore
├── databricks.yml                # Main DAB bundle config (includes resources/*.yml & targets)
└── README.md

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

## Check Output Tables and View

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

