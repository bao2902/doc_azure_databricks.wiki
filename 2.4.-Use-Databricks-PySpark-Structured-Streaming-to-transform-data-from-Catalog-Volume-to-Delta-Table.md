
# Concepts

## PySpark Structured Streaming

PySpark Structured Streaming is a scalable, fault-tolerant stream processing engine built on the Spark SQL engine. It allows you to express streaming computations using standard PySpark DataFrames and SQL queries, treating live streaming data as an unbounded (continuously growing) table.

**checkpointLocation**

* checkpointLocation (configured via .option("checkpointLocation", "/path/to/checkpoint")) is a mandatory PySpark Structured Streaming option that defines a directory where Spark writes append-only write-ahead logs, micro-batch offsets, and execution metadata.
It serves as the state store and recovery mechanism for streaming pipelines.

## Unity Catalog Volumes

Unity Catalog Volumes are governed, path-based containers in Databricks designed for managing, accessing, and securing non-tabular files (like raw JSONs, CSVs, images, parquet dumps, and models) inside cloud storage.
* Before Volumes, managing unstructured or semi-structured data required storing storage account keys or SAS tokens in code, mounting Azure Blob Storage/ADLS Gen2 directly to DBFS, or managing cloud IAM roles per workspace. Volumes bring Unity Catalog's unified governance and SQL permissions directly to file system paths.

## cloudFiles

cloudFiles is the format identifier used in PySpark Structured Streaming to invoke Databricks Auto Loader as the data source reader.
* When you write .format("cloudFiles") in PySpark, you instruct the Spark execution engine to use Databricks' optimized ingestion technology rather than the standard file reader.

**schemaLocation**

* In PySpark Auto Loader (cloudFiles), the schema location (configured via .option("cloudFiles.schemaLocation", "/path/to/schema")) is a dedicated directory where Auto Loader persists the inferred database schema and tracks schema changes over time.

# Prerequisites

## Use Databricks Auto Loader and Lakeflow Job to load data from Catalog Volume to Delta Table

https://github.com/bao2902/doc_azure_databricks/wiki/2.3.-Use-Databricks-Auto-Loader-and-Lakeflow-Job-to-load-data-from-Catalog-Volume-to-Delta-Table

# Use Databricks PySpark Structured Streaming to transform data from Catalog Volume to Delta Table

## Create PySpark Structured Streaming Notebook

/Workspace/Users/nguyenvietbao2902@gmail.com/azure_databricks/bundle_1/src/Notebook_SparkStreaming

**1. Define Paths in Unity Catalog Volume**

> from pyspark.sql.functions import col, current_timestamp, expr
> from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

> volume_path = "/Volumes/main/default/landing_volume"
> source_directory = f"{volume_path}/raw_sales/"
> schema_location = f"{volume_path}/_schemas/sales_sql"
> checkpoint_location = f"{volume_path}/_checkpoints/sales_bronze_sql"
> target_table = "main.default.sales_bronze_sql"

**2. Define Explicit Schema matching sales_data.json**

> sales_schema = StructType([
>     StructField("order_id", StringType(), True),
>     StructField("customer_id", StringType(), True),
>     StructField("amount", DoubleType(), True),
>     StructField("status", StringType(), True),
>     StructField("transaction_timestamp", StringType(), True)
> ])

**3. Read Stream using Auto Loader (cloudFiles)**

> raw_stream_df = (
>     spark.readStream
>     .format("cloudFiles")
>     .option("cloudFiles.format", "json")
>     .option("cloudFiles.schemaLocation", schema_location)
>     .schema(sales_schema)
>     .load(source_directory)
> )

**4. Apply Transformations & Audit Metadata**

> transformed_df = (
>     raw_stream_df
>     .withColumn("transaction_timestamp", col("transaction_timestamp").cast("timestamp"))
>     .withColumn("ingestion_timestamp", current_timestamp())
>     .withColumn("source_file", expr("_metadata.file_name"))
> )

**5. Write Stream to Delta Lake Table**

> query = (
>     transformed_df.writeStream
>     .format("delta")
>     .outputMode("append")
>     .option("checkpointLocation", checkpoint_location)
>     .option("mergeSchema", "true")
>     .trigger(availableNow=True)  # Micro-batch ingestion on Serverless compute
>     .toTable(target_table)
> )

**6. Wait for stream completion when orchestrated by Lakeflow Jobs**

> query.awaitTermination()

## Define Lakeflow Job

/Workspace/Users/nguyenvietbao2902@gmail.com/azure_databricks/bundle_1/resources/bundle_1_job.job.yml

bundle_1\resources\bundle_1_job.job.yml

> resources:
>   jobs:
>     bundle_1_job:
>       name: "[${bundle.target}] bundle_1_job"

>       queue:
>         enabled: true

>       trigger:
>         file_arrival:
>           url: /Volumes/main/default/landing_volume/raw_sales/
>           min_time_between_triggers_seconds: 60
>           wait_after_last_change_seconds: 60

>         pause_status: UNPAUSED
>       environments:
>         - environment_key: default
>           spec:
>             client: "1"

>       tasks:
>         - task_key: run_notebook_auto_loader
>           environment_key: default
>           notebook_task:
>             notebook_path: ..src/Notebook_SparkStreaming.ipynb

## Deploy Lakeflow Job to Development Environment

Deployments > Source: bundle_1 > Target: dev > Deploy

Deployment output
* [10/15/2026, 4:33:30 PM] Running "deploy" on "dev" target
* Source-linked deployment is enabled. Deployed resources reference the source files in your working tree instead of separate copies.
* Updated jobs.bundle_1_job
* Files: 0 uploaded, 0 deleted
* Resources: 0 created, 1 changed, 0 deleted, 0 unchanged
* [10/15/2026, 4:33:33 PM] Finished "deploy" on "dev" target successfully

## Run Lakeflow Job and check Delta Table

Jobs & Pipelines > [dev nguyenvietbao2902] [dev] bundle_1_job > Run now

<img alt="image" src="https://github.com/user-attachments/assets/6be4be33-757e-427c-bb8d-3f50242e8cf2" />

/Workspace/Users/nguyenvietbao2902@gmail.com/azure_databricks/bundle_1/src/Notebook_Query

<img alt="image" src="https://github.com/user-attachments/assets/928bd2e5-a3f6-4201-8024-d693bb05aa2e" />

## Test Auto Loader

**Resume File Arrival trigger**

Jobs & Pipelines > [dev nguyenvietbao2902] [dev] bundle_1_job > Schedules & Triggers > Resume

File arrival: /Volumes/main/default/landing_volume/raw_sales/

**Upload second JSON file to volume**

/Volumes/main/default/landing_volume/raw_sales/sales_data_batch2.json

Data\sales_data_batch2.json

> {"order_id": "ORD-1004", "customer_id": "CUST-504", "amount": 450.00, "status": "COMPLETED", "transaction_timestamp": "2026-10-15T16:00:00Z"}
> {"order_id": "ORD-1005", "customer_id": "CUST-505", "amount": 12.99, "status": "COMPLETED", "transaction_timestamp": "2026-10-15T16:05:00Z"}

**Wait for 60 seconds and re-check Delta Table**

<img alt="image" src="https://github.com/user-attachments/assets/42461378-a9a8-4c2f-9f38-5d4d53b588d5" />

