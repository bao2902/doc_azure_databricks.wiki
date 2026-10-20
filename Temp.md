
# Concepts

## PySpark Structured Streaming

PySpark Structured Streaming is a scalable, fault-tolerant stream processing engine built on the Spark SQL engine. It allows you to express streaming computations using standard PySpark DataFrames and SQL queries, treating live streaming data as an unbounded (continuously growing) table.

# Create PySpark Structured Streaming Notebook

/Workspace/Users/nguyenvietbao2902@gmail.com/azure_databricks/bundle_1/src/Notebook_SparkStreaming

## 1. Define Paths in Unity Catalog Volume

from pyspark.sql.functions import col, current_timestamp, expr
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

volume_path = "/Volumes/main/default/landing_volume"
source_directory = f"{volume_path}/raw_sales/"
schema_location = f"{volume_path}/_schemas/sales_sql"
checkpoint_location = f"{volume_path}/_checkpoints/sales_bronze_sql"
target_table = "main.default.sales_bronze_sql"

## 2. Define Explicit Schema matching sales_data.json

sales_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("transaction_timestamp", StringType(), True)
])

## 3. Read Stream using Auto Loader (cloudFiles)

raw_stream_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_location)
    .schema(sales_schema)
    .load(source_directory)
)

## 4. Apply Transformations & Audit Metadata

transformed_df = (
    raw_stream_df
    .withColumn("transaction_timestamp", col("transaction_timestamp").cast("timestamp"))
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", expr("_metadata.file_name"))
)

## 5. Write Stream to Delta Lake Table

query = (
    transformed_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_location)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)  # Micro-batch ingestion on Serverless compute
    .toTable(target_table)
)

## 6. Wait for stream completion when orchestrated by Lakeflow Jobs

query.awaitTermination()
