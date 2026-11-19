<img alt="image" src="https://github.com/user-attachments/assets/c6754877-2541-4e41-9b96-804724de9d21" />

# File Structure

```text
azure_databricks/
├── Data/                                         # Sample source datasets used for testing ingestion and joins
│   ├── DIMDELIVERY_09-28-26_full.parquet         # Static delivery dimension reference dataset in Parquet format
│   ├── sales_data.json                           # Initial batch of raw JSON sales records for Bronze ingestion
│   └── sales_data_batch2.json                    # Second incremental batch of JSON sales records to test streaming/Auto Loader
└── bundle_1/                                     # Databricks Asset Bundle (DAB) project directory
    ├── resources/                                # Infrastructure-as-Code YAML definitions for Databricks resources
    │   ├── bundle_1_job.job.yml                  # Lakeflow Job workflow configuration, task dependencies, and schedule
    │   └── bundle_1_pipeline.yml                 # Lakeflow Declarative Pipeline (DLT/SDP) configuration and target settings
    ├── src/                                      # Core data engineering notebooks
    │   ├── Notebook_AutoLoader.ipynb             # Incremental JSON ingestion from cloud storage using Auto Loader (cloudFiles)
    │   ├── Notebook_AutoLoader_Widget.ipynb      # Dynamic Auto Loader pipeline parameterized via dbutils.widgets
    │   ├── Notebook_ChangeDataFeed.ipynb         # Delta Change Data Feed (CDF) implementation for tracking INSERT, MERGE, and DELETE changes
    │   ├── Notebook_Job_API.ipynb                # Programmatic orchestration and triggering of Serverless Jobs using databricks-sdk
    │   ├── Notebook_Lakeflow_SDP.ipynb           # Declarative Bronze-to-Silver/Gold transformations using Lakeflow / Spark Declarative Pipelines
    │   ├── Notebook_Query.ipynb                  # Ad-hoc validation notebook for inspecting Unity Catalog Delta tables and schemas
    │   ├── Notebook_SparkStreaming.ipynb         # Core Spark Structured Streaming micro-batch processing and checkpoint management
    │   └── Notebook_StreamStaticJoin.ipynb       # Stateless Stream-Static Left Join enriching Bronze sales streams with static customer dimensions
    ├── .gitignore                                # Git ignore rules excluding local build artifacts, caches, and Databricks bundle state (.databricks/)
    ├── README.md                                 # Project documentation, setup steps, and bundle deployment instructions
    └── databricks.yml                            # Root Databricks Asset Bundle manifest defining targets (dev/prod) and workspace settings
```
