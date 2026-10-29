# Concepts

## Compute Cluster

### Compute Cluster Types

**1. Classification by Cluster Purpose & Lifecycle**

| Cluster Type | Use Case & Characteristics | Cost Profile |
| :--- | :--- | :--- |
| **All-Purpose Clusters** | Designed for interactive development, collaborative exploration, and running code inside notebooks. They are shared across multiple users and remain active until manually stopped or terminated by an idle timer. | **Higher DBU Cost** (interactive billing rate). Best kept for DEV/TEST environments. |
| **Job Clusters (Ephemeral)** | Created automatically by Databricks Workflows (Jobs) when a job starts, and terminated immediately upon job completion. Isolated to a single job execution. | **Lower DBU Cost** (~50% cheaper DBU rate compared to All-Purpose). Optimal for production ETL/ELT pipelines. |
| **Serverless Compute** | Managed entirely by Databricks. Eliminates cluster setup overhead (driver/worker node selection, init scripts, OS tuning) and instantly provisions compute on demand. | **Usage-Based (Per Second)**. Zero idle costs, instant startup, minimal operational management effort. |

**2. Classification by Architecture / Node Composition**

Single-Node Clusters
* Structure: Consists of a single VM instance acting as both the Driver and Worker node.
* Characteristics: No distributed computing overhead, no worker-to-worker network latency.
* When to Use: Small non-distributed workloads, single-threaded Python/pandas scripts, light testing, or machine learning models that fit on a single machine.

Multi-Node (Standard / Distributed) Clusters
* Structure: Consists of one Driver Node (which manages the SparkContext, coordinates task scheduling, and collects execution metrics) and one or more Worker Nodes (which execute the actual Spark tasks/RDD partitions).
* Characteristics: Scales horizontally across multiple worker instances. Supports dynamic Autoscaling within defined limits (Min Workers and Max Workers).
* When to Use: Production ETL pipelines, large-scale data engineering tasks, streaming workloads, and distributed machine learning across large datasets.

**3. Key Compute Configuration Toggles**

* Photon Acceleration: Enables Databricks' vectorized native C++ query engine to accelerate SQL, PySpark, and Delta Lake execution.
* Autoscaling: Automatically adds or removes worker nodes based on real-time execution metrics and load spikes.
* Auto Termination: Automatically shuts down interactive (All-Purpose) clusters after a defined duration of inactivity (e.g., 60 or 120 minutes) to avoid runaway cloud bills.
* Spot Instances (Preemptible VMs): Utilizes discounted, unallocated cloud VM capacity for worker nodes to reduce compute infrastructure costs by up to 80% (recommended primarily for non-critical or fault-tolerant batch workloads).

### Photon

Databricks Photon is a high-performance, native query engine designed to significantly accelerate Apache Spark SQL and DataFrame workloads. Re-engineered from the ground up in C++ (replacing the standard Java Virtual Machine / JVM execution layer), Photon delivers faster query execution while remaining completely compatible with standard Spark APIs.

```text
              +-----------------------------------+
              | Apache Spark / Databricks Runtime |
              |      (Query Planning & DAG)       |
              +-----------------------------------+
                                |
               Does the operation support Photon?
                                |
                   +------------+------------+
                   |                         |
              [ YES ]                     [ NO ]
                   |                         |
       +-----------------------+   +-------------------+
       |     Photon Engine     |   |   JVM / Spark     |
       |  (Native C++ / SIMD)  |   | (Fallback Execution)|
       +-----------------------+   +-------------------+
```

## Lakeflow

Databricks Lakeflow is a unified, intelligent data engineering platform built into Databricks. It unifies ingestion, transformation, orchestration, and monitoring into a single solution, eliminating the operational overhead of stitching together fragmented third-party tools (such as Fivetran, dbt, and Apache Airflow).
* Governed natively by Unity Catalog, Lakeflow handles both batch and streaming pipelines while providing automated end-to-end lineage, dynamic scaling, and deep operational observability.

### Lakeflow Spark Declarative Pipelines (SDP)

Lakeflow Spark Declarative Pipelines (SDP)—formerly known as Delta Live Tables (DLT)—is Databricks' unified, declarative framework for building, testing, and deploying scalable data processing pipelines.
* Instead of manually orchestrating task dependencies, writing procedural glue code, or managing complex state handling, SDP allows data engineers to declare the desired target tables and transformation logic using PySpark or SQL. The underlying engine then automatically manages execution, orchestration, error handling, and infrastructure.

### Lakeflow Connect

Lakeflow Connect is Databricks' fully managed, serverless data ingestion solution built into the Databricks Data + AI Platform. It provides built-in connectors designed to extract and replicate data from external sources—such as databases, enterprise SaaS applications, cloud object storage, and event streams—directly into Delta Lake tables within Unity Catalog.

## Unity Catalog

### Lakehouse Federation

Lakehouse Federation is Azure Databricks' query federation framework within Unity Catalog. It allows you to run unified, read-only queries against external database engines—without copying or ingesting the data into Databricks storage.

### Foreign Catalog

Foreign Catalog is a top-level securable object in Unity Catalog that mirrors an external database or metastore (such as Microsoft SQL Server, PostgreSQL, Snowflake, BigQuery, or an AWS Glue Data Catalog) using Lakehouse Federation.
* It allows you to query external data live from your Databricks workspace without making copies, moving data, or running ETL pipelines.

## Delta Lake

Delta Lake is an open-source storage layer that brings ACID transactions, data reliability, and high performance to cloud object stores (like Azure Data Lake Storage, AWS S3, and Google Cloud Storage).
* It sits between cloud storage and compute engines (such as Apache Spark, Databricks, and Presto), effectively transforming raw data files into structured, transactional tables to enable the Lakehouse Architecture.

### Liquid Clustering

Delta Lake Liquid Clustering is Databricks' next-generation data layout strategy that simplifies data management and significantly optimizes query performance. It replaces traditional Hive-style table partitioning and Z-Ordering with a dynamic, flexible clustering mechanism.

**Key Concepts**
* Dynamic Data Layout: Unlike traditional partitioning—which locks a table into a rigid physical directory hierarchy (e.g., /year=2024/month=05/)—Liquid Clustering dynamically groups data based on clustering key values without altering physical directory structures.
* Flexible Clustering Keys: You can define clustering keys on high-cardinality columns, low-cardinality columns, or combinations of both (e.g., CLUSTER BY (CustomerId, EventDate)).
* Incremental Optimization: Running the OPTIMIZE command on a liquid-clustered table only re-clusters newly appended or un-clustered data incrementally, eliminating the need to re-sort entire historical partitions or rewrite full tables (a major drawback of Z-Ordering).
* Key Redefinition Without Data Rewrites: You can change or alter the clustering keys on an existing table (ALTER TABLE ... CLUSTER BY (...)) without having to rewrite past historical data. Only future data and subsequent OPTIMIZE runs will adopt the new clustering layout.

### Deletion Vectors

Deletion Vectors are an advanced Delta Lake storage feature designed to significantly speed up row-level modifications—specifically UPDATE, DELETE, and MERGE statements—by eliminating the heavy read/write overhead traditionally associated with Delta Lake tables.

**The Problem: Legacy Delta Writes (Copy-on-Write)**
Without Deletion Vectors, Delta Lake relies on a Copy-on-Write mechanism to perform updates or deletions:
* If a single row in a 1 GB Parquet file needs to be updated or deleted, Spark must read the entire 1 GB file.
* Spark filters out or modifies the single targeted row.
* Spark writes out a brand-new 1 GB Parquet file.
* The Delta transaction log is updated to point to the new file and mark the old file as soft-deleted.
This causes massive write amplification, high compute costs, and slow processing times during frequent update or deletion workloads (such as GDPR compliance requests or frequent incremental updates).

**The Solution: Deletion Vectors**
With Deletion Vectors enabled:
* When a row is deleted or updated, Spark does not rewrite the underlying Parquet data file.   
* Instead, it writes a tiny secondary bitmap file called a Deletion Vector.   
* This small file records the exact positional offsets of the deleted or updated rows in the original Parquet file.   
* During Queries: When a query reads the table, Spark reads the original Parquet file and applies the Deletion Vector inline, skipping the deleted/invalid rows automatically. 

## Genie

Databricks AI/BI Genie (often referred to simply as Genie) is an AI-powered conversational interface designed to let business users and analysts query enterprise data using plain natural language.
* Instead of writing complex SQL queries, building custom dashboards, or waiting on data engineering teams, users can ask natural language questions (e.g., "What were our top-selling products in North America last quarter?") and receive accurate, read-only SQL queries, tabular results, and automatically generated charts.

### Genie Space

A **Genie Space** is a curated workspace dedicated to a specific domain or business team (e.g., *Sales Analytics*, *Supply Chain Operations*). Data engineers or domain experts curate this space by adding relevant data assets and business rules, ensuring users ask questions within a bounded, well-understood context.


# Topic 1: Set up and configure an Azure Databricks environment

## Case Study: Contoso

This is a case study. Case studies are not timed separately from other exam sections. You can use as much exam time as you would like to complete each case study. However, there might be additional case studies or other exam sections. Manage your time to ensure that you can complete all the exam sections in the time provided. Pay attention to the Exam Progress at the top of the screen so you have sufficient time to complete any exam sections that follow this case study.

To answer the case study questions, you will need to reference information that is provided in the case. Case studies and associated questions might contain exhibits or other resources that provide more information about the scenario described in the case. Information provided in an individual question does not apply to the other questions in the case study.

A Review Screen will appear at the end of this case study. From the Review Screen, you can review and change your answers before you move to the next exam section. After you leave this case study, you will NOT be able to return to it.

To start the case study

To display the first question in this case study, select the “Next” button. To the left of the question, a menu provides links to information such as business requirements, the existing environment, and problem statements. Please read through all this information before answering any questions. When you are ready to answer a question, select the “Question” button to return to the question.

Overview

Company Information
* Contoso, Inc. is a renewable energy provider that operates solar and wind farms across North America.

### Existing Environment

Azure Environment
* Contoso has a single Azure Databricks workspace named Workspace1 in the West US Azure region. Workspace1 is enabled for Unity Catalog.
Workspace1 contains all-purpose clusters for both development and production workloads.

The company's Azure environment contains:
* In the West US, Central US, and East US Azure regions, Azure event hubs that stream telemetry data and an Azure Data Lake Storage Gen2 account in each region for each hub
* A single Azure SQL database in the West US region that hosts enterprise resource planning (ERP) data
* An Azure Database for PostgreSQL server in the West US region that stores operational maintenance data

**Data Environment**

Contoso ingests the following operational and business data:
* Telemetry data: More than 40,000 IoT sensors across 28 sites emit JSON telemetry events every few seconds. Each site sends the events to the nearest event hub, which writes the data into the corresponding Data Lake Storage Gen2 account. These files frequently experience schema drift.
* Maintenance logs: Maintenance systems generate historical repair logs, daily incremental updates, technician notes, and unstructured attachments that are stored in the Data Lake Storage Gen2 accounts.
* Operational maintenance data: Structured operational maintenance data is stored on the Azure Database for PostgreSQL server.
* External weather data: Hourly weather forecasts are retrieved from a REST API and written to the Data Lake Storage Gen2 accounts.
* ERP data: Daily CSV extracts of 50 to 100 GB contain equipment metadata, work orders, and purchase order information.

### Problem Statements

The company’s existing analytics environment has several issues:

Ingestion
* Telemetry pipelines fall behind during peak loads.
* Telemetry ingestion fails when schema drift occurs.
* Streaming pipelines reprocess events after a pipeline restarts.

Compute
* Production and development workloads run on the same all-purpose clusters.
* Production and development workloads do NOT support autoscaling or workload isolation.

Governance
* The ERP data is duplicated across systems and development teams.
* Naming conventions are inconsistent across development teams, regions, and products.
* Ownership of the IoT sensors changes over time, and analysts must track the full history of the ownership.
* Occasionally, equipment manufacturers must correct data-entry mistakes in equipment names. Historical values are NOT required.

Pipeline operations
* Pipelines lack resiliency, alerting, and centralized scheduling.

### Requirements

**Planned Changes**

Contoso plans to implement the following changes:
* Implement scalable data pipeline orchestration.
* Create a managed analytics catalog in Unity Catalog.
* Implement a consistent approach to creating curated datasets.
* Establish a centralized governance model across ingestion, cleansed, and curated layers.
* Grant data engineers access to the ERP tables by using minimal development effort.
* Adopt a compute strategy that isolates production workloads and supports autoscaling.
* Adopt a slowly changing dimension (SCD) approach to address current data modeling issues.

**Technical Requirements**

Contoso identifies the following environment and compute requirements:
* Ensure that production ingestion workloads run on compute clusters that can scale automatically during telemetry spikes.
* Provide fast and consistent performance for business intelligence (BI) workloads.
* Prevent development activity from affecting production pipelines.
* Production ingestion workloads must run as scheduled, non-interactive pipelines rather than on shared interactive development clusters.

Contoso identifies the following data ingestion and processing requirements:
* Auto-scale ingestion pipelines to handle bursty workloads.
* Handle schema drift for the maintenance and telemetry data.
* Ingest file-based telemetry data by using minimal operational effort.
* Store all the ingested data in a format that supports incremental processing.
* Support the continuous ingestion of telemetry data from the event hubs by using exactly-once semantics.
* Support the ingestion of the structured maintenance data from the Azure Database for PostgreSQL server.
* Build a new telemetry pipeline that ingests raw events from the event hubs, cleanses the data, and publishes curated tables to Unity Catalog.
* Ensure that the Apache Spark Structured Streaming pipelines reading from the event hubs write the data into a managed Delta table named telemetry.raw_events. The pipelines must support schema drift and resume processing after failures without reprocessing the data.

Contoso identifies the following data modeling and optimization requirements:
* Build curated tables that standardize business logic.
* Overwrite equipment metadata attributes, such as name, manufacturer, model, and commissioning date, when the attributes change. Historical values are NOT required.

Contoso identifies the following pipeline deployment and operation requirements:
* Orchestrate multi-step ingestion and transformation workflows.
* Define a clear execution order and dependencies.
* Automatically retry failed steps and notify operators.
* Schedule ingestion and transformation workloads consistently.

**Governance Requirements**

Contoso identifies the following governance requirements:
* Centralize the metadata catalog.
* Provide isolated development areas that follow standard naming conventions.
* Establish a consistent structure for organizing raw, cleansed, and curated data.
* Provide a read-only mechanism to reference the ERP data through a foreign catalog.

**Business Requirements**

Contoso identifies the following business requirements:
* Improve ingestion reliability and reduce operational effort.
* Standardize data definitions across development teams.

## Question #1 - Case Study: Contoso

You need to configure compute for the ingestion of telemetry data. The solution must meet the data ingestion and processing requirements.
What should you do?

* A. Move the ingestion pipelines to shared compute.
* **B. Enable Photon acceleration for a job compute cluster.**
* C. Increase an all-purpose cluster to a larger fixed node type.
* D. Disable autoscaling for a job compute cluster.

**Key Requirement Mapping & Explanation**

Production Workload Isolation & Non-Interactive Requirement:
* Requirement: "Production ingestion workloads must run as scheduled, non-interactive pipelines rather than on shared interactive development clusters."
* Requirement: "Prevent development activity from affecting production pipelines."
* Application: Production ingestion must move off shared interactive all-purpose clusters (eliminating options A and C) and run on dedicated, non-interactive Job Compute Clusters.

High-Performance Streaming Ingestion & Cost Optimization:
* Requirement: "Telemetry pipelines fall behind during peak loads."
* Requirement: "Auto-scale ingestion pipelines to handle bursty workloads."
* Application: High-frequency JSON telemetry streaming from Event Hubs and file sinks requires high CPU throughput for parsing and writing to Delta tables (telemetry.raw_events). Photon acceleration uses native C++ vectorized execution to dramatically accelerate streaming ingestion, state handling, and Delta writes under bursty peak loads while maintaining lower execution runtimes.

## Question #2
You have an Azure Databricks workspace.
You are creating a Lakeflow Spark Declarative Pipelines (SDP) pipeline that scales automatically.
You need to configure compute for the pipeline. The solution must minimize operational costs and effort.
What should you use?

* A. the existing SQL warehouse
* B. an all-purpose cluster that uses autoscaling
* **C. a job cluster that uses autoscaling**
* D. a single-node, all-purpose cluster

Why Option C is correct: For production pipelines—including Lakeflow Spark Declarative Pipelines (DLT)—using an autoscaling Job Cluster provides the best balance of cost optimization and operational efficiency. Job clusters are ephemeral (automatically provisioned when the pipeline starts and terminated when it finishes), charged at a significantly lower DBU rate than All-Purpose clusters, and dynamically adjust node counts up and down based on data processing demand.

## Question #3

DRAG DROP
You have an Azure Databricks workspace that contains an all-purpose compute cluster named Cluster1. Cluser1 is used for interactive development.
You need to configure Cluster1 to meet the following requirements:
Automatically add and remove worker nodes based on workload demand.
Automatically shut down when the cluster has been idle for a specific period.
What should you configure for each requirement? To answer, drag the appropriate options to the correct requirements. Each option may be used once, more than once, or not at all. You may need to drag the split bar between panes or scroll to view content.
NOTE: Each correct selection is worth one point.

Options
* Auto termination   
* Autoscaling   
* Max workers   
* Min workers   
* Photon acceleration   
* Spot instances   
* The driver node type   

Answer 
* Automatically add and remove worker nodes: Autoscaling   
* Automatically shut down: Auto termination

## Question #4
You have an Azure Databricks workspace that is attached to a Unity Catalog metastore named metastore1, metastore1 contains a catalog named catalog1.
You need to create a new schema named schema2 that meets the following requirements:
Is contained in catalog1
Uses abfss://container@storageaccount.dfs.core.windows.net/data as the managed location
Which SQL statement should you execute?

* A. CREATE SCHEMA catalog1.schema2 LOCATION ‘abfss://container@storageaccount.dfs.core.windows.net/data’;
* **B. CREATE SCHEMA catalog1.schema2 MANAGED LOCATION ‘abfss://container@storageaccount.dfs.core.windows.net/data’;**
* C. CREATE CATALOG schema2 MANAGED LOCATION ‘abfss://container@storageaccount.dfs.core.windows.net/data’;
* D. CREATE SCHEMA catalog1.schema2 WITH DBPROPERTIES (LOCATION-’abfss://container@storageaccount.dfs.core.windows.net/data’);

Key Technical Justification
* Unity Catalog Syntax for Managed Storage: In Databricks Unity Catalog, specifying a dedicated cloud storage path for a schema's managed tables requires the MANAGED LOCATION clause.
* Catalog and Schema Namespace Qualification: To create schema2 inside catalog1, the full two-tier namespace catalog1.schema2 is specified in the CREATE SCHEMA DDL statement.

## Question #5
You have an Azure Databricks workspace named Workspace1.
You create a compute cluster named Cluster1 that will be used to ingest data.
You need to install the required libraries on Cluster1. The solution must use Unity Catalog for access control.
What should you do?

* A. Install the libraries by using pip3.
* B. Create a custom dependency management script and run the script from a Databricks notebook.
* **C. Upload the libraries to Workspace1 and install the libraries on Cluster1.**
* D. Install the libraries on Cluster1 and manually restart the cluster.

Key Technical Justification
* Governance & Unity Catalog Integration: In Databricks environments governed by Unity Catalog, managing dependencies as centralized workspace artifacts (workspace files, volumes, or workspace-level libraries) provides unified access control, lineage, and auditability.
* Centralized Lifecycle Management: Uploading the library package directly to the workspace allows administrators and data engineers to manage permissions via Unity Catalog/workspace RBAC and centrally attach/install the library to Cluster1 through the compute interface.

## Question #6
DRAG DROP
You have an Azure Databricks workspace that is enabled for Unity Catalog and contains a catalog named finance, finance contains two schemas named default and procurement.
You need to create a table named assets in the procurement schema, assets must contain the following columns:
asset_id
asset_type
asset_name
How should you complete the SQL statement? To answer, drag the appropriate values to the correct targets. Each value may be used once, more than once, or not at all. You may need to drag the split bar between panes or scroll to view content.
NOTE: Each correct selection is worth one point.

**Values**

* `assets`
* `CATALOG finance`
* `CATALOG hive_metastore`
* `finance`
* `SCHEMA procurement`
* `TABLE assets`

---

**Answer Area**

USE [ **CATALOG finance** ] ;

USE [ **SCHEMA procurement** ] ;

CREATE [ **TABLE assets** ] (
    asset_id INT,
    asset_name STRING,
    asset_type STRING
) ;

## Question #7
You have an Azure Databricks workspace that contains an all-purpose cluster named Cluster1.
You need to configure Cluster1 to meet the following requirements:
Scale up automatically when workloads increase
Scale down automatically when workloads decrease
Minimize costs
Which two actions should you perform? Each correct answer presents part of the solution.
NOTE: Each correct selection is worth one point.

* A. Disable Photon acceleration.
* **B. Enable autoscaling for Cluster1.**
* C. Apply a compute policy that enables users to manage the cluster settings.
* D. Specify a fixed number of workers.
* **E. Configure Cluster1 to terminate after 30 minutes of inactivity.**

## Question #8
You have an Azure Databricks workspace that is enabled for Unity Catalog.
You have an Apache Spark Structured Streaming job that writes data to a Delta table.
After the cluster restarts, the streaming job reprocesses previously ingested data.
You need to prevent the streaming job from reprocessing the data after the cluster restarts.
What should you do?

* **A. Configure a checkpoint location for the streaming query.**
* B. Increase the trigger interval of the streaming query.
* C. Enable change data feed (CDF) for the target table.
* D. Configure a watermark for the streaming query.

## Question #9
You have an Azure Databricks workspace that is enabled for Unity Catalog and contains a managed Delta table named Table1.
Table1 is written by batch jobs every hour and is queried frequently by filtering two columns named CustomerId and EventDate.
You expect Table1 to grow significantly over time.
The rows in Table1 are frequently updated and deleted to support compliance requests.
You need to keep query performance consistent as Table1 grows. The solution must minimize update and deletion effort.
What should you include in the solution? To answer, select the appropriate options in the answer area.
NOTE: Each correct selection is worth one point.

**Answer Area**

To optimize query performance, implement:
* **Liquid clustering**
* Partitioning
* Z-ordering

To optimize updates and deletions:
* Disable deletion vectors.
* **Enable deletion vectors.**
* Run the VACUUM command after each batch load.

**Technical Justification**
1. Query Performance Optimization: Liquid Clustering
* Flexibility & High Cardinality: Traditional partitioning creates rigid file layouts and suffers from small file issues or partition skew when partition keys change or grow large. Z-ordering requires frequent and costly manual re-sorting.
* Databricks Recommendation: Liquid clustering replaces both partitioning and Z-Ordering. It allows clustering on multiple columns (such as CustomerId and EventDate), dynamically adjusts as data grows, and avoids the need to rewrite historical data files during cluster adjustments.
2. Update & Deletion Optimization: Enable Deletion Vectors
* Reducing Write Amplification: Standard Delta Lake operations rewrite entire data files whenever a single row is updated or deleted.
* Lightweight Soft-Deletes: Deletion vectors optimize UPDATE and DELETE commands by recording soft-deletes in small secondary bitmap files rather than rewriting full Parquet data files. This minimizes compute time and write I/O during compliance requests (e.g., GDPR/CCPA deletions).

## Question #10
You have an Azure Databricks workspace that contains a cluster named Cluster1.
Performance monitoring shows that Cluster1 is consistently overprovisioned for its batch workload:
CPU utilization remains below 20 percent, including peak processing periods.
The workload is highly predictable and does not spike.
The current node type already meets the workload requirements.
You need to reduce compute costs without increasing job duration.
What should you do?

* A. Enable Photon acceleration.
* B. Configure Cluster1 to use a larger node type.
* C. Decrease the autotermination timeout of Cluster1.
* **D. Disable autoscaling and reduce the number of worker nodes.**

**Key Technical Justification**
* Overprovisioned Compute: The cluster's CPU utilization stays below 20%, even during peak periods, indicating that too many worker nodes are allocated for the actual processing load.
* Predictable Workload: Because the workload is predictable and does not experience unexpected spikes, dynamic worker scaling is unnecessary.
* Right-Sizing Workers: Disabling autoscaling and reducing the fixed worker node count directly reduces the active Virtual Machine (VM) overhead and Databricks Units (DBU) consumption without affecting job duration, as the remaining nodes have ample head-room to process the load.

## Question #11
You have an Azure Databricks workspace.
You are creating a Lakeflow Spark Declarative Pipelines (SDP) pipeline that scales automatically.
You need to configure compute for the pipeline. The solution must minimize operational costs and administrative effort.
What should you use?

* **A. serverless compute**
* B. a single-node, all-purpose cluster
* C. an all-purpose cluster that uses autoscaling
* D. an existing SQL warehouse
* E. a job cluster that uses autoscaling

**Key Technical Justification**
* Zero Administrative Effort: Serverless compute for pipelines (including Delta Live Tables / Lakeflow Spark Declarative Pipelines) eliminates the need to configure, tune, or manage underlying virtual machines, driver/worker node sizes, initialization scripts, or cloud quotas.
* Minimal Operational Costs: Serverless compute provisions resources instantly on-demand and scales dynamically per pipeline execution. It charges strictly for actual compute time down to the second, avoiding idle compute costs and execution delays associated with cluster cold-starts.

## Question #12
You have an Azure Databricks solution that was developed by multiple engineers and deployed to development, test, and production environments.
You need to implement an application lifecycle management (ALM) process that meets the following requirements:
Deploys and provides source control for Databricks notebooks, workflows, and jobs in a consistent and repeatable way
Parameterizes the target deployment environment
What should you include in the solution?

* A. the export and import of Databricks workspaces
* B. Databricks resources managed by using the Databricks Terraform provider
* C. Git folders and manual promotion
* **D. Declarative Automation Bundles in Git**

## Question #13
HOTSPOT
You have an Azure Databricks workspace that contains a cluster named Cluster1.
Cluster1 has the following characteristics:
Configured as a single node cluster
Uses a general purpose virtual machine node type
The cluster runtime environment has the following configurations:
Uses Databricks Runtime for Machine Learning (Databricks Runtime ML)
Includes common machine learning libraries
Supports Python workloads
For each of the following statements, select Yes if the statement is true. Otherwise, select No.
NOTE: Each correct selection is worth one point.

**Answer Area**

| Statements | Yes | No |
| :--- | :---: | :---: |
| Cluster1 can be used to train deep learning models that require GPU acceleration. | ☐ | ☒ |
| Cluster1 can distribute machine learning workloads across multiple nodes. | ☐ | ☒ |
| Cluster1 can run Python workloads that rely on preinstalled machine learning libraries. | ☒ | ☐ |

**Technical Justification**

Cluster1 can be used to train deep learning models that require GPU acceleration: No
* Reason: Cluster1 is configured with a General Purpose virtual machine node type (such as Standard_DS3_v2). GPU-accelerated workloads require GPU-enabled VM node types (e.g., NC-series or ND-series instances).

Cluster1 can distribute machine learning workloads across multiple nodes: No
* Reason: Cluster1 is explicitly configured as a Single-Node cluster. Single-node clusters consist of a single VM acting as both driver and worker, meaning Spark execution cannot be distributed across multiple worker nodes.

Cluster1 can run Python workloads that rely on preinstalled machine learning libraries: Yes
* Reason: The cluster uses Databricks Runtime for Machine Learning (Databricks Runtime ML), which comes pre-packaged with popular open-source ML libraries (such as scikit-learn, PyTorch, TensorFlow, pandas, and numpy) and supports Python workloads natively.

## Question #14
You have an Azure Databricks workspace that contains the objects shown in the following table.

| Name | Type |
| :--- | :--- |
| Catalog1 | Catalog |
| Schema1 | Schema |
| Sales1 | Table |
| Notebook1 | Notebook |
| Space1 | AI/BI Genie space |

Users often use the following words to refer to a sale: transaction, event, order, and invoice.
You need to create a knowledge store. The solution must ensure that when the users use any of the words in Space1, Genie queries the Sales1 table. Any other Genie spaces must remain unaffected.
To which object should you add the instructions?

* A. Sales1
* B. Schema1
* **C. Space1**
* D. Catalog1
* E. Notebook1

**Key Technical Justification**

1. **Space-Scoped Knowledge Instructions:** Databricks AI/BI Genie uses curated instructions (a knowledge store) defined within a specific Genie space to guide natural language processing, map domain-specific jargon/synonyms (e.g., mapping *transaction*, *event*, *order*, and *invoice* to sales queries), and enforce business logic.
2. **Isolation & Scoping Requirements:** Adding the instructions directly to **Space1** ensures that the customized synonyms and query behavior are isolated exclusively to that space without affecting or altering other Genie spaces, catalogs, or tables.

## Question #15
You manage Declarative Automation Bundles by using the Databricks CLI.

You run the following command in a terminal window.

databricks bundle init

What occurs when you run the command?

* A. The bundle configuration is validated.
* **B. A new Declarative Automation Bundles project structure is created.**
* C. Bundle-defined resources are deployed to the Databricks workspace.
* D. Jobs or pipelines defined in the bundle are run.

## Question #16 - Case Study: Contoso
You need to recommend a compute type for the production ingestion workloads and BI workloads. The solution must meet the environment and compute requirements.

What should you recommend for each type of workload? To answer, select the appropriate options in the answer area.

NOTE: Each correct selection is worth one point.

**Answer Area**

**Production ingestion:**

* All-purpose compute
* **Job compute**
* Serverless SQL warehouse
* Shared compute

**BI:**

* All-purpose compute
* Job compute
* **Serverless SQL warehouse**
* Shared compute

**Justification**

1. **Production Ingestion $\rightarrow$ Job compute:**
* **Requirement:** "Production ingestion workloads must run as scheduled, non-interactive pipelines rather than on shared interactive development clusters" and "isolate production workloads and support autoscaling."
* **Reason:** Job compute automatically provisions isolated, non-interactive clusters specifically for running automated jobs/pipelines. It terminates as soon as the task finishes, supports autoscaling during telemetry spikes, and costs ~50% less in DBUs compared to All-purpose interactive compute.

2. **BI Workloads $\rightarrow$ Serverless SQL warehouse:**
* **Requirement:** "Provide fast and consistent performance for business intelligence (BI) workloads."
* **Reason:** Serverless SQL warehouses provide instant startup times, auto-scaling concurrency, and are specifically optimized for running BI and ad-hoc SQL analytical queries without the cold-start delays or management overhead of standard Spark clusters.

# Topic 2: Secure and govern Unity Catalog objects

## Question #17 - Case Study: Contoso
You need to organize Unity Catalog. The solution must meet the governance requirements.
What should you do?

* A. Use a single shared schema for all the development teams and rely on table-level permissions for isolation.
* B. Enable the development teams to create objects directly in the default catalog and schema.
* C. Create a separate catalog for each development team and enable each team to choose its own schema names.
* **D. Create a shared development catalog, enforce a standardized naming convention, and assign each development team its own schema.**

**D. Create a shared development catalog, enforce a standardized naming convention, and assign each development team its own schema.**

---

**Justification:**

* **Governance Requirements:** The scenario explicitly requires Contoso to *"Provide isolated development areas that follow standard naming conventions"* and solve the problem where *"Naming conventions are inconsistent across development teams, regions, and products."*
* **Why Option D is Correct:** Assigning a dedicated schema per development team inside a shared development catalog (e.g., `dev_catalog.team_alpha`, `dev_catalog.team_beta`) provides clear, isolated sandboxes for each team while maintaining centralized governance and consistent naming standards across the workspace.

## Question #18
DRAG DROP
You have an Azure Databricks workspace named Workspace1 that is attached to a Unity Catalog metastore named metastore1.
You need to register an Azure Storage account named account1 that has a hierarchical namespace enabled as an external location. The external location must use a managed identity to authenticate to account1 and the solution must follow the principle of least privilege.
Which three actions should you perform in sequence? To answer, move the appropriate actions from the list of actions to the answer area and arrange them in the correct order.

**Actions**
* Assign the Storage Blob Data Owner role to the access connector.
* Assign Workspace1 the Storage Blob Data Contributor role for account1.
* Register the access connector as a storage credential in metastore1.
* Create a Databricks access connector.
* Assign the Storage Blob Data Contributor role to the access connector.
* Register the access connector as a storage credential in Workspace1.

**Correct Order in Answer Area**

1. **Create a Databricks access connector.**
2. **Assign the Storage Blob Data Contributor role to the access connector.**
3. **Register the access connector as a storage credential in metastore1.**

**Justification & Step Breakdown**

1. **Create a Databricks access connector:**
An Azure resource named *Access Connector for Azure Databricks* contains the system-assigned managed identity used by Unity Catalog to securely authenticate to ADLS Gen2 without managing keys or secrets.
2. **Assign the Storage Blob Data Contributor role to the access connector:**
To grant read/write access to `account1` while adhering to the **principle of least privilege**, the access connector is assigned **Storage Blob Data Contributor** (not *Owner*, which grants unnecessary administrative access).
3. **Register the access connector as a storage credential in metastore1:**
In Unity Catalog, storage credentials are owned and managed at the **metastore level** (`metastore1`), not at individual workspace levels (`Workspace1`). Once registered in the metastore, users can create External Locations referencing this credential.

## Question #19
HOTSPOT
You have an Azure Databricks workspace that is enabled for Unity Catalog.
You need to ensure that data lineage is captured and can be reviewed for tables accessed by Databricks notebooks and jobs. The solution must minimize administrative effort.
Which compute configuration should you use to capture the data lineage and what should you use to review the data lineage? To answer, select the appropriate options in the answer area.
NOTE: Each correct selection is worth one point.

Here is the text extracted from the dropdown menus in the image:

**Answer Area**

**Capture:**

* A serverless cluster
* A single-user cluster
* An interactive cluster
* **A Unity Catalog-enabled cluster**

**Review:**

* Log Analytics
* **Catalog Explorer**
* Azure Data Explorer
* Directed Acyclic Graph (DAG)

**Explanation**

1. **Capture $\rightarrow$ A Unity Catalog-enabled cluster**
* **Requirements:** Unity Catalog automatically captures runtime data lineage across SQL, Python, Scala, and R workloads down to the table and column level.
* **Reason:** For lineage to be auto-captured by Unity Catalog, execution workloads must run on compute clusters configured with Unity Catalog access modes (Shared or Single User access mode running Databricks Runtime 11.3 LTS or higher). Standard legacy non-UC clusters do not emit lineage telemetry to Unity Catalog.

2. **Review $\rightarrow$ Catalog Explorer**
* **Requirements:** Reviewing lineage graphs and table/column-level dependencies with minimal administrative effort.
* **Reason:** **Catalog Explorer** provides an intuitive, built-in visual graph interface under the table's **Lineage** tab in Azure Databricks, allowing users to trace upstream sources and downstream dependencies interactively without writing custom logging queries.

## Question #20
HOTSPOT
You have an Azure Databricks workspace.
You have an Azure key vault named kv-secure that stores a secret named storageKey. The value of storageKey is managed and updated by the cloud security team at your company.
You need to enable a Databricks notebook named Notebook1 to retrieve the value of storageKey securely at runtime. The solution must follow the principle of least privilege and always retrieve the latest value.
What should you do? To answer, select the appropriate options in the answer area.
NOTE: Each correct selection is worth one point.

Here is the text extracted from the dropdown menus in the image:

**Answer Area**

**Expose storageKey to Databricks by using:**

* A Databricks access connector
* A Databricks-backed secret scope
* **A Key Vault-backed secret scope**

**Retrieve storageKey from within Notebook1 by using:**

* **dbutils.secrets.get**
* dbutils.secrets.list
* spark.conf.get

**Explanation**

1. **Expose storageKey to Databricks by using $\rightarrow$ A Key Vault-backed secret scope**
* **Requirements:** The secret is stored in Azure Key Vault (`kv-secure`) and updated dynamically by the cloud security team. The solution must always retrieve the latest value.
* **Reason:** Creating an **Azure Key Vault-backed secret scope** links Databricks directly to `kv-secure`. Databricks fetches secret values read-only at runtime on demand. When the security team rotates or updates `storageKey` in Key Vault, Databricks automatically reads the updated value without requiring manual secret syncs. In contrast, a Databricks-backed secret scope stores static values directly inside the Databricks control plane database.

2. **Retrieve storageKey from within Notebook1 by using $\rightarrow$ dbutils.secrets.get**
* **Requirements:** Safely fetch the secret value inside `Notebook1`.
* **Reason:** `dbutils.secrets.get(scope="<scope-name>", key="storageKey")` safely fetches the secret value at runtime while automatically redacting it (`[REDACTED]`) from notebook outputs, logs, and Spark UI traces.
* `dbutils.secrets.list` only lists metadata (keys/scopes), and `spark.conf.get` is used for retrieving Spark session parameters, not secrets from a secret scope.

## Question #21
HOTSPOT
You have an Azure Databricks workspace that is enabled for Unity Catalog and contains a catalog named Catalog1. Catalog1 contains a schema named Schema1 and a table named Table1.
You need to ensure that access to the data in Table1 is controlled by using attribute-based access control (ABAC).
What should you apply to Table1, and how should you control access for users? To answer, select the appropriate options in the answer area.
NOTE: Each correct selection is worth one point.

Here is the text extracted from the dropdown menus in the image:

**Answer Area**

**Apply to Table1:**
* **A governed tag**
* A table privilege
* A workspace permission

**To control user access:**
* Create a dynamic view to restrict access.
* **Create a Unity Catalog access policy.**
* Grant the users the SELECT permission for Table1.

**Explanation**

1. **Apply to Table1 $\rightarrow$ A governed tag**
* **Requirements:** Implement **Attribute-Based Access Control (ABAC)** on `Table1`.
* **Reason:** ABAC relies on tagging catalog objects with metadata attributes. In Unity Catalog, **governed tags** (or tag objects) are applied to catalogs, schemas, tables, or columns (e.g., tagging `Table1` with `PII = High` or `Department = Finance`) to establish the metadata criteria used by access policies.

2. **To control user access $\rightarrow$ Create a Unity Catalog access policy.**
* **Requirements:** Dynamically control access based on attributes rather than explicit per-table grants.
* **Reason:** Attribute-Based Access Control (ABAC) in Unity Catalog uses **access policies** that evaluate the tags applied to objects alongside user session context attributes (such as user group membership). Instead of issuing explicit individual `GRANT SELECT` statements on every table, an access policy dynamically grants or restricts permissions across all assets matching specific governed tags. Dynamic views are used for explicit row/column masking rules rather than ABAC policy management.

## Question #22
HOTSPOT
You have an Azure Databricks workspace that is enabled for Unity Catalog.
You need to implement a data lifecycle and expiration solution that meets the following requirements:
Transaction logs and deleted data files that are older than 90 days must be removed from Delta tables to reclaim storage.
All the tables must remain available for querying during the cleanup process.
Administrative effort must be minimized.
What should you do for each requirement? To answer, select the appropriate options in the answer area.
NOTE: Each correct selection is worth one point.

**Answer Area**

**Data lifecycle control:**
* Set timeUntilArchived to 90.
* Set logRetentionDuration to 90.
* **Set deletedFileRetentionDuration to 90.**
* Tag tables that contain retention metadata.

**Expiration cleanup:**
* **Run the VACUUM command.**
* Run the OPTIMIZE command.
* Drop and recreate the tables.
* Use scheduled DELETE operations in jobs.

**Explanation**

1. **Data lifecycle control $\rightarrow$ Set deletedFileRetentionDuration to 90.**
* **Requirements:** Define table retention rules so that data files removed or replaced via updates/deletes older than 90 days are flagged for physical deletion.
* **Reason:** In Delta Lake, table properties control retention thresholds. `delta.deletedFileRetentionDuration = "interval 90 days"` specifies how old a unreferenced/deleted file must be before `VACUUM` permanently deletes it from underlying storage. `logRetentionDuration` governs how far back transaction log commit entries are kept for time travel, but setting `deletedFileRetentionDuration` directly governs storage cleanup thresholds for data files.

2. **Expiration cleanup $\rightarrow$ Run the VACUUM command.**
* **Requirements:** Physically delete files older than the retention threshold to reclaim storage without disrupting queries.
* **Reason:** Executing `VACUUM table_name` permanently deletes unreferenced data files older than the retention period (`deletedFileRetentionDuration`). Because Delta Lake uses optimistic concurrency control and ACID snapshot isolation, tables remain completely available for ongoing reads/queries while `VACUUM` runs in the background.
* `OPTIMIZE` compacts small files but does not delete old versions, dropping/recreating tables interrupts live queries, and `DELETE` operations only add tombstone records to transaction logs rather than freeing physical storage space.

## Question #23
You have an Azure Databricks workspace that is enabled for Unity Catalog and contains a managed Delta table named Table1. Table1 stores customer data.
You need to implement a data retention solution that meets the following requirements:
Deleted data must be retained for 30 days to support audits.
Deleted data that is older than 30 days must be removed permanently.
The solution must minimize administrative effort
Which two properties should you configure? Each correct answer presents part of the solution.
NOTE: Each correct selection is worth one point.

* A. delta.timeUntilArchived
* B. delta.enableDeletionVectors
* **C. delta.logRetentionDuration**
* **D. delta.deletedFileRetentionDuration**
* E. delta.autoOptimize.autoCompact

**Explanation**

1. **`delta.deletedFileRetentionDuration` (Property D):**
* **Role:** Controls how long removed/overwritten data files (such as records modified or deleted via `DELETE` or `MERGE`) are kept in storage before they are candidate files for physical cleanup via `VACUUM`.
* **Configuration:** Setting `delta.deletedFileRetentionDuration = 'interval 30 days'` ensures that deleted data files are retained for exactly 30 days to support audit queries and time travel, and can be permanently removed by `VACUUM` once they cross the 30-day threshold.

2. **`delta.logRetentionDuration` (Property C):**
* **Role:** Controls how long transaction log history (`_delta_log`) is kept for time travel and auditing.
* **Configuration:** Setting `delta.logRetentionDuration = 'interval 30 days'` guarantees that audit queries can inspect the transaction history up to 30 days ago, while allowing older log commits to be automatically cleaned up.

## Question #24
You have an Azure Databricks workspace that is enabled for Unity Catalog and contains two catalogs named Catalog1 and Catalog2.
An external application uses a service principal named SP1 to connect to a SQL warehouse.
You need to ensure that SP1 can query the data in Catalog1 and Catalog2. The solution must follow the principle of least privilege.
Which permissions should you grant to SP1 for the catalogs?

* A. USE SCHEMA and SELECT
* B. USE CATALOG and SELECT
* **C. USE CATALOG, USE SCHEMA, and SELECT**
* D. USE CATALOG and USE SCHEMA

**Justification**

In Unity Catalog's hierarchical privilege model, accessing a table or view requires permissions at every level of the object hierarchy (`Catalog` $\rightarrow$ `Schema` $\rightarrow$ `Table/View`):

1. **`USE CATALOG` on Catalog1 and Catalog2:** Grants the service principal (`SP1`) permission to traverse and access the catalog namespace containers.
2. **`USE SCHEMA` on the schemas within those catalogs:** Grants `SP1` permission to traverse and access the schema namespace containers inside the catalogs.
3. **`SELECT` on the target tables or views (or at the schema/catalog level):** Grants `SP1` read-level access to query the underlying data rows and columns.

Without all three privileges (`USE CATALOG`, `USE SCHEMA`, and `SELECT`), queries executed by `SP1` via the SQL Warehouse will fail due to missing scope or object privileges.

## Question #25
You have an Azure Databricks workspace that is enabled for Unity Catalog and contains a catalog named Catalog1. Catalog1 contains a table named Transactions. Transactions contains the following columns:
transaction_id
customer_name
email_address
credit_card_number
transaction_amount
You need to ensure that business analysts can query all the rows in the Transactions table. The solution must meet the following requirements:
Prevent the analysts from seeing the full values in the email_address and credit_card_number columns.
Ensure that the analysts can see only the values after the @ character in each email address.
Ensure that the analysts can see only the last four digits of each credit card number.
Enable the analysts to query the table without errors.
Follow the principle of least privilege.
What should you do?

* A. Grant the analysts the SELECT permission for the Transactions table and apply column-level encryption.
* B. Grant the analysts the SELECT permission for columns that do NOT contain sensitive data.
* C. Grant the analysts the SELECT permission for the Transactions table and implement row-level filters.
* **D. Grant the analysts the SELECT permission for the Transactions table and apply column masks to email_address and credit_card_number.**

## Question #26
HOTSPOT
You have an Azure Databricks workspace that is enabled for Unity Catalog and contains a catalog named catalog1.
You have a group named group1.
You plan to create a schema named schema1 in catalog1.
You need to ensure that group1 meets the following requirements:
Can create tables in schema1
Can modify and query tables
Cannot grant permissions for the schema and its objects
How should you complete the SQL statements? To answer, select the appropriate options in the answer area.
NOTE: Each correct selection is worth one point.

**Answer Area**

```sql
CREATE SCHEMA catalog1.schema1;

GRANT [ Dropdown 1 ] ON SCHEMA catalog1.schema1 [ Dropdown 2 ]

```

**Dropdown 1 (Privileges):**

* USAGE
* **USAGE, CREATE TABLE**
* USAGE, MODIFY

**Dropdown 2 (Recipient):**

* TO CATALOG catalog1
* **TO ROLE group1**
* TO SCHEMA schema1

**Explanation**

1. **Dropdown 1 $\rightarrow$ USAGE, CREATE TABLE**
* **Requirements:** `group1` must be able to create tables (`CREATE TABLE`) in `schema1` and access/traverse the schema (`USAGE`).
* **Reason:** In Unity Catalog, granting `USAGE` and `CREATE TABLE` at the schema level provides full operational permissions to create tables and manage tables created within that schema. In Unity Catalog's default permission model, the creator of a table automatically becomes its **owner**, giving them full permissions to query (`SELECT`), modify (`MODIFY`), and manage data inside that table without requiring explicit `GRANT OPTION` or ownership of the parent schema itself.

2. **Dropdown 2 $\rightarrow$ TO ROLE group1**
* **Requirements:** Target the principal `group1`.
* **Reason:** In Databricks SQL ANSI syntax for Unity Catalog, privileges are granted to users, groups, or roles using `TO <principal>` syntax (e.g., `TO ROLE group1` or `TO `group1``). `TO CATALOG` and `TO SCHEMA` are invalid target options for a `GRANT` statement recipient.

## Question #27
HOTSPOT
You have an Azure Databricks workspace that is enabled for Unity Catalog.
You need to create an external volume named Volume1 in an existing schema. Volume1 must expose files from an Azure Storage container. The solution must meet the following requirements:
Ensure that authentication does NOT require storing credentials in Databricks.
Ensure that users can access the files, but NOT modify the files.
Follow the principle of least privilege.
Which type of authentication should you configure, and which permission should you grant to the users? To answer, select the appropriate options in the answer area.
NOTE: Each correct selection is worth one point.

**Answer Area**

**Authentication type:**
* A service principal
* **A Databricks access connector**
* A shared access signature (SAS)

**Permission:**
* BROWSE
* **READ VOLUME**
* WRITE VOLUME

**Explanation**

1. **Authentication type $\rightarrow$ A Databricks access connector**
* **Requirements:** Expose files from ADLS Gen2 in an external volume without storing long-lived credentials (like SAS keys or storage account keys) in Databricks.
* **Reason:** An **Azure Databricks Access Connector** contains a system-assigned or user-assigned Managed Identity in Azure Active Directory (Entra ID). Unity Catalog uses this Access Connector to authenticate securely to ADLS Gen2 via Azure Role-Based Access Control (RBAC), eliminating the need to store static secrets or SAS tokens in Databricks.

2. **Permission $\rightarrow$ READ VOLUME**
* **Requirements:** Allow users to read/access files inside `Volume1` while adhering to least privilege by prohibiting modifications.
* **Reason:** In Unity Catalog, volume permissions are granularly separated:
* **`READ VOLUME`** grants read-only access to list and download/read files stored in the volume without modification capabilities.
* **`WRITE VOLUME`** permits adding, editing, or deleting files.
* **`BROWSE`** is a privilege used at the catalog or external location level for discovery rather than reading volume file contents directly.

## Question #28
Note: This section contains one or more sets of questions with the same scenario and problem. Each question presents a unique solution to the problem. You must determine whether the solution meets the stated goals. More than one solution in the set might solve the problem. It is also possible that none of the solutions in the set solve the problem.
After you answer a question in this section, you will NOT be able to return. As a result, these questions do not appear on the Review Screen.
You have an Azure Databricks workspace named Workspace1 that contains a lakehouse and is enabled for Unity Catalog.
You have a connection to a Microsoft SQL Server database named DB1.
You need to expose the schemas and tables of DB1 to meet the following requirements:
The schemas and tables can be queried in Databricks.
The schemas and tables appear alongside other Unity Catalog objects.
The data is NOT copied into Databricks-managed storage.
Solution: You create a Lakeflow Connect pipeline and connect it to DB1.
Does this meet the goal?

* A. Yes
* **B. No**

**Explanation**

* **Requirement:** Expose SQL Server schemas and tables in Databricks alongside Unity Catalog objects for live querying **without copying data into Databricks-managed storage**.
* **Why the solution fails:** **Lakeflow Connect** is a data ingestion pipeline feature designed to replicate/copy data from source systems (like SQL Server) into Databricks Delta Lake tables. Because it copies data into Databricks storage, it violates the requirement that data must **NOT** be copied.

**Correct Approach**

To expose external databases like SQL Server as Unity Catalog objects and query them in-place without copying data, you must use **Lakehouse Federation**. By creating a **Foreign Connection** and a **Foreign Catalog** in Unity Catalog, Databricks queries the source database directly via query pushdown.

## Question #29
Note: This section contains one or more sets of questions with the same scenario and problem. Each question presents a unique solution to the problem. You must determine whether the solution meets the stated goals. More than one solution in the set might solve the problem. It is also possible that none of the solutions in the set solve the problem.
After you answer a question in this section, you will NOT be able to return. As a result, these questions do not appear on the Review Screen.
You have an Azure Databricks workspace named Workspace1 that contains a lakehouse and is enabled for Unity Catalog.
You have a connection to a Microsoft SQL Server database named DB1.
You need to expose the schemas and tables of DB1 to meet the following requirements:
The schemas and tables can be queried in Databricks.
The schemas and tables appear alongside other Unity Catalog objects.
The data is NOT copied into Databricks-managed storage.
Solution: You create a Databricks access connector.
Does this meet the goal?

* A. Yes
* **B. No**

## Question #30
Note: This section contains one or more sets of questions with the same scenario and problem. Each question presents a unique solution to the problem. You must determine whether the solution meets the stated goals. More than one solution in the set might solve the problem. It is also possible that none of the solutions in the set solve the problem.
After you answer a question in this section, you will NOT be able to return. As a result, these questions do not appear on the Review Screen.
You have an Azure Databricks workspace named Workspace1 that contains a lakehouse and is enabled for Unity Catalog.
You have a connection to a Microsoft SQL Server database named DB1.
You need to expose the schemas and tables of DB1 to meet the following requirements:
The schemas and tables can be queried in Databricks.
The schemas and tables appear alongside other Unity Catalog objects.
The data is NOT copied into Databricks-managed storage.
Solution: You create a foreign catalog in Catalog Explorer.
Does this meet the goal?

* **A. Yes**
* B. No

**Explanation**

* **Requirement:** Expose SQL Server schemas and tables in Databricks alongside Unity Catalog objects for live querying **without copying data into Databricks-managed storage**.
* **Why the solution works:** Creating a **foreign catalog** in Unity Catalog (via Catalog Explorer or SQL syntax using Lakehouse Federation) connects Databricks directly to external databases like Microsoft SQL Server (`DB1`).

**How it fulfills all requirements:**

1. **Queryable in Databricks:** Databricks execution engine uses **query pushdown** to send SQL queries directly to `DB1`, reading data live at execution time.
2. **Appears alongside Unity Catalog objects:** The external database schemas, tables, and views mirror seamlessly inside the Unity Catalog object hierarchy as a single catalog namespace.
3. **Zero-Copy Access:** Data stays in the source SQL Server database and is **NOT** copied or ingested into Databricks-managed Delta Lake storage.








