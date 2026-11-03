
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

<html>
<body>
<!--StartFragment--><html><head></head><body><div _ngcontent-ng-c1477163525="" inline-copy-host="" class="markdown markdown-main-panel md-content enable-luminous-fast-follows enable-updated-hr-color tutor-markdown-rendering" id="model-response-message-contentr_671c1fc8f40f82ee" aria-busy="false" aria-live="polite" dir="ltr" style="--animation-duration: 400ms; --fade-animation-function: ease-out; animation: auto ease 0s 1 normal none running none; appearance: none; background: none 0% 0% / auto repeat scroll padding-box border-box rgba(0, 0, 0, 0); border: 0px rgb(31, 31, 31); inset: auto; clear: none; clip: auto; color: rgb(31, 31, 31); columns: auto; contain: none; container: none; content: normal; cursor: auto; cx: 0px; cy: 0px; d: none; direction: ltr; display: block; fill: rgb(0, 0, 0); filter: none; flex: 0 1 auto; flex-direction: row; float: none; gap: normal; hyphens: manual; interactivity: auto; isolation: auto; margin-top: 0px !important; margin-right: 0px !important; margin-bottom: 0px; margin-left: 0px !important; marker: none; mask: none; offset: normal; opacity: 1; order: 0; orphans: 2; outline: rgb(31, 31, 31) none 2.66667px; overlay: none; padding: 0px; page: auto; perspective: none; position: static; quotes: auto; r: 0px; resize: none; rotate: none; rule: 2.66667px rgb(31, 31, 31); rx: auto; ry: auto; scale: none; speak: normal; stroke: none; transform: none; transition: all; translate: none; visibility: visible; widows: 2; x: 0px; y: 0px; zoom: 1; font-family: &quot;Google Sans Text&quot;, sans-serif !important; line-height: 1.15 !important;">
Feature | Data Engineer Associate | Data Engineer Professional
-- | -- | --
Focus | Core platform mechanics, SQL/PySpark syntax, basic DLT concepts. | Advanced performance tuning, edge-case troubleshooting, enterprise governance, CI/CD.
Delta Lake | Standard DDL/DML (CREATE, INSERT, UPDATE, MERGE). | Log mechanics, concurrency control, manual file pruning, VACUUM risks.
Streaming | Auto Loader ingestion and basic stream processing. | Watermarking, stateful joins, CDC merge execution, custom streaming sinks.
Deployment | Workspace UI and basic job scheduling. | Databricks Asset Bundles (DABs), REST API automation, multi-environment CI/CD.

</div></body></html><!--EndFragment-->
</body>
</html>





