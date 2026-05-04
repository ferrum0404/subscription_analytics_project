# Mock Project for end-to-end digital subscription & license management platform
## Business Context
A company operates a digital subscription & license management platform - similar to ecosystems like Netflix, Spotify, or LinkedIn Learning - offering multiple products/services under various subscription tiers (Free Trial, Basic, Premium, Enterprise). The platform manages: 
- Subscription Plans: Monthly/Annual plans across product lines (e.g., Streaming, E-Learning, Cloud Tools, Creative Suite).
- License Keys: Per-seat or per-device license allocation for B2B enterprise customers.
- User Lifecycle: Sign-up → Trial → Conversion → Active → Renewal/Churn.
- Revenue Streams: Recurring subscriptions, license upgrades, add-ons, enterprise deals.

## Requirements
The company needs an end-to-end data analytics platform that: 
- Ingests subscription events, license transactions, and user activity data from multiple sources (transactional DB, event streams via CSV/API, CRM exports).
- Transforms and loads data into a Lakehouse architecture on Azure/Databricks. 
- Orchestrates the data pipeline using Apache Airflow. 
- Applies Machine Learning models to predict churn, forecast Monthly Recurring Revenue (MRR), and segment subscribers. 
- Leverages Azure AI services (AI-900 scope) for sentiment analysis on support tickets and intelligent recommendations. 
- Delivers interactive dashboards for business stakeholders showing key SaaS metrics (MRR, ARR, Churn Rate, LTV, CAC).

## Key SaaS / Subcription Metrics
**Metric** | **Formula/Logic** | **Business Meaning**|
-----------|-------------------|---------------------|
MRR (Monthly Recurring Revenue) | SUM of active subscription monthly prices (annualize yearly plans / 12) | Core revenue health indicator |
ARR (Annual Recurring Revenue) | MRR * 12 | Yearly revenue projection |
Churn Rate | (Cancelled subscriptions in period) / (Active at start of period) * 100 | Customer retention health |
Retention Rate | 1 - Churn Rate | Inverse of churn |
LTV (Lifetime Value) | Average Revenue per user * Average Subscription Lifespan | Long-term customer value |
CAC Ratio | LTV / Customer Acquisition Cost | Unit economics efficiency |
License Utilization | (Allocated seats) / (Max seats) * 100 | B2B license efficiency |
Cohort Retention | % of users from signup cohort still active after N months | Retention over time |
Expansion Revenue | Revenue from upgrades & add-ons | Growth beyond new sales
Net Revenue Retention | (Starting MRR + Expansion - Churn - Contraction) / Starting MRR * 100 | Overall revenue retention

## Time estimation
* Working days, average **6.5 hours** per day
* Overtime optional, **0.5 hour** per day, **2 hours** on weekends
* Holidays: Ancestor Commemoration Day (April 27th, April 30th, May 1st)
* Deadline: May 5th, total *16 working days* starting from April 8th

## Architecture Diagram
![ArchDiagram](ArchDiagram_v8.svg)

## Personal project managementment problem
* Solved by applying "Personal Kanban":
    * Self-management with Trello
    * 6 Phases:
        * **Phase 1:** Setup environment; Generate data
        * **Phase 2:** Build database, datalake for data ingestion
        * **Phase 3:** Build Medallion pipeline
        * **Phase 4:** Apply Sentiment Analysis, Machine Learning
        * **Phase 5:** Build data dashboard
        * **Phase 6:** Prepare for documentation & presentation

## Documents
* 1 docx Prompt Document
* 1 Trello board
* 1 Gitlab repo
* 1 100$ Azure account

## Services & Apps
* Azure SQL Database
* ADLS2 storage account
* Azure Databricks
* Azure ML
* Language
* Airflow and relating orchestration services
* Azure VM

## ERD
```Javascript
%% Using Vietnammese comments
erDiagram
    %% Định nghĩa các bảng và thuộc tính
    users {
        int user_id PK
        string country
        string acquisition_channel
        date signup_date
    }

    products {
        int product_id PK
        string name
        string category "Streaming, E-Learning, v.v."
    }

    subscription_plans {
        int plan_id PK
        int product_id FK
        string tier "Free/Basic/Premium/Enterprise"
        string billing_cycle "Monthly/Annual"
        float price
    }

    subscriptions {
        int subscription_id PK
        int user_id FK
        int plan_id FK
        string status "active/cancelled/expired/trial"
        date start_date
        date end_date
    }

    payments {
        int payment_id PK
        int subscription_id FK
        int user_id FK
        float amount
        string currency "USD, EUR, GBP, VND"
        string status "successful, failed, refunded"
        timestamp payment_date
    }

    license_keys {
        int license_id PK
        int subscription_id FK
        string key_string
        int max_seats "5-500"
    }

    license_allocations {
        int allocation_id PK
        int license_id FK
        int user_id FK
        timestamp activation_date
        timestamp deactivation_date
        string status
    }

    usage_events {
        int event_id PK
        int user_id FK
        int product_id FK
        string event_type "Login, content_view, v.v."
        timestamp event_time
    }

    support_tickets {
        int ticket_id PK
        int user_id FK
        string category "billing, technical, v.v."
        text description
        string status
        timestamp created_date
    }

    %% Định nghĩa các mối quan hệ (Relationships)
    users ||--o{ subscriptions : "đăng ký"
    users ||--o{ payments : "thực hiện"
    users ||--o{ usage_events : "tạo ra"
    users ||--o{ support_tickets : "gửi"
    users ||--o{ license_allocations : "sử dụng ghế"

    products ||--o{ subscription_plans : "có các gói"
    products ||--o{ usage_events : "ghi nhận"

    subscription_plans ||--o{ subscriptions : "áp dụng cho"

    subscriptions ||--o{ payments : "thanh toán cho"
    subscriptions ||--o| license_keys : "cấp quyền (B2B)"

    license_keys ||--o{ license_allocations : "phân bổ"
```

## Data sources
I'd like to update the information about data sources and ERD to give you a better overview for creating guidelines:
The data will be generated from a single source (or cut from an existing dataset on Kaggle) and then split and stored in different data sources:
(1) Products & Subscription Plans: Generated from Python code, then uploaded to source Azure SQL Database. After that, table will be uploaded to staging Azure SQL Database.
(2) Licenses: Generated from Python code, then uploaded to Azure SQL Database. After that, table will be uploaded to staging Azure SQL Database.
(3) Subscription & Payments: Generated from Python code in .csv format, then uploaded to ADLS2
(4) Usage event logs: I want to set up a backend program that runs and sends events to a log file. However, if the complexity is too high, it can be generated from Python code in .json format. Either method will be uploaded to ADLS2.
(5) Support tickets: Generated from Python code, then saved as a .csv. Finally, uploaded to ADLS2.

## Data Generation Phase
* Using data_generator.py to create a cohesive dataset with 9 files: license_allocations.csv, license_keys.csv, payments.csv, plans_seed.csv, products_seed.csv, subscriptions.csv, support_tickets.csv, users.csv, usage_events.json
* Engineered the script to strictly adhere to logical chronologies. Payments only generate within active subscription windows, and ticket dates align with user lifecycles, ensuring zero orphaned record
* Programmed a behavioral decay pattern where churning users experience a steep drop-off in usage_events in the days immediately preceding their cancellation
* Built logic for enterprise license_keys that guarantees active license_allocations never exceed the defined max_seats limit

## Data Ingestion Phase
* Setup ADLS2 and Azure SQL Database for ingesting
* From local to ADLS2 is okay. But not for to Azure SQL Database because of company proxy (Resolved: Using Azure VM to connect to the Database)
* Upload success from .csv to ADLS2. But not for from .json to ADLS2 due to file size. Need to down-scale the file

## New approach for data generation and ingestion phase
From the compiled ERD, create a set of dataframes based on the existing constraints and logic. Then, export those dataframes into different formats for uploading to various platforms using ArchDiagram.

## Clarified about Data Ingestion
It's important to distinguish between the phase where data is generated locally and transferred to the ADLS2 lakehouse/staging DB, and the phase where data is transferred from ADLS2 to the Bronze layer on Databricks. Although I call both ingestion, only the transfer-to-ADLS2/DB part is the correct one, the other is called "upload".

## New Data Generation and Ingestion Phases to ADLS2 Lakehouse
* Create a "staging" container act as a lakehouse and a Database for raw data sources:
    * payments, subscriptions: partitioned by months and upload to ADLS2 as .csv files
    * support tickets, users: upload to ADLS2 as .csv files
    * usage event logs: batchization into smaller _part_XXX.json files and upload to ADLS2
    * license keys, license allocations, products, plans: convert to SQL scripts and execute in Azure SQL Query Editor. After that, write a Python script to transfer the data to another staging database
* Combined the Faker-based mock generation with the export functionality into a single, cohesive data_generator.py script
* Migrated hardcoded connection strings into a secure .env file and established .gitignore protocols

## Setup VM for Data Ingestion and Future Demo
* Successfully set up VM for uploading csv files to ADLS2 and automatically run .sql files to Azure SQL Database
* Prepared for setting up Airflow in this VM
* Prepared for batch export and real-time streaming data demo in the future

## DB-to-DB implementation
* **Pipeline Engineering:**
    * Drafted a custom Python migration script (`2_db_to_staging.py`) to move data from `MockProject_db` to `staging_db`.
    * Implemented `fast_executemany` via `pyodbc` to bypass row-by-row insertion, significantly optimizing write performance for large datasets.
* **Idempotency (*Bekitousei*) Implementation:**
    * Engineered a truncate-and-load pattern within the Python script using the `DELETE FROM` command to guarantee repeatable, safe executions without duplicating data.

## Setup Databricks for Medallion Pipeline
* I created an Entra Authentication for Databricks, then provided the login information to Key Vaults. The information in Key Vaults will connect to the Azure Databricks scope so notebooks can GET it, and from there connect to ADLS2 (In parallel, I granted Contributor permissions to Entra Authentication on ADLS2). 
* To connect to the database, I sent the SQL Server URI and the previously created username and password (Note that the database must be started first to avoid the "not available" error).

## Colab - VS Code Setup
* Successfully established a remote connection allowing to use VS Code while leveraging Google's cloud compute.
* Google Drive Integration: Mounted persistent storage to the Colab runtime to ensure data survives session restarts.

## Injecting Data Anomalies
* Modified the script to inject realistic data quality issues (NULLs, inconsistent casing, negative payments, and duplicate tickets) to properly test the Silver layer transformations.

## Bronze Layer (Local Testing)
* **CSV Ingestion**:
    * Processed `Users`, `Subscriptions`, and `Payments` files.
    * Implemented partition discovery for `subscriptions_partitioned` and `payments_partitioned` using Hive-style directory structures (`year=X/month=Y`).
* **JSON Event Processing**:
    * Resolved the `[CONFLICTING_DIRECTORY_STRUCTURES]` error by isolating entity paths.
    * Handled multi-line formatting issues by implementing the `multiline=true` option to parse nested `usage_events.json` records.
* **SQL Script Extraction**:
    * Developed a robust, multi-block Python parser to extract data from `.sql` insertion scripts.
    * Successfully processed `Products`, `Subscription Plans`, `License Keys`, and `License Allocations`
* **Metadata Enrichment**: Appended `ingestion_timestamp` and `source_system` to every record in every table to ensure full auditability in the lineage.
* **Error Handling & Debugging**:
    * Fixed `AnalysisException` regarding unresolved columns by identifying corrupted JSON records.
    * Resolved `ValueError` issues during SQL parsing by isolating data tuples between `VALUES` and `;`.
* **Schema Definition**: Applied initial schemas (StructType) to raw data to facilitate the move toward a structured Lakehouse.

## Silver Layer (Local Testing)
* **Anomaly Resolution Strategy Defined:** Analyzed the specific data quality errors introduced during the generation phase and mapped them to precise PySpark transformation functions.
* **Users Table Cleansing Engineered:** Drafted logic to resolve NULL country fields by applying default constraints and implemented string standardization (trimming and capitalization) for acquisition channels.
* **Payments Table Correction Implemented:** Designed the transformation to mathematically correct negative payment amounts using absolute value functions, and established a fallback strategy for missing currency codes.
* **Support Tickets Deduplication Executed:** Applied primary key-based deduplication logic to eliminate redundant rows caused by simulated system retry bugs.
* **Usage Events Temporal Filtering Applied:** Built a deterministic filter to drop anomalous records containing future timestamps, ensuring chronological integrity.
* **Strict Schema Enforcement Applied:** Drafted the code to cast raw strings and inferred types into strict Lakehouse data types (IntegerType, DecimalType, DateType, TimestampType) across all dimensional and transactional tables.
* **Auditability Maintained:** Added the `silver_processing_time` metadata column across all Silver layer tables to ensure robust lineage tracking within data infrastructure.

## Data Generation and Ingestion Separation
* **Decoupled Generation from Ingestion:** Separated the compute-heavy, local business logic (`data_generator.py`) from the network-bound, external API logic (`data_ingester.py`).
* **Finalized VM Ingestion Script:** Engineered a highly optimized, unified `data_ingester.py` designed exclusively for your Azure VM, safely combining both ADLS2 data lake staging and Azure SQL database seeding.

## Gold Layer (Local Testing)
* **Adopted Star Schema:** Decided against wide flat tables in favor of a Star Schema, properly segregating your data into Fact tables and Dimension tables optimized for PowerBI.

### Dimensional Modeling
* **Built `dim_users`:** Engineered an enriched user dimension.
* **Applied Denormalization:** Successfully calculated and attached `total_lifetime_subscriptions` directly to the user profile.
* **Enforced BI Compatibility:** Implemented strict null-handling (filling nulls with integer `0` during left joins).

### Fact Table Construction & Business Logic
* **Built `fact_mrr_summary`:** Translated raw subscription and plan data into a monthly aggregated table. Successfully applied logic to annualize yearly plans for accurate MRR contributions and calculated precise churn rates.
* **Built `fact_license_utilization`:** Engineered the B2B enterprise efficiency metric by calculating the ratio of allocated seats to maximum seats per license.

### Machine Learning Preparation
* **Staged `fact_support_tickets`:** Passed deduplicated ticket data into the Gold layer, formatting it precisely for the upcoming Azure AI Language sentiment analysis model.
* **Built `fact_daily_usage`:** Aggregated massive raw usage events into daily summaries per user, providing the exact behavioral decay dataset required for your upcoming churn prediction regression model.

## Medallion Architecture on Azure Databricks
### Bronze Layer Deployment
* **Unified Ingestion Script (`01_Ingest_Bronze`):** Engineered a single notebook to handle disparate source systems. 
* **JDBC Integration:** Successfully replaced manual `.sql` script parsing with direct Azure SQL Database extraction via PySpark JDBC.
* **Format Conversion:** Landed all CSVs, JSON logs, and SQL tables into the ADLS2 lakehouse explicitly formatted as highly performant Delta tables with automated audit metadata (`ingestion_timestamp`, `source_system`).
* **Immutable Bronze Clarification:** Established the strict architectural rule that the Bronze layer must remain an append-only, immutable history of the source system, while Upserts are reserved exclusively for the Silver layer.

### Silver Layer Refactoring: Incremental Loading
* **Shifted from Overwrite to Upsert:** Upgraded the `02_Transform_Silver` notebook from computationally wasteful `.mode("overwrite")` operations to enterprise-grade `MERGE INTO` (Upsert) operations.
* **DRY Implementation:** Built a reusable `execute_upsert` Python helper function to dynamically apply SCD Type 1 logic across all dimension and fact tables cleanly.
* **Log Append Logic:** Configured immutable telemetry data (`usage_events`) to strictly use `.mode("append")` to save compute costs.

### Gold Layer Deployment & Optimization
* **Cloud Dimensional Modeling (`03_Aggregate_Gold`):** Deployed your Star Schema logic to Databricks.
* **Schema Evolution Handled:** Encountered and successfully resolved a Delta Lake schema mismatch safeguard when adding the `total_lifetime_subscriptions` column, utilizing the `.option("overwriteSchema", "true")` mechanism.
* **Physical File Tuning:** Applied Databricks-native `OPTIMIZE` and `ZORDER` commands to your heavy fact tables (`fact_daily_usage`) and dimension tables to physically colocate data on disk for faster downstream BI and ML queries.

## Medallion Initial Load DAG
### Orchestration & Pipeline Design
* **Drafted Initial Load DAG:** Engineered the `medallion_initial_load` Airflow DAG specifically tailored for your staging and lakehouse environments.
* **Established Medallion Dependencies:** Enforced strict sequential execution using Airflow bitshift operators (`trigger_vm_ingestion >> run_bronze >> run_silver >> run_gold`), ensuring downstream layers only trigger upon upstream success.

### Code Resilience & Auto-Recovery
* **Determined Infrastructure Cause:** Traced the timeout directly to the Azure SQL Database Serverless "auto-pause" feature, which requires a longer wake-up window (cold start) than the default ODBC driver allows.
* **Engineered Retry Logic:** Replaced static connection calls in `4_database_upload.py` with the modular `establish_resilient_connection()` function, implementing a 30-second delay loop to patiently wait for sleeping databases.
* **Resolved Connection Bottlenecks:** Refactored the script to handle `SOURCE_DB` and `TARGET_DB` connections independently, preventing the pipeline from failing if one database wakes up slower than the other.

## Set up Airflow for data pipeline automation
* Idea: Airflow will be installed on the local machine to increase access speed. Code related to data generation and upload will be executed on the VM, while code related to medallion and machine learning will be executed on Databricks.
* The connection between the local airflow and the VM was successful by opening a flask server that receives signals from the local machine via HTTPS. When the DAG sends a POST signal to the flask server on the VM, two programs uploading data to ADLS2 and the Azure staging database will be executed.
* The connection between the local airflow and Databricks was successful by integrating Databricks' personal access token into Airflow.

### Initial Load
This will include 2 DAGs:
    1. 01_initial_data_generation: The initial task will be to trigger the data generation program in the VM. Then, it will run the program to push SQL scripts to the source database (MockProject_db).
    2. 02_initial_ingestion and medallion: The initial task will be to trigger the ingestion program to the staging storage in ADLS2 and the staging database. Then, it will run the Bronze, Silver, and Gold notebooks mentioned above.

### Incremental Load
* The idea: it will consist of two parts - batching and streaming. Batching data will be generated daily, then sent to ADLS2 and staging databases, and then uploaded to medallion notebooks for processing. Streaming data will be generated in real-time by one program, then collected by another program and uploaded to ADLS2. There will be a Python file on Databricks applying AutoLoader to ingest into the bronze layer. From there, it will be processed along with the batching data at the end of the day.
* This will include 2 DAGs and 3 Python files:
    1. 1a_stream_generator.py: Responsible for generating real-time usage data and outputting it to a .jsonl file.
    2. 3a_stream_upload.py: Responsible for "receiving" the data generated in 1a and sending it to ADLS2.
    3. 01b_Stream_Ingest_Usage.ipynb: A notebook running continuously on Azure Databricks to retrieve usage files just sent to ADLS2 and ingest them into the Bronze Layer.
    4. 01_daily_data_generation: A DAG whose initial task is to trigger the data generation program for a specific date (target_date by default is the current date). It then runs the program to execute .sql scripts on the source database.
    5. 02_daily_ingestion_and_medallion: A DAG responsible for ingesting data from the source database into the staging database, from local to ADLS2. Then, from these staging sources, it ingests data into Bronze, Silver, and Gold tiers.

### Daily Data Generation Logic
* This is based on the original `1_data_generator.py` but have some tweaks:
    * **State-Aware Incremental Generation (`1b_daily_generator.py`)**
        * Eliminated the random seed anti-pattern and the flawed "regenerate and filter" logic.
        * Engineered a true incremental state machine that reads historical CSV states locally before calculating net-new daily transactions.
        * Implemented explicit directory traversal (`load_partitioned_csv` and `load_flat_csv`) to enforce structural integrity when reading existing state.
        * Engineered dynamic SQL generation capable of producing both `INSERT` statements (for new keys) and `UPDATE` statements (for B2B seat deactivations).
    * **Resilient Database Execution (`2b_daily_sql_execution.py`)**
        * Removed orphaned static dimension tables from the daily SQL execution list.
        * Implemented `establish_resilient_connection()` with a retry loop to mathematically guarantee resilience against Azure SQL Serverless cold-start timeouts.

### Detailed incremental load DAG
#### Medallion Architecture: Bronze Layer
* **Immutable Snapshots (`01a_Ingest_Bronze_Daily`)**
    * Identified and removed the `.mode("overwrite")` anti-pattern for JDBC extractions.
    * Refactored the extraction logic to `.mode("append")` with `ingestion_timestamp` tracking, ensuring the Bronze layer acts as a strict, immutable historical log of Azure SQL Database daily snapshots.
    *   **Diagnosed Ambiguity Errors:** Identified that raw Bronze tables contained duplicate primary keys from intra-day updates, causing `MERGE INTO` failures.
    *   **Implemented Window Functions:** Applied PySpark Window partitioning and `row_number()` logic to isolate the latest `ingestion_timestamp`.
* **Cost-Optimized Auto Loader (`01b_Stream_Ingest_Usage`)**
    * Designed a Databricks Auto Loader pipeline (`cloudFiles`) to ingest real-time JSONL telemetry with near-zero metadata overhead.
    * Replaced the expensive 24/7 continuous stream with the `availableNow=True` trigger, shifting it to a highly cost-efficient batch-stream hybrid to protect the Azure budget constraint.
    *   **Diagnosed Schema Conflicts:** Traced the `[DELTA_FAILED_TO_MERGE_FIELDS]` errors to strict `StructType` constraints clashing with Spark's inferred physical schema.
    *   **Audited Physical Storage:** Executed a physical schema read to verify that identifiers were stored as `LongType` and timestamps as `StringType`.
    *   **Aligned Source Constraints:** Updated the streaming `StructType` to strictly mirror the physical Delta table, ensuring seamless ingestion.
    *   **Purged State Metadata:** Deleted corrupted Auto Loader *Joutai* (state) directories (`checkpointLocation` and `schemaLocation`) to prevent historical state conflicts.

#### Medallion Architecture: Silver Layer
* **Snapshot Filtering (`02a_Transform_Silver_Daily`)**
    * Corrected the `MERGE INTO` logic for reference tables to specifically filter for today's snapshot (`to_date(col("ingestion_timestamp")) == target_date`), preventing exponential data duplication and compute waste.
* **Missing Transaction Integration**
    * Added pipeline logic to process B2B `license_allocations` updates (deactivations).
    * Added pipeline logic to process `usage_events` telemetry, including a strict temporal filter (`event_time <= current_timestamp()`) to block downstream anomalies.
*   **Secured Transactional Integrity:** Deduplicated reference tables (products, plans, keys) and transactional event tables (`license_allocations`) before executing Silver layer upserts.
*   **Deferred Schema Enforcement:** Shifted the `TimestampType` casting logic from the Bronze ingestion layer to the Silver transformation pipeline to prevent bottlenecks. 
*   **Implementation of Deduplication:** Developed a Window-based ranking solution to ensure that only one record per `subscription_id` reaches the Silver layer.

#### Medallion Architecture: Gold Layer
* **Enforced Medallion Contract (`03a_Aggregate_Gold_Daily`)**
    * Fixed the Medallion bypass by redirecting the `fact_daily_usage` aggregation to read from the cleansed Silver layer rather than the raw Bronze layer.
* **Mathematical MRR Correction**
    * Refactored the `fact_mrr_summary` logic to aggregate by the execution `target_date` (revenue point-in-time) rather than cohort `start_date`.
    * Changed the write mode from Overwrite to Upsert to preserve historical revenue trends for PowerBI.
* **Comprehensive Dimension Updates**
    * Refactored `dim_users` logic to capture both net-new signups and existing users with subscription status changes.

#### Orchestration Layer
* **Parallel Processing & Idempotency (`daily_pipeline.py`)**
    * Restructured the Airflow DAG to execute the Bronze Batch and Bronze Streaming notebooks in parallel.
    * Established a strict Medallion dependency barrier, ensuring the Silver task only triggers upon total Bronze success.
    * Fixed a critical idempotency flaw by explicitly passing `{{ dag_run.conf['target_date'] }}` into the Databricks `base_parameters`, ensuring the notebooks strictly process Airflow's logical execution date rather than the system's `date.today()`.

## Sentiment Analysis Implementation
### 1. Architectural Design Decisions
* **SynapseML Integration:** We discarded the idea of using standard Python `requests` loops in favor of SynapseML, enabling optimized, distributed batch inference against the Azure AI Language REST API.
* **Pipeline Placement:** We established that sentiment analysis is an inference task (not model training) and integrated it directly into your daily incremental pipeline to ensure data freshness for the PowerBI dashboard.
* **Data Modeling:** We deliberately chose to link `fact_ticket_sentiment` exclusively to `dim_users`, avoiding a mathematically invalid many-to-many bridge through `dim_products`.

### 2. Pipeline Construction
* **Airflow Orchestration:** We updated both `daily_pipeline.py` and `initial_load.py` to execute the new sentiment analysis notebooks in a parallel execution path alongside your standard Gold layer aggregations.
* **Mock Data Generation:** We wrote and integrated the `generate_daily_tickets` function into `1b_daily_generator.py`, ensuring the script updates the local state machine and produces net-new tickets for the incremental pipeline.
* **Databricks Engineering:** We authored two production-ready notebooks (`04_Sentiment_Analysis_Tickets_Initial` and `04_Sentiment_Analysis_Tickets`).

### 3. Debugging & Infrastructure Troubleshooting
* **Spark/Scala Architecture Downgrade:** We diagnosed a critical version incompatibility between Spark 4.0 (Scala 2.13) and SynapseML (Scala 2.12), successfully migrating your cluster down to a stable Long Term Support version (DBR 14.3 LTS).
* **Advanced Error Handling:** We fixed silent `NULL` failures by mapping the exact `v3.1/sentiment` REST path and implementing defense-in-depth PySpark logic to trap both network-level HTTP errors and Azure document-level API errors.

## Mock Project's Full Workflow
### Initial Load
1. Delete mock_data_export/, sql_scripts, folders on staging & lakehouse, tables on MockProject_db
2. Run DAG 00_local_connect_to_vm_and_databricks
3. Run DAG 01_initial_data_generation
4. Run DAG 02_initial_ingestion_and_medallion

### Daily Incremental Load + Sentiment Analysis + ML Inference
1. Delete daily_export, daily_sql_scripts, streaming_landing
2. Run bash streaming_service
3. Run DAG 00_local_connect_to_vm_and_databricks
4. Run DAG 01_daily_data_generation
5. Run DAG 02_daily_ingestion_and_medallion
6. Run DAG 03_monthly_mrr_forecast

### Training models
Run DAG quarterly_model_training

### Data dashboard
Run Insert_tables.sql

## Machine Learning Implementation
### 1. Architectural Design
*   **Decoupled Machine Learning Logic:** We rejected the monolithic notebook approach. We established strict architectural boundaries between model training and daily/monthly inference.
*   **Version Control Integration:** Integrated MLflow across all models to ensure complete artifact tracking, hyperparameter logging, and model registry governance.
*   **Stateless Inference Pipelines:** Designed the inference notebooks to be strictly stateless, enforcing the retrieval of exact model weights and `StandardScaler` artifacts from the MLflow registry rather than re-fitting data.

### 2. Model Training & Feature Engineering
*   **Churn Prediction (Classification):**
    *   Engineered a derivative 14-day behavioral decay ratio to capture usage drop-offs.
    *   Resolved severe temporal data type leaks by pruning Medallion metadata (`ingestion_timestamp`) and PySpark timestamps from the training matrix.
    *   Trained and registered a baseline Random Forest classifier.
*   **MRR Forecasting (Time-Series):**
    *   Engineered 3-month rolling lag features to provide historical context to the `RandomForestRegressor`.
    *   Optimized memory processing by casting financial `DecimalType` columns to `DoubleType` prior to single-node Pandas conversion.
    *   Validated matrix shapes to prevent overfitting on insufficient historical data.
*   **Subscriber Segmentation (Clustering):**
    *   Assembled a user-centric feature matrix aggregating lifetime usage and account age.
    *   Implemented a nested MLflow programmatic loop to execute the Elbow/Silhouette method.
    *   Mathematically verified that the optimal cluster size for your user base is $K=2$.

### 3. Pipeline Orchestration
*   **Daily Medallion DAG Update:** Appended the lightweight Churn and Segmentation inference notebooks to run after the completion of your daily Gold layer transformations.
*   **Monthly Forecast DAG Creation:** Prevented SLA bottlenecks by isolating the heavy MRR forecasting logic into a dedicated monthly DAG (`03_monthly_mrr_forecast`).
*   **Cross-DAG Dependencies:** Implemented an `ExternalTaskSensor` to ensure the monthly forecast only executes after the daily pipeline successfully closes the books on the final day of the prior month.
*   **Quarterly Training DAG Creation:** Engineered a dedicated `04_quarterly_model_training` DAG that enforces strict sequential execution to prevent Databricks cluster compute starvation and Out-Of-Memory (OOM) errors.

## Data Dashboard
### Executive Financials Dashboard
*   Engineered the SQL to extract MRR, ARR, and Churn metrics.
*   Resolved critical data type mismatches between historical actuals (integer year/month) and machine learning forecasts (timestamps) using explicit date construction.
*   Structured a `FULL OUTER JOIN` to correctly map actuals and forecasts onto a unified time-series line chart.

### Customer Success & Retention Dashboard
*   Joined operational support data with predictive machine learning outputs to identify churn risks by ticket category.
*   Designed the visualizations to track temporal sentiment shifts using stacked bar charts.
*   Built an operational query to monitor the unresolved ticket backlog.

### Product & License Operations Dashboard
*   Engineered a scatter plot visualization to expose enterprise license efficiency and isolate under-utilized B2B subscriptions.
*   Combined daily event telemetry with user segments to visualize cohort engagement via stacked area charts.
*   Configured a geographic map visualization to track global platform engagement by standardizing country data.