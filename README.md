# Subscription & License Management Analytics Platform

## Business Context
This project implements an end-to-end data platform for a digital SaaS ecosystem (similar to Netflix or LinkedIn Learning). The platform manages complex user lifecycles, including trial-to-premium conversions, B2B enterprise license seat allocations, and recurring revenue streams across multiple product lines.

The infrastructure is designed to ingest multi-format data, enforce strict data quality rules, and deliver actionable insights for churn prediction, MRR forecasting, and customer sentiment.

## Core SaaS Metrics
The analytics layer calculates critical KPIs used by business stakeholders:

| Metric | Business Logic |
|---|---|
| **MRR (Monthly Recurring Revenue)** | SUM of active monthly prices (annual plans normalized by / 12) |
| **ARR (Annual Recurring Revenue)** | MRR * 12 |
| **Churn Rate** | (Cancelled subscriptions in period / Active at start of period) * 100 |
| **License Utilization** | (Allocated seats / Max seats) * 100 |
| **Net Revenue Retention (NRR)** | (Starting MRR + Expansion - Churn - Contraction) / Starting MRR * 100 |

## Technical Architecture & Tech Stack

![Architecture Diagram](docs/ArchDiagram_v8.svg)

*   **Cloud Infrastructure:** Azure Data Lake Storage Gen2 (ADLS2), Azure SQL Database, Azure Virtual Machines.
*   **Compute & Transformation:** Azure Databricks (Spark), Delta Lake.
*   **Orchestration:** Apache Airflow.
*   **AI & Machine Learning:** MLflow, Azure AI Language (SynapseML), scikit-learn.
*   **Visualization:** PowerBI / Databricks SQL.

## Data Pipeline (Medallion Architecture)
The pipeline enforces the Medallion pattern to guarantee idempotency and *Deta hinshitsu* (data quality).

1.  **Ingestion:** A local daemon securely generates and streams JSON logs and CSV state files to ADLS2, while transactional updates are pushed to a staging Azure SQL Database.
2.  **Bronze Layer (Raw):** PySpark ingests raw data via Auto Loader and JDBC, applying `ingestion_timestamp` and `source_system` metadata. This layer acts as an immutable, append-only historical log.
3.  **Silver Layer (Cleansed):** Data is cleansed using explicit `MERGE INTO` (Upsert) operations. Transformations include handling NULLs, standardizing string cases, correcting simulated financial anomalies (e.g., absolute values for negative payments), and deduplicating support tickets.
4.  **Gold Layer (Aggregated):** Data is modeled into a Star Schema optimized for BI. This includes calculating `fact_mrr_summary`, `fact_license_utilization`, and denormalizing profiles into `dim_users`.

## Machine Learning & AI Integration
*   **Churn Prediction:** A Random Forest classifier utilizes a 14-day behavioral decay ratio to predict user cancellation risks.
*   **MRR Forecasting:** A Random Forest Regressor leverages 3-month rolling lag features to project future revenue streams.
*   **Sentiment Analysis:** Integrated SynapseML for distributed batch inference against the Azure AI Language REST API, tracking support ticket sentiment over time.
*   **Model Governance:** All artifacts, hyperparameters, and `StandardScaler` weights are version-controlled via the MLflow registry to ensure stateless, reproducible inference pipelines.

## Project Structure

```text
├── data/                      # All generated data goes here
├── src/                       # Data pipeline source code
├── docs/                      # Architecture diagrams and design files
├── airflow-docker/            # DAGs and Airflow server configuration
└── requirements.txt           # Python dependencies
```

## Demo Workflow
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