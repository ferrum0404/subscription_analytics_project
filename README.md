# Subscription & License Management Analytics Platform

## Business Context

This project implements an end-to-end data platform for a digital SaaS ecosystem (similar to Netflix or LinkedIn Learning). The platform manages complex user lifecycles, including trial-to-premium conversions, B2B enterprise license seat allocations, and recurring revenue streams across multiple product lines.

## Technical Sekkei (Design)

The infrastructure follows the **Medallion Architecture**, ensuring data quality through progressive enrichment.

  * **Bronze Layer:** Raw ingestion from heterogeneous sources (ADLS2, Azure SQL) with added metadata for auditability.
  * **Silver Layer:** Data cleansing and **Deta hinshitsu** (data quality) enforcement, including anomaly correction (absolute value for negative payments) and deduplication.
  * **Gold Layer:** Dimensional modeling using a **Star Schema** optimized for BI consumption.

### Architecture Diagram

The pipeline is orchestrated via **Apache Airflow**, moving data from local/VM generation to Azure-based storage and compute.

-----

## Core Metrics & Business Logic

The **Gold Layer** calculates critical SaaS KPIs. The logic for **Monthly Recurring Revenue (MRR)** and **Churn** is as follows:

### Monthly Recurring Revenue (MRR)

To normalize revenue across different billing cycles:
$$MRR = \sum (\text{Active Monthly Subs}) + \sum \left( \frac{\text{Annual Subs}}{12} \right)$$

### Churn Rate

$$Churn\ Rate = \left( \frac{\text{Cancelled Subscriptions in Period}}{\text{Active Subscriptions at Start}} \right) \times 100$$

### License Utilization

For B2B segments, we measure seat efficiency:
$$Utilization\ \% = \left( \frac{\text{Allocated Seats}}{\text{Maximum Seats}} \right) \times 100$$

-----

## Data Model (ERD)

The **Jijitsu** (Fact) and **Jigen** (Dimension) tables are structured as follows:

  * **dim\_users:** Enriched user profiles with `total_lifetime_subscriptions`.
  * **fact\_mrr\_summary:** Monthly snapshots of revenue health.
  * **fact\_license\_utilization:** B2B efficiency tracking.
  * **fact\_daily\_usage:** Aggregated behavioral data for churn prediction.

-----

## Project Structure

```text
├── data/
│   ├── sql_scripts/          # DDL and Seeding scripts for Azure SQL
│   ├── mock_data_export/     # Locally generated CSV/JSON landing zone
├── docs/                     # Architecture diagrams and documentation
├── src/
│   ├── data_generator.py     # Local data simulation with anomaly injection
│   ├── data_ingester.py      # VM-based unified ingestion (ADLS2 & SQL DB)
│   ├── bronze_test.ipynb     # Spark ingestion testing
│   ├── silver_test.ipynb     # Cleansing and normalization logic
│   └── gold_test.ipynb       # Star schema construction
└── requirements.txt          # Project dependencies
```

-----

## Tech Stack

  * **Language:** Python 3.10 (Faker, Pandas, PySpark)
  * **Cloud:** Azure (ADLS2, SQL Database, VM, Databricks)
  * **Compute:** Spark (Delta Lake)
  * **Orchestration:** Apache Airflow
  * **AI/ML:** Azure AI Language (Sentiment Analysis), Azure ML (Churn Prediction)
  * **Visualization:** PowerBI

-----

## Getting Started

### 1\. Kankyō (Environment) Setup

Ensure your `.env` file is configured with the following credentials:

  * `ADLS_CONNECTION_STRING`
  * `SQL_SERVER`, `SQL_DATABASE`, `SQL_USER`, `SQL_PASSWORD`

### 2\. Data Generation

Run the generator to create the raw dataset and inject anomalies for testing:

```bash
python src/data_generator.py
```

### 3\. Ingestion

Execute the ingestion script from your Azure VM to seed the Lakehouse and Database:

```bash
python src/data_ingester.py
```

### 4\. Medallion Processing

Run the notebooks in the `src/` directory in sequence (Bronze → Silver → Gold) within your Databricks environment to build the Delta tables.

-----