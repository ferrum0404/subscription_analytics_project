# Mock Project for end-to-end digital subscription & license management platform
## Requirements
The company needs an end-to-end data analytics platform that: 
- Ingests subscription events, license transactions, and user activity data from multiple sources (transactional DB, event streams via CSV/API, CRM exports) 
- Transforms and loads data into a Lakehouse architecture on Azure / Databricks 
- Orchestrates the data pipeline using Apache Airflow 
- Applies Machine Learning models to predict churn, forecast Monthly Recurring Revenue (MRR), and segment subscribers 
- Leverages Azure AI services (AI-900 scope) for sentiment analysis on support tickets and intelligent recommendations 
- Delivers interactive dashboards for business stakeholders showing key SaaS metrics (MRR, ARR, Churn Rate, LTV, CAC)

## Time estimation
* Working days, average **6.5 hours** per day
* Overtime optional, **1 hour** per day, **2 hours** on weekends
* Holidays: Ancestor Commemoration Day (April 27th, April 30th, May 1st)
* Deadline: May 5th, total *16 working days* starting from April 8th

## Architecture Diagram
![ArchDiagram](ArchDiagram_v2.svg)

## Personal project managementment problem
* Solved by applying "Personal Kanban":
    * Self-manage with Trello
    * 2 Sprints with 8 days each sprints, self-write planning, review, retro reports

## ERD
```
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
(1) Product Plans: Generated from Python code, then uploaded to Azure SQL Database
(2) License: Generated from Python code, then uploaded to Azure SQL Database
(3) Subscription & Payments: Generated from Python code in .csv format, then uploaded to ADLS2
(4) Usage event log: I want to set up a backend program that runs and sends events to a log file. However, if the complexity is too high, it can be generated from Python code in .json format. Either method will be uploaded to ADLS2.
(5) Support tickets: Generated from Python code or crawled dataset on Kaggle, then saved as a .csv. Finally, uploaded to ADLS2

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
* PowerBI
* Airflow (Maybe Astro on Azure)

## Data Generation Phase
* Using data_generator.py to create a cohesive dataset with 9 files: license_allocations.csv, license_keys.csv, payments.csv, plans_seed.csv, products_seed.csv, subscriptions.csv, support_tickets.csv, users.csv, usage_events.json
* Engineered the script to strictly adhere to logical chronologies. Payments only generate within active subscription windows, and ticket dates align with user lifecycles, ensuring zero orphaned record
* Programmed a behavioral decay pattern where churning users experience a steep drop-off in usage_events in the days immediately preceding their cancellation
* Built logic for enterprise license_keys that guarantees active license_allocations never exceed the defined max_seats limit

## Data Ingestion Phase
* Setup ADLS2 and Azure SQL Database for ingesting
* From local to ADLS2 is okay. But not for to Azure SQL Database because of company proxy
* Upload success from .csv to ADLS2. But not for from .json to ADLS2 due to file size. Need to down-scale the file

## New approach for data generation and ingestion phase
* From the compiled ERD, create a set of dataframes based on the existing constraints and logic. Then, export those dataframes into different formats for uploading to various platforms using ArchDiagram.

## Clarified about Data Ingestion
It's important to distinguish between the phase where data is generated locally and transferred to the ADLS2 lakehouse, and the phase where data is transferred from ADLS2 to the Bronze layer on Databricks. Although I call both ingestion, these are two separate ingestion processes. The former doesn't need Airflow because it's self-generated data, unless it's ingesting from live servers, in which case Airflow sensors will be needed. The latter will need Airflow to simulate streaming or batch processing (setting this up is easier because cloud services run 24/7; the former can also create APIs 24/7, but the company proxy prevent the upload to Database from live servers, although ADLS2 can be uploaded).

## New Data Generation and Ingestion to ADLS2 Lakehouse Phase
1. Data Generation & Export
* Create a "staging" container act as a lakehouse and a Database for raw data sources:
    * payments, subscriptions: partitioned by months and upload to ADLS2 as .csv files
    * support tickets, users: upload to ADLS2 as .csv files
    * usage event logs: batchization into smaller _part_XXX.json files and upload to ADLS2
    * license keys, license allocations, products, plans: convert to SQL scripts and execute in Azure SQL Query Editor
* Combined the Faker-based mock generation with the export functionality into a single, cohesive data_generator.py script
* Migrated hardcoded connection strings into a secure .env file and established .gitignore protocols