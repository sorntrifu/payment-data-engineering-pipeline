# Data Architecture

## Overview

The Payment Data Engineering Pipeline follows the Medallion Architecture, organizing data into three layers: Bronze, Silver, and Gold.

## Data Flow


```mermaid
flowchart TD
    A[Weekly Databricks Job<br/>Sunday 02:00] --> B[00_weekly_change_detection]
    B --> C{Source files changed?}

    C -->|No| D[Skip ETL execution]
    C -->|Yes| E[05_pipeline_orchestration]

    E --> F[01_bronze_ingestion]
    F --> G[Bronze Layer]
    G --> H[02_silver_transformation]
    H --> I[Silver Layer]

    I --> J[Clean and Valid Records]
    I --> K[Rejected Records]
    I --> L[Duplicate Records]

    J --> M[03_gold_analytics]
    M --> N[Gold Layer]

    N --> O[Databricks AI/BI Dashboards]
    K --> P[04_data_quality_reporting]
    L --> P
    N --> P
    P --> Q[Data Quality Reporting]

    Q --> R[Source File Manifest Updated]
    O --> R
    R -.-> B
```


## Layer Responsibilities

### Bronze
Stores ingested raw source data from CSV files.

### Silver
Applies data cleaning, standardization, validation, deduplication, and referential integrity checks.

Invalid and duplicate records are separated for further analysis.

### Gold
Contains business-ready analytical datasets used for customer, merchant, and transaction reporting.

## Pipeline Orchestration

The pipeline is orchestrated through a dedicated Databricks notebook that executes the ingestion, transformation, analytics, and data quality notebooks sequentially.

## Source Entities

The pipeline processes six related entities:

- Customers
- Accounts
- Cards
- Merchants
- Authorizations
- Transactions
