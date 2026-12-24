# Data Architecture

## Overview

The Payment Data Engineering Pipeline follows the Medallion Architecture, organizing data into three layers: Bronze, Silver, and Gold.

## Data Flow

```mermaid
flowchart TD
    A[Raw CSV Files] --> B[Bronze Layer]
    B --> C[Silver Layer]
    C --> D[Gold Layer]
    D --> E[Databricks AI/BI Dashboards]

    C --> F[Rejected Records]
    C --> G[Duplicate Records]

    F --> H[Data Quality Reporting]
    G --> H
    D --> H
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
