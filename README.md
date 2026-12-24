# Payment Data Engineering & Analytics Pipeline

An end-to-end data engineering project built with **Databricks, Python, and SQL**, implementing the Medallion Architecture to transform raw payment data into business-ready analytical datasets.

## Project Overview

This project simulates a payment processing data platform. It processes relational data across six entities:

- Customers
- Accounts
- Cards
- Merchants
- Authorizations
- Transactions

The pipeline ingests raw CSV files, applies data cleaning and validation rules, handles duplicates and invalid records, and produces analytical datasets for business reporting.

## How to Run the Project

This project runs on Databricks Free Edition.

To set up and execute the complete ETL pipeline, follow the detailed instructions:

[Project Run Instructions](docs/run_instructions.md)

The guide covers:
- Databricks environment setup.
- Notebook import and configuration.
- Source CSV file upload.
- Bronze, Silver and Gold layer preparation.
- Complete pipeline execution.
- Expected analytical outputs.

## Architecture

The project follows the Medallion Architecture:

**Bronze Layer**
- Ingests raw CSV files into Databricks tables.
- Preserves the original source data.

**Silver Layer**
- Cleans and standardizes data.
- Validates data types and business rules.
- Detects and separates rejected records.
- Removes duplicate records.
- Validates relationships between entities.

**Gold Layer**
- Creates business-ready analytical datasets.
- Supports customer, merchant, and transaction analysis.

## ETL Pipeline

The pipeline consists of five Databricks notebooks:

| Notebook | Description |
|---|---|
| `00_weekly_change_detection` | Detects source file changes using SHA-256 checksums and conditionally triggers the ETL pipeline |
| `01_bronze_ingestion` | Raw data ingestion |
| `02_silver_transformation` | Data cleaning and validation |
| `03_gold_analytics` | Analytical data modeling |
| `04_data_quality_reporting` | Data quality monitoring and reporting |
| `05_pipeline_orchestration` | Sequential notebook orchestration |

## Automated Weekly Execution

The pipeline supports automated weekly execution through Databricks Lakeflow Jobs.

A dedicated Python notebook, `00_weekly_change_detection`, checks the six source CSV files using SHA-256 checksums and compares them against the previously processed file manifest stored in:

`payment_catalog.bronze.source_file_manifest`

The execution logic is:

1. Calculate SHA-256 checksums for all expected source files.
2. Compare the current checksums with the stored manifest.
3. Skip ETL execution when no changes are detected.
4. Trigger `05_pipeline_orchestration` when new or modified source files are detected.
5. Update the manifest only after successful ETL execution.

The job is configured to run every Sunday at 02:00 (Europe/Vienna) using Databricks Serverless compute.

This approach avoids unnecessary pipeline executions while keeping the analytical datasets synchronized with changes in source data.

## Gold Layer

The project includes the following analytical datasets:

- `transaction_summary` – transaction-level analytical data.
- `customer_transaction_metrics` – customer transaction metrics by currency.
- `merchant_performance` – merchant performance metrics by currency.
- `data_quality_summary` – data quality statistics.
- `data_quality_rejections` – rejected record details.
- `data_quality_rejection_analysis` – analysis of rejection reasons.

## Data Quality

The pipeline implements:
- Required field validation.
- Data type and format validation.
- Business rule validation.
- Duplicate detection.
- Foreign key integrity checks.
- Rejected record reporting.

## Dashboards

Interactive Databricks AI/BI dashboards provide insights into:

- Payment transaction performance.
- Transaction status distribution.
- Merchant performance.
- Transaction amounts by country and currency.
- Customer transaction behavior.

## Technology Stack

- Databricks
- Python
- SQL
- PySpark
- Delta Tables
- Medallion Architecture
- Databricks AI/BI Dashboards
- Git and GitHub


## Project Structure

```text
payment-data-engineering-pipeline/
├── notebooks/
│   ├── 00_weekly_change_detection.py
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformation.py
│   ├── 03_gold_analytics.py
│   ├── 04_data_quality_reporting.py
│   └── 05_pipeline_orchestration.py
├── data/
│   ├── customers.csv
│   ├── accounts.csv
│   ├── cards.csv
│   ├── merchants.csv
│   ├── authorizations.csv
│   └── transactions.csv
├── docs/
│   └── architecture.md
├── screenshots/
│   └── payments-overview-dashboard.png
├── .gitignore
└── README.md
```


## Project Status

Completed core ETL pipeline, data quality reporting, Gold analytical datasets, and initial dashboard development.

This project was developed as a personal portfolio project to demonstrate practical data engineering and analytics skills.
