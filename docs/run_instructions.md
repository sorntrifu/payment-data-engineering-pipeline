# Project Run Instructions

This guide explains how to set up and execute the Payment Data Engineering Pipeline using Databricks Free Edition.

## 1. Prerequisites

Before running the project, make sure you have:

- A Databricks Free Edition account.
- Access to a Databricks workspace.
- The project source code from this GitHub repository.
- The six sample CSV datasets available in the `data/` directory.

**GitHub Repository:**  
https://github.com/sorntrifu/payment-data-engineering-pipeline

## 2. Download the Project

1. Open the GitHub repository.
2. Click **Code**.
3. Select **Download ZIP**.
4. Extract the downloaded archive locally.

The project contains five Databricks notebooks, six source CSV files, and architecture documentation.

## 3. Import Notebooks into Databricks

1. Open your Databricks workspace.
2. Create a workspace folder for the project, for example:

   `payment-data-engineering-pipeline`

3. Import the five `.py` notebook files from the local `notebooks/` directory:
   - `01_bronze_ingestion.py`
   - `02_silver_transformation.py`
   - `03_gold_analytics.py`
   - `04_data_quality_reporting.py`
   - `05_pipeline_orchestration.py`

4. Make sure all five notebooks are located in the same Databricks workspace folder.

The notebooks must remain together because the orchestration notebook uses relative notebook paths to execute the other notebooks.

## 4. Prepare the Databricks Environment

The project uses the following Unity Catalog structure:

- Catalog: `payment_catalog`
- Schemas:
  - `bronze`
  - `silver`
  - `gold`
  - `payment_data`
- Volume: `source_files`

If the catalog does not already exist, create it first using Catalog Explorer, provided you have the required permissions.

Run the following SQL commands in a Databricks SQL cell to create the required schemas and volume:

```sql
CREATE SCHEMA IF NOT EXISTS payment_catalog.bronze;

CREATE SCHEMA IF NOT EXISTS payment_catalog.silver;

CREATE SCHEMA IF NOT EXISTS payment_catalog.gold;

CREATE SCHEMA IF NOT EXISTS payment_catalog.payment_data;

CREATE VOLUME IF NOT EXISTS
payment_catalog.payment_data.source_files;
```

The pipeline expects the source files to be available at:

`/Volumes/payment_catalog/payment_data/source_files/`

## 5. Upload Source CSV Files

Upload the six CSV files from the repository's `data/` directory to the `source_files` volume.

The required filenames are:

| File | Description |
|---|---|
| `customers.csv` | Customer information |
| `accounts.csv` | Customer bank accounts |
| `cards.csv` | Payment cards |
| `merchants.csv` | Merchant information |
| `authorizations.csv` | Payment authorization records |
| `transactions.csv` | Payment transaction records |

Make sure the filenames match exactly, including spelling and capitalization.

## 6. Execute the ETL Pipeline

The project follows the Medallion Architecture and processes data through three layers.

| Notebook | Responsibility |
|---|---|
| `01_bronze_ingestion` | Loads raw CSV files into Bronze Delta tables |
| `02_silver_transformation` | Cleans, validates, standardizes and deduplicates records |
| `03_gold_analytics` | Creates business-ready analytical datasets |
| `04_data_quality_reporting` | Generates data quality summaries and rejection analysis |
| `05_pipeline_orchestration` | Executes the complete pipeline |

### Run the pipeline

1. Open `05_pipeline_orchestration`.
2. Attach the notebook to an available Databricks compute resource.
3. Click **Run All**.

The orchestration notebook automatically executes the first four notebooks in the correct order.

The execution logs display:
- Pipeline start time.
- Individual notebook execution status.
- Execution duration.
- Pipeline completion status.

A successful execution ends with:

`PAYMENT ETL PIPELINE COMPLETED SUCCESSFULLY`

## 7. Expected Results

After successful execution, the following analytical tables are available in the Gold layer:

| Gold Table | Purpose |
|---|---|
| `transaction_summary` | Consolidated transaction data enriched with customer, account, card, authorization and merchant information |
| `customer_transaction_metrics` | Customer transaction and payment metrics |
| `merchant_performance` | Merchant transaction and performance metrics |
| `data_quality_summary` | Entity-level data quality metrics |
| `data_quality_rejections` | Aggregated rejection reasons |
| `data_quality_rejection_analysis` | Rejection reason analysis |

The Silver layer also contains separate tables for valid, rejected and duplicate records for each source entity.

### Verify Gold Tables

Run the following SQL query to inspect the available Gold tables:

```sql
SHOW TABLES IN payment_catalog.gold;
```

To verify the main analytical table row counts:

```sql
SELECT 'transaction_summary' AS table_name,
       COUNT(*) AS row_count
FROM payment_catalog.gold.transaction_summary

UNION ALL

SELECT 'customer_transaction_metrics',
       COUNT(*)
FROM payment_catalog.gold.customer_transaction_metrics

UNION ALL

SELECT 'merchant_performance',
       COUNT(*)
FROM payment_catalog.gold.merchant_performance;
```

For the sample datasets currently included in this project, the expected results are:

| Table | Expected Rows |
|---|---:|
| transaction_summary | 4,980 |
| customer_transaction_metrics | 980 |
| merchant_performance | 2,480 |

## 8. Data Visualization

The Gold datasets can be used to create interactive dashboards using Databricks AI/BI Dashboards.

The dashboards provide analytical insights into:

- Payment transaction performance.
- Customer transaction behavior.
- Merchant performance.
- Payment transaction statuses.
- Geographic and currency-based analysis.

## 9. Important Notes

- This project is designed to run in Databricks, not as a standalone local Python application.
- The source CSV files must be uploaded to the Databricks volume before execution.
- All five notebooks must remain in the same workspace folder for orchestration to work correctly.
- The pipeline uses overwrite operations when writing its Delta tables. Running it again replaces the existing output tables with newly processed results.
- The sample row counts depend on using the same source datasets included in this repository.
- Do not upload real customer information, credentials, payment tokens or other sensitive production data to the public repository.

## 10. Project Architecture

For more information about the Medallion Architecture, data flow and individual layer responsibilities, see [architecture.md](architecture.md).
