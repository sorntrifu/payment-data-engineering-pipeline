# 1. Project Overview

## 1.1 What Is This Project?

The Payment Data Engineering Pipeline is an end-to-end data engineering project built using Databricks.

The purpose of this project is to demonstrate how raw data from multiple CSV files can be transformed into clean, structured, reliable, and analytics-ready datasets.

The project simulates a payment data environment containing information about customers, accounts, cards, merchants, authorizations, and financial transactions.

Instead of manually opening and analyzing individual CSV files, I built a data pipeline that processes the data through several stages, applies data quality checks, creates analytical datasets, and makes the results available through interactive dashboards.

The pipeline follows the Medallion Architecture, which organizes data into three main layers:

- **Bronze:** Stores the ingested raw data.
- **Silver:** Cleans, validates, and prepares the data.
- **Gold:** Contains aggregated and analytics-ready datasets.

The final datasets are used to build Databricks AI/BI dashboards.

## 1.2 What Problem Does This Pipeline Solve?

Raw CSV files are not always suitable for direct analysis.

They may contain:
- Missing values.
- Invalid records.
- Duplicate records.
- Incorrect data types.
- References to customers, accounts, cards, or merchants that do not exist.

Analyzing this data without proper validation could lead to inaccurate reports and misleading business insights.

This pipeline addresses these problems by introducing a structured and repeatable data processing workflow.

It ensures that data is ingested, validated, transformed, and organized before being used for analytical purposes.

It also includes data quality reporting and execution monitoring to help identify problems and understand when the pipeline needs to run.

## 1.3 Main Project Objectives

The main objectives of this project are:

1. Ingest multiple CSV source files into Databricks.
2. Store the original data in a Bronze layer.
3. Clean and validate the data in the Silver layer.
4. Identify invalid records and duplicate records.
5. Generate data quality reports.
6. Create analytical datasets in the Gold layer.
7. Build interactive dashboards using Databricks AI/BI.
8. Automate pipeline execution through orchestration.
9. Detect changes in source files and avoid unnecessary pipeline executions.

## 1.4 High-Level Architecture

The pipeline follows this general processing flow:

Raw CSV Files → Bronze → Silver → Gold → Databricks AI/BI Dashboards

Additional data quality and reporting processes are connected to the Silver and Gold layers.

- Invalid and duplicate records identified during Silver transformations are made available for data quality reporting.
- Data quality information from the processing stages is collected and reported separately.
- Gold datasets provide the structured information required by analytical dashboards.

## 1.5 How the Pipeline Works at a High Level

The pipeline is divided into several processing stages:

**Step 1 – Data Ingestion**

The original CSV files are uploaded to Databricks and stored in a Databricks Volume.

**Step 2 – Bronze Layer**

The source files are read and ingested into Bronze tables, preserving the original data before applying cleaning and business transformations.

**Step 3 – Silver Layer**

The Bronze data is cleaned and validated. Invalid records and duplicates are identified and handled separately from the clean datasets.

**Step 4 – Data Quality Reporting**

Information about rejected records and duplicate records is collected to provide visibility into data quality issues.

**Step 5 – Gold Layer**

Clean data from Silver is transformed into analytical datasets containing aggregated information about transactions, customers, accounts, and merchants.

**Step 6 – Dashboards**

The Gold datasets are used by Databricks AI/BI dashboards to present business metrics and analytical insights.

**Step 7 – Pipeline Orchestration and Change Detection**

The execution process is coordinated through a dedicated orchestration notebook. Before running the pipeline, the process checks whether the source files have changed.

If changes are detected, the pipeline is executed. If no changes are detected, unnecessary processing is skipped.

## 1.6 Project Outcome

The result is a structured data engineering solution that demonstrates the complete journey from raw source files to analytics-ready datasets.

Beyond implementing the individual transformation steps, the project demonstrates how data ingestion, data quality, data transformation, orchestration, change detection, and business intelligence can work together as part of a single data pipeline.

The project was developed as a personal learning project, with an emphasis on understanding the practical implementation of data engineering concepts using Databricks.
