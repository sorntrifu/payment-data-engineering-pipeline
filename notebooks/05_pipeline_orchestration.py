# Databricks notebook source

# ============================================================
# PAYMENT ETL PROJECT - PIPELINE ORCHESTRATION
# ============================================================

from datetime import datetime

pipeline_start = datetime.now()

notebooks = [
    "01_bronze_ingestion",
    "02_silver_transformation",
    "03_gold_analytics",
    "04_data_quality_reporting"
]

print("=" * 60)
print("PAYMENT ETL PIPELINE STARTED")
print(f"Start time: {pipeline_start}")
print("=" * 60)

for notebook in notebooks:
    start_time = datetime.now()

    print(f"\nStarting notebook: {notebook}")
    print("-" * 60)

    try:
        dbutils.notebook.run(
            f"./{notebook}",
            timeout_seconds=3600
        )

        end_time = datetime.now()
        duration = (end_time - start_time).total_seconds()

        print(f"SUCCESS: {notebook}")
        print(f"Duration: {duration:.2f} seconds")

    except Exception as e:
        print(f"\nFAILED: {notebook}")
        print(f"Error: {str(e)}")
        raise

pipeline_end = datetime.now()
total_duration = (pipeline_end - pipeline_start).total_seconds()

print("\n" + "=" * 60)
print("PAYMENT ETL PIPELINE COMPLETED SUCCESSFULLY")
print(f"Total duration: {total_duration:.2f} seconds")
print("=" * 60)
