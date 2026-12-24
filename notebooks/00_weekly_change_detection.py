# Databricks notebook source
import os
import hashlib
from datetime import datetime
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType
)

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

volume_path = "/Volumes/payment_catalog/payment_data/source_files/"

source_files = [
    "customers.csv",
    "accounts.csv",
    "cards.csv",
    "merchants.csv",
    "authorizations.csv",
    "transactions.csv"
]

manifest_table = "payment_catalog.bronze.source_file_manifest"

# --------------------------------------------------
# SHA-256 CHECKSUM
# --------------------------------------------------

def calculate_sha256(file_path):
    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


# --------------------------------------------------
# CHECK SOURCE FILES
# --------------------------------------------------

current_manifest = []

for file_name in source_files:
    file_path = os.path.join(volume_path, file_name)

    if not os.path.isfile(file_path):
        raise FileNotFoundError(
            f"Required source file is missing: {file_name}"
        )

    current_manifest.append({
        "file_name": file_name,
        "sha256": calculate_sha256(file_path),
        "file_size_bytes": os.path.getsize(file_path)
    })

print("Source files checked successfully.")

# --------------------------------------------------
# COMPARE WITH PREVIOUS MANIFEST
# --------------------------------------------------

if spark.catalog.tableExists(manifest_table):

    previous_manifest = {
        row["file_name"]: row.asDict()
        for row in spark.table(manifest_table).collect()
    }

    changed_files = []

    for file in current_manifest:
        previous = previous_manifest.get(file["file_name"])

        if (
            previous is None
            or previous["sha256"] != file["sha256"]
        ):
            changed_files.append(file["file_name"])

else:
    changed_files = source_files.copy()

# --------------------------------------------------
# DECIDE WHETHER TO RUN ETL
# --------------------------------------------------

if not changed_files:

    print("=" * 60)
    print("NO DATA CHANGES DETECTED")
    print("ETL pipeline execution skipped.")
    print("=" * 60)

else:

    print("=" * 60)
    print("DATA CHANGES DETECTED")
    print("Changed files:")

    for file_name in changed_files:
        print(f"- {file_name}")

    print("=" * 60)

    # Run the existing orchestration notebook
    dbutils.notebook.run(
        "./05_pipeline_orchestration",
        timeout_seconds=3600
    )

    print("ETL orchestration completed successfully.")

    # --------------------------------------------------
    # UPDATE MANIFEST AFTER SUCCESSFUL ETL
    # --------------------------------------------------

    manifest_schema = StructType([
        StructField("file_name", StringType(), False),
        StructField("sha256", StringType(), False),
        StructField("file_size_bytes", LongType(), False),
        StructField("processed_at", TimestampType(), False)
    ])

    processed_at = datetime.now()

    manifest_rows = [
        (
            file["file_name"],
            file["sha256"],
            file["file_size_bytes"],
            processed_at
        )
        for file in current_manifest
    ]

    manifest_df = spark.createDataFrame(
        manifest_rows,
        schema=manifest_schema
    )

    (
        manifest_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(manifest_table)
    )

    print("Source file manifest updated successfully.")

print("Change detection process completed.")