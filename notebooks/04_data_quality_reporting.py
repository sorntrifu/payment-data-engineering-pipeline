# Databricks notebook source
from pyspark.sql import functions as F

# Databricks schemas
BRONZE_SCHEMA = "payment_catalog.bronze"
SILVER_SCHEMA = "payment_catalog.silver"
GOLD_SCHEMA = "payment_catalog.gold"

# Source entities
ENTITIES = [
    "customers",
    "accounts",
    "cards",
    "merchants",
    "authorizations",
    "transactions"
]

print("Data Quality Reporting initialized successfully!")

# COMMAND ----------

quality_summary_data = []

for entity in ENTITIES:

    bronze_count = spark.table(
        f"{BRONZE_SCHEMA}.{entity}"
    ).count()

    valid_count = spark.table(
        f"{SILVER_SCHEMA}.{entity}"
    ).count()

    rejected_count = spark.table(
        f"{SILVER_SCHEMA}.{entity}_rejected"
    ).count()

    duplicate_count = spark.table(
        f"{SILVER_SCHEMA}.{entity}_duplicates"
    ).count()

    processed_count = valid_count + rejected_count + duplicate_count

    valid_rate = round(valid_count / bronze_count * 100, 2)
    rejected_rate = round(rejected_count / bronze_count * 100, 2)
    duplicate_rate = round(duplicate_count / bronze_count * 100, 2)

    quality_summary_data.append((
        entity,
        bronze_count,
        valid_count,
        rejected_count,
        duplicate_count,
        processed_count,
        valid_rate,
        rejected_rate,
        duplicate_rate
    ))

quality_summary = spark.createDataFrame(
    quality_summary_data,
    [
        "entity",
        "bronze_count",
        "valid_count",
        "rejected_count",
        "duplicate_count",
        "processed_count",
        "valid_rate_pct",
        "rejected_rate_pct",
        "duplicate_rate_pct"
    ]
)

display(quality_summary.orderBy("entity"))

# COMMAND ----------

quality_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{GOLD_SCHEMA}.data_quality_summary")

print("Data quality summary saved successfully!")

# COMMAND ----------

saved_quality_summary = spark.table(
    f"{GOLD_SCHEMA}.data_quality_summary"
)

print("Rows:", saved_quality_summary.count())

display(saved_quality_summary.orderBy("entity"))

# COMMAND ----------

rejection_reasons = None

for entity in ENTITIES:

    rejected_df = spark.table(
        f"{SILVER_SCHEMA}.{entity}_rejected"
    )

    entity_reasons = (
        rejected_df
        .select(
            F.lit(entity).alias("entity"),
            F.explode(
                F.split(F.col("rejection_reason"), r" \| ")
            ).alias("rejection_reason")
        )
    )

    if rejection_reasons is None:
        rejection_reasons = entity_reasons
    else:
        rejection_reasons = rejection_reasons.unionByName(
            entity_reasons
        )

display(
    rejection_reasons.orderBy("entity", "rejection_reason")
)

# COMMAND ----------

rejection_analysis = (
    rejection_reasons
    .groupBy(
        "entity",
        "rejection_reason"
    )
    .agg(
        F.count("*").alias("occurrence_count")
    )
    .orderBy(
        "entity",
        F.desc("occurrence_count")
    )
)

display(rejection_analysis)

# COMMAND ----------

rejection_analysis.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{GOLD_SCHEMA}.data_quality_rejection_analysis")

# COMMAND ----------

quality_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.gold.data_quality_summary")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM payment_catalog.gold.data_quality_summary;

# COMMAND ----------

rejection_analysis.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("payment_catalog.gold.data_quality_rejections")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     entity,
# MAGIC     rejection_reason,
# MAGIC     occurrence_count
# MAGIC FROM payment_catalog.gold.data_quality_rejections
# MAGIC ORDER BY entity, occurrence_count DESC;

# COMMAND ----------

spark.sql("SHOW TABLES IN payment_catalog.gold").show(truncate=False)

# COMMAND ----------

silver_tables = [
    "customers",
    "accounts",
    "cards",
    "merchants",
    "authorizations",
    "transactions"
]

for table in silver_tables:
    count = spark.table(
        f"payment_catalog.silver.{table}"
    ).count()

    print(f"{table}: {count} records")

# COMMAND ----------

spark.sql("""
SELECT
    entity,
    bronze_count,
    valid_count,
    rejected_count,
    duplicate_count,
    processed_count,
    valid_count + rejected_count + duplicate_count
        AS calculated_total,
    CASE
        WHEN processed_count =
             valid_count + rejected_count + duplicate_count
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status
FROM payment_catalog.gold.data_quality_summary
""").show(truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col

relationships = [
    ("accounts", "customer_id", "customers", "customer_id"),
    ("cards", "account_id", "accounts", "account_id"),
    ("authorizations", "card_id", "cards", "card_id"),
    ("authorizations", "merchant_id", "merchants", "merchant_id"),
    ("transactions", "authorization_id", "authorizations", "authorization_id"),
    ("transactions", "card_id", "cards", "card_id"),
    ("transactions", "merchant_id", "merchants", "merchant_id")
]

for child, fk, parent, pk in relationships:

    child_df = spark.table(
        f"payment_catalog.silver.{child}"
    )

    parent_df = spark.table(
        f"payment_catalog.silver.{parent}"
    )

    orphan_count = (
        child_df
        .filter(col(fk).isNotNull())
        .join(
            parent_df.select(col(pk)).distinct(),
            child_df[fk] == parent_df[pk],
            "left_anti"
        )
        .count()
    )

    status = "PASS" if orphan_count == 0 else "FAIL"

    print(
        f"{child}.{fk} -> {parent}.{pk}: "
        f"{orphan_count} orphans | {status}"
    )

# COMMAND ----------

gold_tables = [
    "transaction_summary",
    "customer_transaction_metrics",
    "merchant_performance"
]

for table in gold_tables:
    df = spark.table(f"payment_catalog.gold.{table}")

    print(f"\n{'=' * 50}")
    print(f"TABLE: {table}")
    print(f"ROWS: {df.count()}")
    print("COLUMNS:")

    df.printSchema()
    df.show(10, truncate=False)

# COMMAND ----------

from pyspark.sql import functions as F

gold_checks = [
    ("transaction_summary", ["transaction_id"]),
    ("customer_transaction_metrics", ["customer_id", "currency"]),
    ("merchant_performance", ["merchant_id", "currency"])
]

for table, keys in gold_checks:

    df = spark.table(f"payment_catalog.gold.{table}")

    duplicate_count = (
        df.groupBy(keys)
          .count()
          .filter(F.col("count") > 1)
          .count()
    )

    null_condition = None

    for key in keys:
        condition = F.col(key).isNull()
        null_condition = (
            condition if null_condition is None
            else null_condition | condition
        )

    null_count = df.filter(null_condition).count()

    print(
        f"{table}: "
        f"duplicates={duplicate_count} | "
        f"null_keys={null_count} | "
        f"{'PASS' if duplicate_count == 0 and null_count == 0 else 'FAIL'}"
    )

# COMMAND ----------

# Customer metrics
customer_df = spark.table(
    "payment_catalog.gold.customer_transaction_metrics"
)

customer_errors = customer_df.filter(
    (F.col("total_transactions") !=
     F.col("captured_transactions") +
     F.col("declined_transactions"))
    |
    (F.abs(
        F.col("captured_amount") +
        F.col("declined_amount")
    ) < 0)
)

print("Customer calculation errors:", customer_errors.count())


# Merchant performance
merchant_df = spark.table(
    "payment_catalog.gold.merchant_performance"
)

merchant_errors = merchant_df.filter(
    (F.col("total_transactions") !=
     F.col("captured_transactions") +
     F.col("declined_transactions"))
    |
    (
        F.abs(
            F.col("decline_rate_pct") -
            (
                F.col("declined_transactions") /
                F.col("total_transactions") * 100
            )
        ) > 0.0001
    )
)

print("Merchant calculation errors:", merchant_errors.count())

# COMMAND ----------

from pyspark.sql import functions as F

source = spark.table(
    "payment_catalog.gold.transaction_summary"
)

# Recalculate customer metrics
expected_customers = (
    source.groupBy("customer_id", "currency")
    .agg(
        F.count("*").alias("total_transactions"),
        F.sum(F.when(
            F.col("transaction_status") == "CAPTURED", 1
        ).otherwise(0)).alias("captured_transactions"),
        F.sum(F.when(
            F.col("transaction_status") == "DECLINED", 1
        ).otherwise(0)).alias("declined_transactions"),
        F.sum(F.when(
            F.col("transaction_status") == "CAPTURED",
            F.col("transaction_amount")
        ).otherwise(0)).alias("captured_amount"),
        F.sum(F.when(
            F.col("transaction_status") == "DECLINED",
            F.col("transaction_amount")
        ).otherwise(0)).alias("declined_amount")
    )
)

actual_customers = spark.table(
    "payment_catalog.gold.customer_transaction_metrics"
)

customer_comparison = expected_customers.alias("e").join(
    actual_customers.alias("a"),
    ["customer_id", "currency"],
    "full"
)

customer_comparison.show(truncate=False)

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------


from pyspark.sql import functions as F

# 1. Load source data
source = spark.table(
    "payment_catalog.gold.transaction_summary"
)

# 2. Recalculate expected merchant metrics
expected_merchants = (
    source
    .groupBy("merchant_id", "currency")
    .agg(
        F.count("*").alias("expected_total"),

        F.sum(
            F.when(
                F.col("transaction_status") == "CAPTURED", 1
            ).otherwise(0)
        ).alias("expected_captured"),

        F.sum(
            F.when(
                F.col("transaction_status") == "DECLINED", 1
            ).otherwise(0)
        ).alias("expected_declined"),

        F.sum(
            F.when(
                F.col("transaction_status") == "CAPTURED",
                F.col("transaction_amount")
            ).otherwise(0)
        ).alias("expected_captured_amount"),

        F.sum(
            F.when(
                F.col("transaction_status") == "DECLINED",
                F.col("transaction_amount")
            ).otherwise(0)
        ).alias("expected_declined_amount")
    )
)

# 3. Load actual merchant performance metrics
actual_merchants = (
    spark.table(
        "payment_catalog.gold.merchant_performance"
    )
    .select(
        "merchant_id",
        "currency",

        F.col("total_transactions").alias("actual_total"),
        F.col("captured_transactions").alias("actual_captured"),
        F.col("declined_transactions").alias("actual_declined"),
        F.col("captured_amount").alias("actual_captured_amount"),
        F.col("declined_amount").alias("actual_declined_amount")
    )
)

# 4. Compare expected and actual metrics
merchant_comparison = (
    expected_merchants
    .join(
        actual_merchants,
        ["merchant_id", "currency"],
        "full"
    )
)

# 5. Identify mismatches
conditions = [
    F.coalesce(F.col("expected_total"), F.lit(-1)) !=
    F.coalesce(F.col("actual_total"), F.lit(-1)),

    F.coalesce(F.col("expected_captured"), F.lit(-1)) !=
    F.coalesce(F.col("actual_captured"), F.lit(-1)),

    F.coalesce(F.col("expected_declined"), F.lit(-1)) !=
    F.coalesce(F.col("actual_declined"), F.lit(-1)),

    F.coalesce(F.col("expected_captured_amount"), F.lit(-1)) !=
    F.coalesce(F.col("actual_captured_amount"), F.lit(-1)),

    F.coalesce(F.col("expected_declined_amount"), F.lit(-1)) !=
    F.coalesce(F.col("actual_declined_amount"), F.lit(-1))
]

mismatch_condition = conditions[0]

for condition in conditions[1:]:
    mismatch_condition = mismatch_condition | condition

merchant_mismatches = merchant_comparison.filter(
    mismatch_condition
)

# 6. Display reconciliation results
print("MERCHANT RECONCILIATION RESULTS")

merchant_comparison.show(truncate=False)

print("MERCHANT MISMATCHES")

merchant_mismatches.show(truncate=False)

# 7. Final validation status
error_count = merchant_mismatches.count()

print("----------------------------------")
print("Merchant reconciliation errors:", error_count)

if error_count == 0:
    print("STATUS: PASS")
else:
    print("STATUS: FAIL")
print("----------------------------------")


# COMMAND ----------


from pyspark.sql import functions as F

gold_checks = [
    ("transaction_summary", ["transaction_id"]),
    ("customer_transaction_metrics", ["customer_id", "currency"]),
    ("merchant_performance", ["merchant_id", "currency"])
]

results = []

for table, keys in gold_checks:

    df = spark.table(f"payment_catalog.gold.{table}")

    # Check duplicate business keys
    duplicate_count = (
        df.groupBy(keys)
          .count()
          .filter(F.col("count") > 1)
          .count()
    )

    # Check NULL business keys
    null_condition = None

    for key in keys:
        condition = F.col(key).isNull()

        if null_condition is None:
            null_condition = condition
        else:
            null_condition = null_condition | condition

    null_count = df.filter(null_condition).count()

    status = (
        "PASS"
        if duplicate_count == 0 and null_count == 0
        else "FAIL"
    )

    results.append((
        table,
        duplicate_count,
        null_count,
        status
    ))

# Display results
for table, duplicates, nulls, status in results:
    print(
        f"{table}: "
        f"duplicates={duplicates} | "
        f"null_keys={nulls} | "
        f"STATUS={status}"
    )

# Overall validation
failed = sum(1 for r in results if r[3] == "FAIL")

print("----------------------------------")
print(f"Tables checked: {len(results)}")
print(f"Tables passed: {len(results) - failed}")
print(f"Tables failed: {failed}")
print("----------------------------------")

print("OVERALL STATUS:", "PASS" if failed == 0 else "FAIL")
